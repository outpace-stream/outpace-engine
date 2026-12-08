use crate::hls::{HlsHistorySnapshot, HlsPackager};
use crate::manager::HlsVariantPin;
use crate::provider::ProviderError;
use crate::session::{Subscription, SupportPin};
use crate::start_status::StartError;
use ace_media::audio::AudioLanguage;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

const ACE_TOKEN_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const ACE_TOKEN_CAPACITY: usize = 4096;
/// A warm hold ends when its stat URL goes unpolled this long before playback opens. Clients
/// that wait for `dl` poll about once a second, so this only ends abandoned holds.
const WARM_POLL_IDLE: Duration = Duration::from_secs(60);
/// An HLS lease ends when none of its URLs has been requested for this long and no request is
/// in flight. HLS players reload the playlist every target duration, so only a player that has
/// stopped (or paused) goes this long; a plain player never calls `command_url?method=stop`.
const HLS_LEASE_IDLE: Duration = Duration::from_secs(60);

pub(super) struct AceLease {
    playback_id: String,
    session_key: String,
    expires_at: Instant,
    cancel: tokio::sync::watch::Sender<bool>,
    /// An HLS client has no long-lived response body to own its subscriber count. Keep one
    /// receiver in the bounded lease instead, so the manager reaper sees the client until stop,
    /// expiry, or capacity eviction. The receiver is never read; the packager uses its own raw
    /// receiver and remains the sole segmenting pipeline.
    _hls_pin: Option<Subscription>,
    /// Per-viewer HLS view (live or a finite replay), present only on HLS leases.
    hls_view: Option<HlsViewState>,
    /// Start-up hold of a TS lease whose stat URL is polled before its playback URL opens.
    warm: WarmState,
    /// Identifies the current warm start, so a cancelled earlier start never settles a later one.
    warm_epoch: u64,
    /// The caller's `preferred_audio_language`, resolved for this lease's route.
    audio: LeaseAudio,
}

/// A TS JSON lease starts nothing when minted. Its first stat poll starts the shared source
/// and keeps it with a support pin (not a viewer) until playback opens, the lease is stopped
/// or expires, or its stat URL goes unpolled for the store's warm poll idle bound, so a client
/// that waits for `dl` before opening still starts.
enum WarmState {
    /// Never polled, idle-released, or an HLS lease, which already holds its source.
    Cold,
    Starting {
        epoch: u64,
        last_poll: Instant,
        /// Dropping this cancels the pending start.
        _cancel: tokio::sync::watch::Sender<()>,
    },
    Held {
        last_poll: Instant,
        _pin: SupportPin,
    },
    Failed(StartError),
    /// The start resolved to an HLS origin, which `playback_url` redirects to, or which
    /// HLS-as-TS serves with this byte counter. Holds no source.
    Origin(Option<Arc<AtomicU64>>),
    /// Playback opened. Never warmed again.
    Done,
}

impl WarmState {
    /// When an unpolled hold ends; `None` when this lease holds nothing.
    fn idle_deadline(&self, idle: Duration) -> Option<Instant> {
        match self {
            Self::Starting { last_poll, .. } | Self::Held { last_poll, .. } => {
                Some(*last_poll + idle)
            }
            _ => None,
        }
    }

    fn touch(&mut self, now: Instant) {
        if let Self::Starting { last_poll, .. } | Self::Held { last_poll, .. } = self {
            *last_poll = now;
        }
    }
}

/// What a stat poll learned about its lease's warm start.
pub(super) enum WarmPoll {
    /// This poll claimed the lease's warm start (first poll, or first after an idle release).
    Begin {
        epoch: u64,
        expires_at: Instant,
        cancel: tokio::sync::watch::Receiver<bool>,
        /// Closes when the hold idles out before the start finishes.
        idle: tokio::sync::watch::Receiver<()>,
    },
    Starting,
    Failed(StartError),
    /// The start resolved to an HLS origin; `playback_url` redirects to it, or HLS-as-TS
    /// serves it (`downloaded` counts the bytes sent).
    Origin {
        downloaded: u64,
    },
    /// Not starting anything: an HLS lease, a held source, or playback already opened.
    Settled,
}

/// A lease's audio-language preference. HLS resolves it once, when the lease is minted.
#[derive(Default)]
pub(super) enum LeaseAudio {
    #[default]
    Default,
    /// Direct TS: reorder this viewer's PMT for the language.
    Ts(AudioLanguage),
    /// HLS: serve, and keep alive, the variant packager for the resolved track.
    Hls(HlsVariantPin),
}

struct HlsViewState {
    view: AceHlsView,
    changed: tokio::sync::watch::Sender<u64>,
    /// When a request on this lease last started or finished.
    last_access: Instant,
    /// Requests on this lease still being served, such as a playlist waiting for startup.
    /// The lease never idles out while one is in flight.
    in_flight: u32,
}

impl HlsViewState {
    /// When this lease idles out if nothing requests it; `None` while a request is in flight.
    fn idle_deadline(&self, idle: Duration) -> Option<Instant> {
        (self.in_flight == 0).then(|| self.last_access + idle)
    }
}

/// Marks one request on an HLS lease as in flight. Dropping it records the request's end as
/// activity, so the idle bound counts from when the player was last served.
pub(super) struct HlsActivity<'a> {
    store: &'a AceSessionStore,
    token: &'a str,
}

impl Drop for HlsActivity<'_> {
    fn drop(&mut self) {
        self.store.end_hls_request(self.token, Instant::now());
    }
}

/// One viewer's playback view, independent of the shared source and of other viewers.
/// A replay holds coordinates and a weak packager identity only: it never copies media or
/// keeps the packager's bounded history alive.
#[derive(Clone, Debug)]
pub(super) struct AceHlsView {
    /// Bumped on every committed transition; URLs of older generations return 410.
    pub(super) generation: u64,
    pub(super) history: Option<HlsHistorySnapshot>,
    /// The packager `history` was prepared on. Replay coordinates (sequence numbers and
    /// media positions) are meaningless on a replacement packager for the same source.
    packager: Weak<HlsPackager>,
}

impl AceHlsView {
    fn live() -> Self {
        Self {
            generation: 0,
            history: None,
            packager: Weak::new(),
        }
    }

    /// Whether this view's replay coordinates belong to `pkg`. A live view fits any.
    pub(super) fn fits(&self, pkg: &Arc<HlsPackager>) -> bool {
        self.history.is_none() || std::ptr::eq(self.packager.as_ptr(), Arc::as_ptr(pkg))
    }
}

/// Owns a hidden direct-playback lease while opening the request and serving its body.
pub(super) struct AceDirectLeaseGuard {
    pub(super) sessions: Arc<AceSessionStore>,
    pub(super) playback_id: String,
    pub(super) token: String,
}

impl Drop for AceDirectLeaseGuard {
    fn drop(&mut self) {
        self.sessions.remove_owned(&self.playback_id, &self.token);
    }
}

/// Bounded playback leases minted by `/ace/getstream`. A token is both authorization and the
/// compatibility client's ownership handle; revoking one never force-stops the shared source.
pub struct AceSessionStore {
    pub(super) leases: Mutex<HashMap<String, AceLease>>,
    ttl: Duration,
    capacity: usize,
    warm_poll_idle: Duration,
    hls_idle: Duration,
    /// `compat.ts_startup_timeout_ms` in nanoseconds; zero is off. Read once per direct TS
    /// request, so a change reaches every later request.
    direct_ts_startup_timeout: AtomicU64,
    /// A single weak-reference reaper handles every HLS deadline for this store. Mutations bump
    /// the watch generation so capacity eviction, stop, and revoke cancel its current sleep and
    /// make it recalculate the next live deadline.
    hls_reaper_signal: tokio::sync::watch::Sender<u64>,
    hls_reaper_started: AtomicBool,
    hls_reaper_workers: Arc<AtomicUsize>,
}

struct HlsReaperGuard(Arc<AtomicUsize>);

impl Drop for HlsReaperGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Default for AceSessionStore {
    fn default() -> Self {
        Self::new(ACE_TOKEN_TTL, ACE_TOKEN_CAPACITY)
    }
}

impl AceSessionStore {
    pub(super) fn new(ttl: Duration, capacity: usize) -> Self {
        let (hls_reaper_signal, _) = tokio::sync::watch::channel(0);
        Self {
            leases: Mutex::new(HashMap::new()),
            ttl,
            capacity,
            warm_poll_idle: WARM_POLL_IDLE,
            hls_idle: HLS_LEASE_IDLE,
            direct_ts_startup_timeout: AtomicU64::new(0),
            hls_reaper_signal,
            hls_reaper_started: AtomicBool::new(false),
            hls_reaper_workers: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub(crate) fn with_direct_ts_startup_timeout(self, timeout: Duration) -> Self {
        self.set_direct_ts_startup_timeout(timeout);
        self
    }

    /// Change the first-media deadline of later direct TS requests; zero turns it off.
    pub(crate) fn set_direct_ts_startup_timeout(&self, timeout: Duration) {
        let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        self.direct_ts_startup_timeout
            .store(nanos, Ordering::Relaxed);
    }

    pub(crate) fn direct_ts_startup_timeout(&self) -> Option<Duration> {
        match self.direct_ts_startup_timeout.load(Ordering::Relaxed) {
            0 => None,
            nanos => Some(Duration::from_nanos(nanos)),
        }
    }

    #[cfg(test)]
    pub(super) fn with_warm_poll_idle(mut self, idle: Duration) -> Self {
        self.warm_poll_idle = idle;
        self
    }

    #[cfg(test)]
    pub(super) fn with_hls_idle(mut self, idle: Duration) -> Self {
        self.hls_idle = idle;
        self
    }

    #[cfg(test)]
    pub(super) fn mint(&self, playback_id: String, session_key: String) -> String {
        self.mint_with_audio(playback_id, session_key, None)
    }

    pub(super) fn mint_with_audio(
        &self,
        playback_id: String,
        session_key: String,
        language: Option<AudioLanguage>,
    ) -> String {
        use rand::TryRng;
        let mut bytes = [0_u8; 32];
        rand::rngs::SysRng
            .try_fill_bytes(&mut bytes)
            .expect("OS randomness for playback token");
        let token = hex::encode(bytes);
        let audio = language.map_or(LeaseAudio::Default, LeaseAudio::Ts);
        self.insert_with_pin(
            token.clone(),
            playback_id,
            session_key,
            Instant::now(),
            None,
            audio,
        );
        token
    }

    pub(super) fn mint_hls_with_audio(
        self: &Arc<Self>,
        playback_id: String,
        session_key: String,
        pin: Subscription,
        variant: Option<HlsVariantPin>,
    ) -> String {
        use rand::TryRng;
        let mut bytes = [0_u8; 32];
        rand::rngs::SysRng
            .try_fill_bytes(&mut bytes)
            .expect("OS randomness for playback token");
        let token = hex::encode(bytes);
        let audio = variant.map_or(LeaseAudio::Default, LeaseAudio::Hls);
        self.insert_with_pin(
            token.clone(),
            playback_id,
            session_key,
            Instant::now(),
            Some(pin),
            audio,
        );
        self.ensure_hls_reaper();
        self.wake_hls_reaper();
        token
    }

    fn ensure_hls_reaper(self: &Arc<Self>) {
        if self
            .hls_reaper_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let weak_store = Arc::downgrade(self);
        let mut signal = self.hls_reaper_signal.subscribe();
        let workers = self.hls_reaper_workers.clone();
        workers.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let _guard = HlsReaperGuard(workers);
            loop {
                let Some(store) = weak_store.upgrade() else {
                    break;
                };
                let deadline = store.next_pinned_expiry(Instant::now());
                drop(store);

                match deadline {
                    Some(deadline) => {
                        tokio::select! {
                            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                                if let Some(store) = weak_store.upgrade() {
                                    store.reap(Instant::now());
                                } else {
                                    break;
                                }
                            }
                            changed = signal.changed() => {
                                if changed.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    None => {
                        if signal.changed().await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    /// The next deadline of a lease that keeps a source alive: the earlier of an HLS pin's
    /// expiry and its idle bound, or the earlier of a warm hold's expiry and its poll idle bound.
    /// A lease with a request in flight is checked again one idle bound from `now`, so ending a
    /// request never has to wake the reaper.
    fn next_pinned_expiry(&self, now: Instant) -> Option<Instant> {
        self.leases
            .lock()
            .unwrap()
            .values()
            .filter_map(|lease| {
                let warm = lease.warm.idle_deadline(self.warm_poll_idle);
                if lease._hls_pin.is_some() {
                    let idle = lease
                        .hls_view
                        .as_ref()
                        .map_or(now + self.hls_idle, |state| {
                            state
                                .idle_deadline(self.hls_idle)
                                .unwrap_or(now + self.hls_idle)
                        });
                    Some(idle.min(lease.expires_at))
                } else {
                    warm.map(|idle| idle.min(lease.expires_at))
                }
            })
            .min()
    }

    fn wake_hls_reaper(&self) {
        self.hls_reaper_signal
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// The reaper's pass: expiry, then idle HLS leases. Only the reaper ends idle leases, at
    /// the deadline it sleeps until, so per-request purges keep their single expiry check.
    fn reap(&self, now: Instant) {
        self.purge_expired(now);
        self.release_idle_hls(now);
    }

    /// End HLS leases whose player stopped requesting them, the same way expiry does: the pin
    /// goes, and the stream is torn down after the usual grace once nobody else holds it.
    fn release_idle_hls(&self, now: Instant) {
        let mut leases = self.leases.lock().unwrap();
        let idle: Vec<_> = leases
            .iter()
            .filter(|(_, lease)| {
                lease.hls_view.as_ref().is_some_and(|state| {
                    state
                        .idle_deadline(self.hls_idle)
                        .is_some_and(|deadline| deadline <= now)
                })
            })
            .map(|(token, _)| token.clone())
            .collect();
        let released: Vec<_> = idle
            .iter()
            .filter_map(|token| leases.remove(token))
            .collect();
        drop(leases);
        for lease in &released {
            let _ = lease.cancel.send(true);
        }
        let count = released.len();
        // Their viewer pins go here, outside the lock.
        drop(released);
        if count > 0 {
            crate::alog!(
                "[ace] released {count} HLS lease(s) idle for {:?}",
                self.hls_idle
            );
        }
    }

    fn purge_expired(&self, now: Instant) {
        let mut leases = self.leases.lock().unwrap();
        leases.retain(|_, lease| {
            let keep = lease.expires_at > now;
            if !keep {
                let _ = lease.cancel.send(true);
            }
            keep
        });
        // An unpolled warm hold goes back to cold: a client that resumes polling warms it
        // again. Pins and pending starts are released outside the lock.
        let idle: Vec<_> = leases
            .values_mut()
            .filter(|lease| {
                lease
                    .warm
                    .idle_deadline(self.warm_poll_idle)
                    .is_some_and(|deadline| deadline <= now)
            })
            .map(|lease| std::mem::replace(&mut lease.warm, WarmState::Cold))
            .collect();
        drop(leases);
        drop(idle);
    }

    #[cfg(test)]
    pub(super) fn insert_at(
        &self,
        token: String,
        playback_id: String,
        session_key: String,
        now: Instant,
    ) {
        self.insert_with_pin(
            token,
            playback_id,
            session_key,
            now,
            None,
            LeaseAudio::Default,
        );
    }

    fn insert_with_pin(
        &self,
        token: String,
        playback_id: String,
        session_key: String,
        now: Instant,
        hls_pin: Option<Subscription>,
        audio: LeaseAudio,
    ) {
        let mut hls_schedule_changed = hls_pin.is_some();
        self.purge_expired(now);
        let mut leases = self.leases.lock().unwrap();
        if leases.len() >= self.capacity {
            if let Some(oldest) = leases
                .iter()
                .min_by_key(|(_, lease)| lease.expires_at)
                .map(|(t, _)| t.clone())
            {
                if let Some(lease) = leases.remove(&oldest) {
                    hls_schedule_changed |= lease._hls_pin.is_some();
                    let _ = lease.cancel.send(true);
                }
            }
        }
        let (cancel, _) = tokio::sync::watch::channel(false);
        let hls_view = hls_pin.is_some().then(|| HlsViewState {
            view: AceHlsView::live(),
            changed: tokio::sync::watch::channel(0).0,
            last_access: now,
            in_flight: 0,
        });
        leases.insert(
            token,
            AceLease {
                playback_id,
                session_key,
                expires_at: now + self.ttl,
                cancel,
                _hls_pin: hls_pin,
                hls_view,
                warm: WarmState::Cold,
                warm_epoch: 0,
                audio,
            },
        );
        drop(leases);
        if hls_schedule_changed {
            self.wake_hls_reaper();
        }
    }

    /// The direct-TS audio language a lease was minted with.
    pub(super) fn ts_audio_language(&self, token: &str) -> Option<AudioLanguage> {
        match self.leases.lock().unwrap().get(token)?.audio {
            LeaseAudio::Ts(language) => Some(language),
            _ => None,
        }
    }

    /// The id of the exact HLS audio variant entry a lease pins, if any.
    pub(super) fn hls_audio_variant(&self, token: &str) -> Option<u64> {
        match &self.leases.lock().unwrap().get(token)?.audio {
            LeaseAudio::Hls(pin) => Some(pin.id()),
            _ => None,
        }
    }

    pub(super) fn validate(&self, playback_id: &str, token: &str) -> Option<String> {
        self.validate_at(playback_id, token, Instant::now())
    }

    pub(super) fn validate_token(&self, token: &str) -> Option<(String, String)> {
        let now = Instant::now();
        self.purge_expired(now);
        self.leases
            .lock()
            .unwrap()
            .get(token)
            .map(|lease| (lease.playback_id.clone(), lease.session_key.clone()))
    }

    pub(super) fn validate_at(
        &self,
        playback_id: &str,
        token: &str,
        now: Instant,
    ) -> Option<String> {
        self.purge_expired(now);
        self.leases
            .lock()
            .unwrap()
            .get(token)
            .filter(|lease| lease.playback_id == playback_id)
            .map(|lease| lease.session_key.clone())
    }

    pub(super) fn revoke(&self, playback_id: &str, token: &str) -> bool {
        let mut leases = self.leases.lock().unwrap();
        let matches = leases.get(token).is_some_and(|lease| {
            lease.playback_id == playback_id && lease.expires_at > Instant::now()
        });
        if matches {
            if let Some(lease) = leases.remove(token) {
                let _ = lease.cancel.send(true);
            }
        }
        drop(leases);
        if matches {
            self.wake_hls_reaper();
        }
        matches
    }

    /// Remove a lease owned by an internal body guard even if its authorization deadline has
    /// just passed. Unlike `revoke`, this is not an authorization check: the guard was created
    /// with the exact id/token pair when the lease was minted and must always clean up its entry.
    pub(super) fn remove_owned(&self, playback_id: &str, token: &str) -> bool {
        let mut leases = self.leases.lock().unwrap();
        let matches = leases
            .get(token)
            .is_some_and(|lease| lease.playback_id == playback_id);
        if matches {
            if let Some(lease) = leases.remove(token) {
                let _ = lease.cancel.send(true);
            }
        }
        drop(leases);
        if matches {
            self.wake_hls_reaper();
        }
        matches
    }

    pub(super) fn playback(
        &self,
        playback_id: &str,
        token: &str,
    ) -> Option<(String, Instant, tokio::sync::watch::Receiver<bool>)> {
        let now = Instant::now();
        self.purge_expired(now);
        self.leases
            .lock()
            .unwrap()
            .get(token)
            .filter(|lease| lease.playback_id == playback_id)
            .map(|lease| {
                (
                    lease.session_key.clone(),
                    lease.expires_at,
                    lease.cancel.subscribe(),
                )
            })
    }

    /// Authorize a stat poll, keep a warm hold alive, and claim a warm start on a cold lease.
    /// Only a TS lease warms: an HLS lease already holds its source from the manifest request.
    pub(super) fn poll_for_stat(
        self: &Arc<Self>,
        playback_id: &str,
        token: &str,
    ) -> Option<(String, WarmPoll)> {
        let now = Instant::now();
        self.purge_expired(now);
        let mut leases = self.leases.lock().unwrap();
        let lease = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)?;
        lease.warm.touch(now);
        // A client that polls its stat URL is still using its HLS lease, even while paused.
        if let Some(state) = lease.hls_view.as_mut() {
            state.last_access = now;
        }
        let poll = match &lease.warm {
            WarmState::Cold if lease._hls_pin.is_none() => {
                lease.warm_epoch = lease.warm_epoch.wrapping_add(1);
                let (cancel, idle) = tokio::sync::watch::channel(());
                lease.warm = WarmState::Starting {
                    epoch: lease.warm_epoch,
                    last_poll: now,
                    _cancel: cancel,
                };
                WarmPoll::Begin {
                    epoch: lease.warm_epoch,
                    expires_at: lease.expires_at,
                    cancel: lease.cancel.subscribe(),
                    idle,
                }
            }
            WarmState::Starting { .. } => WarmPoll::Starting,
            WarmState::Failed(error) => WarmPoll::Failed(error.clone()),
            WarmState::Origin(counter) => WarmPoll::Origin {
                downloaded: counter.as_ref().map_or(0, |c| c.load(Ordering::Relaxed)),
            },
            WarmState::Cold | WarmState::Held { .. } | WarmState::Done => WarmPoll::Settled,
        };
        let session_key = lease.session_key.clone();
        drop(leases);
        if matches!(poll, WarmPoll::Begin { .. }) {
            // A warm hold ends at its deadlines even if nobody touches the store again.
            self.ensure_hls_reaper();
            self.wake_hls_reaper();
        }
        Some((session_key, poll))
    }

    /// Record the outcome of a warm start. A lease that was stopped, expired or opened for
    /// playback meanwhile takes nothing, and a late pin is dropped outside the lock.
    pub(super) fn settle_warm(
        &self,
        playback_id: &str,
        token: &str,
        epoch: u64,
        started: Result<SupportPin, ProviderError>,
    ) {
        let mut leases = self.leases.lock().unwrap();
        let Some(lease) = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)
            .filter(|lease| {
                matches!(lease.warm, WarmState::Starting { epoch: current, .. } if current == epoch)
            })
        else {
            drop(leases);
            drop(started);
            return;
        };
        let previous = std::mem::replace(&mut lease.warm, WarmState::Done);
        let WarmState::Starting { last_poll, .. } = previous else {
            return;
        };
        lease.warm = match started {
            Ok(pin) => WarmState::Held {
                last_poll,
                _pin: pin,
            },
            // Playback redirects to the origin; this lease never owns a local source.
            Err(ProviderError::DirectHls(_)) => WarmState::Origin(None),
            Err(error) => WarmState::Failed(StartError::from_provider(&error)),
        };
        drop(leases);
    }

    /// Late resolution found an origin that HLS-as-TS serves on this lease: report it as
    /// playable and return the counter of bytes sent, shared by the lease's viewers.
    pub(super) fn serve_origin(&self, playback_id: &str, token: &str) -> Option<Arc<AtomicU64>> {
        let mut leases = self.leases.lock().unwrap();
        let lease = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)?;
        if let WarmState::Origin(Some(counter)) = &lease.warm {
            return Some(counter.clone());
        }
        let counter = Arc::new(AtomicU64::new(0));
        let previous = std::mem::replace(&mut lease.warm, WarmState::Origin(Some(counter.clone())));
        drop(leases);
        drop(previous);
        Some(counter)
    }

    /// Whether lease `token` was already admitted as HLS-as-TS ([`Self::serve_origin`]).
    pub(super) fn serves_origin_ts(&self, playback_id: &str, token: &str) -> bool {
        self.leases
            .lock()
            .unwrap()
            .get(token)
            .filter(|lease| lease.playback_id == playback_id)
            .is_some_and(|lease| matches!(lease.warm, WarmState::Origin(Some(_))))
    }

    /// Playback opened with its own subscription: release the warm hold, if any.
    pub(super) fn release_warm(&self, playback_id: &str, token: &str) {
        let mut leases = self.leases.lock().unwrap();
        let released = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)
            .map(|lease| std::mem::replace(&mut lease.warm, WarmState::Done));
        drop(leases);
        drop(released);
    }

    /// Mark a request on an authorized HLS lease as in flight until the returned guard drops,
    /// for a request that may wait longer than the idle bound (a playlist waiting for startup).
    /// `None` for unknown, expired or non-HLS leases, which have no idle bound.
    pub(super) fn hls_activity<'a>(
        &'a self,
        playback_id: &str,
        token: &'a str,
    ) -> Option<HlsActivity<'a>> {
        // No purge here: the request's own authorization checks already purge, and an
        // expired lease this marks is removed with its counter all the same.
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap();
        let state = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)?
            .hls_view
            .as_mut()?;
        state.last_access = now;
        state.in_flight = state.in_flight.saturating_add(1);
        Some(HlsActivity { store: self, token })
    }

    fn end_hls_request(&self, token: &str, now: Instant) {
        let mut leases = self.leases.lock().unwrap();
        let Some(state) = leases
            .get_mut(token)
            .and_then(|lease| lease.hls_view.as_mut())
        else {
            return;
        };
        state.last_access = now;
        state.in_flight = state.in_flight.saturating_sub(1);
    }

    #[cfg(test)]
    pub(super) fn warm_held(&self, token: &str) -> bool {
        self.leases
            .lock()
            .unwrap()
            .get(token)
            .is_some_and(|lease| matches!(lease.warm, WarmState::Held { .. }))
    }

    /// The current HLS view of an authorized HLS lease, plus a receiver that changes on the
    /// next committed transition. `None` for unknown, expired or non-HLS leases.
    ///
    /// Every playlist, segment and timeshift request authorizes through this lookup, so it is
    /// also where an HLS lease records activity: its idle bound costs no extra lookup.
    pub(super) fn hls_view(
        &self,
        playback_id: &str,
        token: &str,
    ) -> Option<(AceHlsView, tokio::sync::watch::Receiver<u64>)> {
        let now = Instant::now();
        self.purge_expired(now);
        let mut leases = self.leases.lock().unwrap();
        let state = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)?
            .hls_view
            .as_mut()?;
        state.last_access = now;
        Some((state.view.clone(), state.changed.subscribe()))
    }

    /// Whether `token` still authorizes HLS view `generation`.
    pub(super) fn hls_generation_is(
        &self,
        playback_id: &str,
        token: &str,
        generation: u64,
    ) -> bool {
        self.hls_view(playback_id, token)
            .is_some_and(|(view, _)| view.generation == generation)
    }

    /// Commit a completely prepared live/replay view with compare-and-swap on the
    /// generation it was prepared against. A stale or concurrent command, or a stopped or
    /// expired lease, commits nothing and leaves the current view unchanged.
    pub(super) fn replace_hls_view(
        &self,
        playback_id: &str,
        token: &str,
        expected_generation: u64,
        pkg: &Arc<HlsPackager>,
        history: Option<HlsHistorySnapshot>,
    ) -> Option<AceHlsView> {
        self.purge_expired(Instant::now());
        let mut leases = self.leases.lock().unwrap();
        let lease = leases
            .get_mut(token)
            .filter(|lease| lease.playback_id == playback_id)?;
        let state = lease.hls_view.as_mut()?;
        if state.view.generation != expected_generation {
            return None;
        }
        if let Some(pin) = &lease._hls_pin {
            pin.set_output(if history.is_some() {
                crate::session::Output::Timeshift
            } else {
                crate::session::Output::Hls
            });
        }
        state.view = AceHlsView {
            generation: expected_generation.checked_add(1)?,
            packager: if history.is_some() {
                Arc::downgrade(pkg)
            } else {
                Weak::new()
            },
            history,
        };
        state.changed.send_replace(state.view.generation);
        Some(state.view.clone())
    }

    #[cfg(test)]
    pub(super) fn active_count(&self) -> usize {
        self.leases.lock().unwrap().len()
    }

    #[cfg(test)]
    pub(super) fn hls_reaper_workers(&self) -> Arc<AtomicUsize> {
        self.hls_reaper_workers.clone()
    }
}
