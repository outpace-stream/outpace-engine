//! Opt-in HLS-as-TS output (`OUTPACE_HLS_AS_TS`) for HTTP-origin HLS descriptors.
//!
//! Some clients of the AceStream HTTP API only accept MPEG-TS from `/ace/getstream`. For a
//! descriptor that names a live HTTP(S) HLS origin, this module follows the origin's media
//! playlist (for a master, the highest-bandwidth variant that carries its own audio) and
//! forwards its unencrypted MPEG-TS
//! segments, in order, as one continuous body.
//!
//! Each viewer owns exactly one bounded task. It joins the live edge a few segments back,
//! fetches one segment at a time through the guarded resource fetcher (public destinations
//! only, every redirect re-admitted and DNS-pinned), and forwards the origin's body frames
//! zero-copy into a small bounded queue. The first playlist and the first segment's response
//! headers are fetched before the client gets an answer, so an unusable origin is an HTTP
//! error. The task ends when the client leaves, the lease is stopped, the playlist ends, or
//! no new segment arrives within [`IDLE_TIMEOUT`]; a body that ends for any reason other than
//! a clean end after delivering data ends with an error, never a silent EOF. This is not the
//! managed relay (`origin_hls`), which rewrites playlists for a player to fetch.
//!
//! Origin requests carry the shared User-Agent (`ace_swarm::user_agent`), the engine value when
//! engine camouflage (`OUTPACE_ACESTREAM_IDENTITY`) is on. Origin URLs never appear in diagnostics
//! or responses.

use crate::origin_hls::{compression, OriginError};
use ace_media::hls_input::{Playlist, MAX_PLAYLIST_BYTES};
use ace_swarm::http_fetch::{
    FetchError, FetchLimits, FetchPolicy, FetchUrl, ResourceClientPool, ResourceEncoding,
    ResourceResponse,
};
use ace_swarm::types::StreamMetadata;
use bytes::{Bytes, BytesMut};
use futures::Stream;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// Concurrent viewers, each with one task and at most one origin request in flight.
pub const MAX_VIEWERS: usize = 16;
/// Outstanding JSON leases (`/ace/hlsts/{token}`). When full, minting evicts the least
/// recently used lease that has no viewer, so minting cannot be locked out.
pub const MAX_LEASES: usize = 256;
/// Origin body pieces queued per viewer. A piece is at most 256 KiB, a zero-copy slice of
/// one HTTP parser frame (at most 417,792 bytes). With the piece waiting for queue space and
/// the one the HTTP server is writing, one viewer keeps about 10 such frames alive (about
/// 4 MiB), plus during a reload up to 1 MiB of playlist and 1 MiB of decoded gzip.
pub const QUEUE_FRAMES: usize = 8;
/// Largest single segment response accepted.
pub const MAX_SEGMENT_BYTES: u64 = 32 * 1024 * 1024;
/// Longest segment (and target duration) accepted. A segment is fetched within the
/// request deadline while a real-time client drains it, so longer segments are refused.
pub const MAX_SEGMENT_DURATION: Duration = Duration::from_secs(20);
/// How many segments behind the live edge a viewer starts.
pub const START_BACK: usize = 3;
/// A viewer ends when no new segment has been delivered for this long.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(45);
/// An unopened or detached JSON lease expires after this long.
pub const LEASE_IDLE: Duration = Duration::from_secs(60);
/// A media sequence this far behind the viewer's position is treated as an origin restart.
const MAX_SEQUENCE_LAG: u64 = 8;
/// A playlist that stays wholly behind the viewer's position for three target durations,
/// within these bounds, is treated as a restart too.
const BEHIND_MIN: Duration = Duration::from_secs(2);
const BEHIND_MAX: Duration = Duration::from_secs(20);
const DEFAULT_TARGET: Duration = Duration::from_secs(6);
const MIN_RELOAD: Duration = Duration::from_millis(500);
const MAX_RELOAD: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TS_PACKET: usize = 188;
const TS_SYNC: u8 = 0x47;

/// What a lease's stat stub reports about the selector it was started for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseInfo {
    pub public_id: String,
    pub metadata: StreamMetadata,
}

/// Snapshot for a lease's stat stub.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseStatus {
    pub viewers: usize,
    pub downloaded: u64,
    pub info: LeaseInfo,
}

struct Lease {
    url: FetchUrl,
    info: LeaseInfo,
    cancel: watch::Sender<bool>,
    viewers: usize,
    idle_until: Instant,
    downloaded: Arc<AtomicU64>,
}

/// Runtime-owned HLS-as-TS service. Every limit is fixed and finite.
pub struct HlsAsTs {
    policy: FetchPolicy,
    pool: ResourceClientPool,
    viewers: Arc<Semaphore>,
    leases: Mutex<HashMap<String, Lease>>,
    idle_timeout: Duration,
    request_timeout: Duration,
    /// `stream.origin_hls.as_ts`: whether new requests are served as TS. Leases already minted
    /// keep serving while it is off.
    accepting: std::sync::atomic::AtomicBool,
}

impl HlsAsTs {
    pub fn new(policy: FetchPolicy) -> Arc<Self> {
        Arc::new(Self {
            policy,
            pool: ResourceClientPool::default(),
            viewers: Arc::new(Semaphore::new(MAX_VIEWERS)),
            leases: Mutex::new(HashMap::new()),
            idle_timeout: IDLE_TIMEOUT,
            request_timeout: REQUEST_TIMEOUT,
            accepting: std::sync::atomic::AtomicBool::new(true),
        })
    }

    /// Whether new requests are served as TS.
    pub fn accepting(&self) -> bool {
        self.accepting.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Turn TS output for new requests on or off.
    pub fn set_accepting(&self, accepting: bool) {
        self.accepting
            .store(accepting, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    fn with_timeouts(policy: FetchPolicy, idle: Duration, request: Duration) -> Arc<Self> {
        let mut service = Self::new(policy);
        let inner = Arc::get_mut(&mut service).unwrap();
        inner.idle_timeout = idle;
        inner.request_timeout = request;
        service
    }

    /// Viewers currently holding a task slot.
    pub fn active_viewers(&self) -> usize {
        MAX_VIEWERS - self.viewers.available_permits()
    }

    /// Admit an origin URL for a JSON lease. Nothing is fetched until the lease is opened.
    pub fn mint(&self, raw_url: &str, info: LeaseInfo) -> Result<String, OriginError> {
        let url =
            FetchUrl::parse_source(raw_url, self.policy).map_err(|_| OriginError::InvalidSource)?;
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap();
        purge(&mut leases, now);
        if leases.len() >= MAX_LEASES {
            let unused = leases
                .iter()
                .filter(|(_, lease)| lease.viewers == 0)
                .min_by_key(|(_, lease)| lease.idle_until)
                .map(|(token, _)| token.clone())
                .ok_or(OriginError::Busy)?;
            leases.remove(&unused);
        }
        let token = crate::origin_hls::random_token();
        let (cancel, _) = watch::channel(false);
        leases.insert(
            token.clone(),
            Lease {
                url,
                info,
                cancel,
                viewers: 0,
                idle_until: now + LEASE_IDLE,
                downloaded: Arc::new(AtomicU64::new(0)),
            },
        );
        Ok(token)
    }

    /// End a lease and every viewer attached to it.
    pub fn stop(&self, token: &str) -> bool {
        let lease = self.leases.lock().unwrap().remove(token);
        lease.is_some_and(|lease| {
            lease.cancel.send_replace(true);
            true
        })
    }

    /// Report a live lease and keep it from expiring, as a stat poll does for swarm leases.
    pub fn status(&self, token: &str) -> Option<LeaseStatus> {
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap();
        purge(&mut leases, now);
        let lease = leases.get_mut(token)?;
        lease.idle_until = lease.idle_until.max(now + LEASE_IDLE);
        Some(LeaseStatus {
            viewers: lease.viewers,
            downloaded: lease.downloaded.load(Ordering::Relaxed),
            info: lease.info.clone(),
        })
    }

    /// Open a viewer for a JSON lease. A lease may be opened more than once; each open is a
    /// separate viewer against [`MAX_VIEWERS`].
    pub async fn open_lease(self: &Arc<Self>, token: &str) -> Result<TsStream, OriginError> {
        let (url, cancel, downloaded) = {
            let now = Instant::now();
            let mut leases = self.leases.lock().unwrap();
            purge(&mut leases, now);
            let lease = leases.get_mut(token).ok_or(OriginError::NotFound)?;
            lease.viewers += 1;
            (
                lease.url.clone(),
                lease.cancel.subscribe(),
                lease.downloaded.clone(),
            )
        };
        // Counted above; dropping the guard on any early return uncounts this viewer.
        let attach = LeaseAttach {
            service: self.clone(),
            token: token.to_owned(),
        };
        let mut stream = self.open_url(url, cancel, None, Some(downloaded)).await?;
        stream.attach = Some(attach);
        Ok(stream)
    }

    /// Open a viewer for an origin URL directly (direct `/ace/getstream`, or a compat lease
    /// that resolved late). `cancel` and `deadline` bound the viewer from outside, and
    /// `downloaded`, when given, counts the bytes sent.
    pub async fn open(
        self: &Arc<Self>,
        raw_url: &str,
        cancel: watch::Receiver<bool>,
        deadline: Option<Instant>,
        downloaded: Option<Arc<AtomicU64>>,
    ) -> Result<TsStream, OriginError> {
        let url =
            FetchUrl::parse_source(raw_url, self.policy).map_err(|_| OriginError::InvalidSource)?;
        self.open_url(url, cancel, deadline, downloaded).await
    }

    async fn open_url(
        self: &Arc<Self>,
        url: FetchUrl,
        cancel: watch::Receiver<bool>,
        deadline: Option<Instant>,
        downloaded: Option<Arc<AtomicU64>>,
    ) -> Result<TsStream, OriginError> {
        let permit = self
            .viewers
            .clone()
            .try_acquire_owned()
            .map_err(|_| OriginError::Busy)?;
        let mut stop = cancel.clone();
        let start = tokio::select! {
            biased;
            _ = stopped(&mut stop, deadline) => return Err(OriginError::Cancelled),
            start = self.start(&url, cancel.clone()) => start?,
        };
        let (tx, rx) = mpsc::channel(QUEUE_FRAMES);
        let failure = Arc::new(OnceLock::new());
        let viewer = Viewer {
            service: self.clone(),
            media_url: start.media_url.clone(),
            cancel,
            deadline,
            tx,
            downloaded,
            delivered: false,
            _permit: permit,
        };
        tokio::spawn(viewer.run(start, failure.clone()));
        Ok(TsStream {
            rx,
            failure,
            done: false,
            attach: None,
        })
    }

    /// Resolve the media playlist and open the first segment's response, so a refused or
    /// broken origin is an HTTP error instead of an empty 200 body. A segment that fails
    /// with an origin error is skipped, as later segments are, and the next planned one is
    /// tried; the open fails with the last error only when every planned segment (at most
    /// [`START_BACK`]) fails.
    ///
    /// The whole start, playlists and every segment attempt together, shares one request
    /// timeout, so an origin that accepts connections but never answers fails the open
    /// within that time rather than once per attempt. A playlist or segment request still
    /// waiting when the budget runs out fails as a header timeout, the error it would have
    /// reported itself, so the code does not depend on which of the two timers fires first.
    async fn start(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<Start, OriginError> {
        let budget = Instant::now() + self.request_timeout;
        let (media_url, playlist, base, fetched_at) =
            tokio::time::timeout_at(budget, self.resolve_media(url, cancel.clone()))
                .await
                .unwrap_or(Err(FetchError::HeadersTimeout.into()))?;
        let mut cursor = Cursor::default();
        let mut rest = cursor.plan(&playlist, Instant::now()).segments;
        let mut first = None;
        let mut last_error = None;
        for index in rest.by_ref() {
            let segment = &playlist.segments()[index];
            cursor.next = Some(segment.sequence.saturating_add(1));
            let uri = &playlist.references()[segment.reference_index].uri;
            let url = base.join_reference(uri, self.policy)?;
            let opened = tokio::time::timeout_at(budget, self.open_segment(&url, cancel.clone()))
                .await
                .unwrap_or(Err(FetchError::HeadersTimeout.into()));
            match opened {
                Ok(response) => {
                    first = Some(response);
                    break;
                }
                Err(error) if is_origin_failure(error) => {
                    crate::alog!("[hls-ts] first segment skipped: {}", error.code());
                    last_error = Some(error);
                    if Instant::now() >= budget {
                        break;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        if let (None, Some(error)) = (&first, last_error) {
            return Err(error);
        }
        Ok(Start {
            media_url,
            playlist,
            base,
            cursor,
            rest,
            first,
            fetched_at,
        })
    }

    /// Fetch the origin playlist and, for a master, its best self-contained variant. Only
    /// one level of indirection is followed.
    async fn resolve_media(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<(FetchUrl, Playlist, FetchUrl, Instant), OriginError> {
        // RFC 8216 6.3.4 measures the reload interval from when the media playlist
        // load began. A master playlist's own fetch is not that load.
        let fetched_at = Instant::now();
        let (playlist, base) = self.fetch_playlist(url, cancel.clone()).await?;
        let (media_url, playlist, base, fetched_at) = if playlist.media_timeline().is_some() {
            (url.clone(), playlist, base, fetched_at)
        } else {
            let variant = playlist
                .best_self_contained_variant()
                .ok_or(OriginError::UnsupportedPlaylist)?;
            let media_url = base.join_reference(&variant.uri, self.policy)?;
            let fetched_at = Instant::now();
            let (playlist, base) = self.fetch_playlist(&media_url, cancel).await?;
            (media_url, playlist, base, fetched_at)
        };
        check_joinable(&playlist)?;
        Ok((media_url, playlist, base, fetched_at))
    }

    async fn fetch_playlist(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<(Playlist, FetchUrl), OriginError> {
        let mut response = self
            .pool
            .open_playlist_resource(url, self.policy, self.limits(), cancel.clone())
            .await?;
        if response.status != 200 {
            return Err(OriginError::InvalidPlaylist);
        }
        if response
            .content_length
            .is_some_and(|len| len > MAX_PLAYLIST_BYTES as u64)
        {
            return Err(OriginError::TooLarge);
        }
        let mut bytes = BytesMut::new();
        while let Some(chunk) = response.body.next_chunk().await? {
            if chunk.len() > MAX_PLAYLIST_BYTES.saturating_sub(bytes.len()) {
                return Err(OriginError::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        if response.content_encoding == ResourceEncoding::Gzip {
            let deadline = response.deadline;
            bytes = compression::decode_gzip(&bytes, MAX_PLAYLIST_BYTES, || {
                if *cancel.borrow() {
                    Err(OriginError::Cancelled)
                } else if Instant::now() >= deadline {
                    Err(OriginError::Timeout)
                } else {
                    Ok(())
                }
            })?;
        }
        // Retention is not used here; any finite cap is equivalent.
        let playlist = Playlist::parse(&bytes, REQUEST_TIMEOUT)?;
        Ok((playlist, response.final_url))
    }

    /// Open one segment's response. Only a 200 is accepted.
    async fn open_segment(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<ResourceResponse, OriginError> {
        let response = self
            .pool
            .open_resource(url, self.policy, self.limits(), None, cancel)
            .await?;
        if response.status != 200 {
            return Err(FetchError::UnsupportedResponse.into());
        }
        if response
            .content_length
            .is_some_and(|len| len > MAX_SEGMENT_BYTES)
        {
            return Err(OriginError::TooLarge);
        }
        Ok(response)
    }

    fn limits(&self) -> FetchLimits {
        FetchLimits {
            connect_timeout: CONNECT_TIMEOUT,
            headers_timeout: self.request_timeout,
            source_response: true,
        }
    }
}

/// An origin failure that is specific to one segment request (an HTTP error status, a
/// connection failure or reset, a timeout), so the next segment is worth trying. Policy
/// refusals and cancellation are not.
fn is_origin_failure(error: OriginError) -> bool {
    matches!(
        error,
        OriginError::Timeout
            | OriginError::Fetch(
                FetchError::ResourceHttpStatus(_)
                    | FetchError::HttpStatus
                    | FetchError::UnsupportedResponse
                    | FetchError::DnsTimeout
                    | FetchError::DnsFailed
                    | FetchError::ConnectTimeout
                    | FetchError::ConnectFailed
                    | FetchError::TlsFailed
                    | FetchError::HeadersTimeout
                    | FetchError::BodyFailed
                    | FetchError::BodyTimeout
            )
    )
}

/// A media playlist whose segments can be joined into one TS body. `EXT-X-KEY` with any
/// method other than `NONE` (AES-128, SAMPLE-AES) is already refused by the parser.
fn check_joinable(playlist: &Playlist) -> Result<(), OriginError> {
    if playlist.media_timeline().is_none()
        || !playlist.has_whole_segments()
        || playlist
            .target_duration()
            .is_some_and(|target| target > MAX_SEGMENT_DURATION)
        || playlist
            .segments()
            .iter()
            .any(|segment| segment.duration > MAX_SEGMENT_DURATION)
    {
        return Err(OriginError::UnsupportedPlaylist);
    }
    Ok(())
}

fn purge(leases: &mut HashMap<String, Lease>, now: Instant) {
    leases.retain(|_, lease| lease.viewers > 0 || lease.idle_until > now);
}

/// Completes when the viewer must stop: cancelled, or past its deadline.
async fn stopped(cancel: &mut watch::Receiver<bool>, deadline: Option<Instant>) {
    let cancelled = async {
        loop {
            if *cancel.borrow_and_update() {
                return;
            }
            if cancel.changed().await.is_err() {
                // A dropped sender is not a stop request.
                std::future::pending::<()>().await;
            }
        }
    };
    match deadline {
        Some(deadline) => {
            tokio::select! {
                _ = cancelled => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
        None => cancelled.await,
    }
}

/// Keeps a lease alive while one of its viewers' bodies is still owned by the client.
struct LeaseAttach {
    service: Arc<HlsAsTs>,
    token: String,
}

impl Drop for LeaseAttach {
    fn drop(&mut self) {
        let mut leases = self.service.leases.lock().unwrap();
        if let Some(lease) = leases.get_mut(&self.token) {
            lease.viewers = lease.viewers.saturating_sub(1);
            lease.idle_until = Instant::now() + LEASE_IDLE;
        }
    }
}

/// One viewer's TS body. Dropping it ends the viewer's task.
pub struct TsStream {
    rx: mpsc::Receiver<Bytes>,
    /// Set by the viewer before it closes the queue when the body must end with an error.
    failure: Arc<OnceLock<&'static str>>,
    done: bool,
    attach: Option<LeaseAttach>,
}

impl TsStream {
    pub fn into_stream(self) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        futures::stream::unfold(self, |mut stream| async move {
            if stream.done {
                return None;
            }
            match stream.rx.recv().await {
                Some(bytes) => Some((Ok(bytes), stream)),
                None => {
                    stream.done = true;
                    let code = *stream.failure.get()?;
                    Some((Err(std::io::Error::other(code)), stream))
                }
            }
        })
    }
}

/// The first playlist and segment, resolved before the client is answered.
struct Start {
    media_url: FetchUrl,
    playlist: Playlist,
    base: FetchUrl,
    cursor: Cursor,
    /// The rest of the first plan, after `first`.
    rest: std::ops::Range<usize>,
    first: Option<ResourceResponse>,
    /// When the media playlist load that produced `playlist` began.
    fetched_at: Instant,
}

/// Why a viewer stopped handling a segment.
#[derive(Debug)]
enum SegmentError {
    /// The client left, the lease was stopped, or the deadline passed.
    Stopped,
    /// The viewer cannot continue; the body ends with this code.
    Fatal(&'static str),
    /// A transient origin failure. The segment is skipped.
    Origin(OriginError),
}

/// How a viewer ended.
enum End {
    /// The playlist ended or the origin went idle.
    Finished,
    /// The client left, the lease was stopped, or the deadline passed.
    Stopped,
    Failed(&'static str),
}

struct Viewer {
    service: Arc<HlsAsTs>,
    media_url: FetchUrl,
    cancel: watch::Receiver<bool>,
    deadline: Option<Instant>,
    tx: mpsc::Sender<Bytes>,
    downloaded: Option<Arc<AtomicU64>>,
    delivered: bool,
    _permit: OwnedSemaphorePermit,
}

impl Viewer {
    async fn run(mut self, start: Start, failure: Arc<OnceLock<&'static str>>) {
        let code = match self.follow(start).await {
            End::Failed(code) => Some(code),
            End::Finished if !self.delivered => {
                crate::alog!("[hls-ts] no origin segment could be delivered; ending viewer");
                Some("origin_no_segments")
            }
            End::Finished | End::Stopped => None,
        };
        if let Some(code) = code {
            let _ = failure.set(code);
        }
        // Dropping `self` closes the queue; the client reads what is queued, then the code.
    }

    async fn follow(&mut self, start: Start) -> End {
        let Start {
            mut playlist,
            mut base,
            mut cursor,
            rest,
            mut first,
            fetched_at,
            ..
        } = start;
        let mut fetched_at = fetched_at;
        let mut aligner = TsAligner::default();
        let mut last_progress = Instant::now();
        let mut segments = rest;
        loop {
            let mut progressed = false;
            if let Some(response) = first.take() {
                match self.deliver(response, &mut aligner).await {
                    Ok(()) => progressed = true,
                    Err(error) => {
                        if let Some(end) = segment_end(error) {
                            return end;
                        }
                    }
                }
            }
            for index in segments {
                let segment = &playlist.segments()[index];
                let reference = &playlist.references()[segment.reference_index];
                cursor.next = Some(segment.sequence.saturating_add(1));
                let url = match base.join_reference(&reference.uri, self.service.policy) {
                    Ok(url) => url,
                    Err(error) => {
                        crate::alog!("[hls-ts] segment refused: {}", error.code());
                        continue;
                    }
                };
                match self.segment(&url, &mut aligner).await {
                    Ok(()) => progressed = true,
                    Err(error) => {
                        if let Some(end) = segment_end(error) {
                            return end;
                        }
                    }
                }
            }
            if playlist.ended() {
                return End::Finished;
            }
            let now = Instant::now();
            if progressed {
                last_progress = now;
            } else if now.duration_since(last_progress) >= self.service.idle_timeout {
                crate::alog!("[hls-ts] no new origin segments; ending viewer");
                return End::Finished;
            }
            let target = playlist.target_duration().unwrap_or(DEFAULT_TARGET);
            // RFC 8216 6.3.4: the next reload is due one target duration after the previous
            // playlist load began, or half of that when the load brought nothing new.
            // Delivery already spent counts, so a player that drained the segment at 1x
            // is not stalled for another target once the bytes have been sent.
            let interval =
                if progressed { target } else { target / 2 }.clamp(MIN_RELOAD, MAX_RELOAD);
            let wait = interval.saturating_sub(fetched_at.elapsed());
            let mut stop = self.cancel.clone();
            tokio::select! {
                biased;
                _ = stopped(&mut stop, self.deadline) => return End::Stopped,
                _ = self.tx.closed() => return End::Stopped,
                _ = tokio::time::sleep(wait) => {}
            }
            fetched_at = Instant::now();
            // Boxed: keeps the reload state out of this task's own future.
            let reload = Box::pin(
                self.service
                    .fetch_playlist(&self.media_url, self.cancel.clone()),
            );
            let reload = tokio::select! {
                biased;
                _ = stopped(&mut stop, self.deadline) => return End::Stopped,
                _ = self.tx.closed() => return End::Stopped,
                reload = reload => reload,
            };
            match reload.and_then(|(next, next_base)| {
                check_joinable(&next)?;
                Ok((next, next_base))
            }) {
                Ok((next, next_base)) => {
                    playlist = next;
                    base = next_base;
                }
                Err(OriginError::UnsupportedPlaylist) => {
                    crate::alog!("[hls-ts] origin playlist became unsupported; ending viewer");
                    return End::Failed("unsupported_origin_playlist");
                }
                // Transient: keep the previous playlist, which yields nothing new, and let
                // the idle bound end the viewer if the origin does not recover.
                Err(error) => crate::alog!("[hls-ts] playlist reload failed: {}", error.code()),
            }
            let plan = cursor.plan(&playlist, Instant::now());
            if plan.reset {
                crate::alog!("[hls-ts] origin media sequence restarted; rejoining the live edge");
            } else if plan.skipped > 0 {
                crate::alog!(
                    "[hls-ts] fell behind the origin playlist; skipped {} segment(s)",
                    plan.skipped
                );
            }
            segments = plan.segments;
        }
    }

    /// Fetch one segment and forward its body as whole TS packets.
    async fn segment(
        &mut self,
        url: &FetchUrl,
        aligner: &mut TsAligner,
    ) -> Result<(), SegmentError> {
        let mut stop = self.cancel.clone();
        // Boxed: keeps the request state out of this task's own future.
        let opened = Box::pin(self.service.open_segment(url, self.cancel.clone()));
        let response = tokio::select! {
            biased;
            _ = stopped(&mut stop, self.deadline) => return Err(SegmentError::Stopped),
            _ = self.tx.closed() => return Err(SegmentError::Stopped),
            opened = opened => opened.map_err(SegmentError::Origin)?,
        };
        self.deliver(response, aligner).await
    }

    /// Forward an opened segment's body as whole TS packets.
    async fn deliver(
        &mut self,
        mut response: ResourceResponse,
        aligner: &mut TsAligner,
    ) -> Result<(), SegmentError> {
        let mut stop = self.cancel.clone();
        // A backpressured read can return one parser buffer (up to about 408 KiB) at once.
        // Slicing it keeps the segment instead of skipping it, and copies nothing.
        response.body.split_oversized_frames();
        let segment_deadline = response.deadline;
        aligner.begin_segment();
        let mut total = 0_u64;
        loop {
            let chunk = tokio::select! {
                biased;
                _ = stopped(&mut stop, self.deadline) => return Err(SegmentError::Stopped),
                _ = self.tx.closed() => return Err(SegmentError::Stopped),
                chunk = response.body.next_chunk() => chunk,
            };
            let chunk = match chunk {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                // Packets already forwarded stay forwarded and the segment is never fetched
                // again; a truncated segment ends on a packet boundary, which demuxers
                // tolerate.
                Err(error) => return Err(SegmentError::Origin(error.into())),
            };
            total += chunk.len() as u64;
            if total > MAX_SEGMENT_BYTES {
                // Only a body without a usable Content-Length gets this far.
                crate::alog!(
                    "[hls-ts] segment cut at the {} MiB size cap",
                    MAX_SEGMENT_BYTES >> 20
                );
                return Err(SegmentError::Origin(OriginError::TooLarge));
            }
            let (joined, body) = aligner
                .push(chunk)
                .map_err(|NotTs| SegmentError::Fatal("unsupported_origin_segment"))?;
            for piece in [joined, body].into_iter().flatten() {
                self.forward(piece, &mut stop, segment_deadline).await?;
            }
        }
        let dropped = aligner.finish_segment();
        if dropped > 0 {
            crate::alog!("[hls-ts] dropped a {dropped}-byte partial packet at a segment end");
        }
        Ok(())
    }

    /// Queue one piece for the client. Waiting for queue space past the segment's request
    /// deadline means the client reads slower than real time: the viewer ends rather than
    /// cut every later segment short.
    async fn forward(
        &mut self,
        piece: Bytes,
        stop: &mut watch::Receiver<bool>,
        segment_deadline: Instant,
    ) -> Result<(), SegmentError> {
        let len = piece.len() as u64;
        match self.tx.try_send(piece) {
            Ok(()) => {}
            Err(TrySendError::Closed(_)) => return Err(SegmentError::Stopped),
            Err(TrySendError::Full(piece)) => tokio::select! {
                biased;
                _ = stopped(stop, self.deadline) => return Err(SegmentError::Stopped),
                sent = self.tx.send(piece) => sent.map_err(|_| SegmentError::Stopped)?,
                _ = tokio::time::sleep_until(segment_deadline) => {
                    crate::alog!("[hls-ts] client reads slower than real time; ending viewer");
                    return Err(SegmentError::Fatal("client_too_slow"));
                }
            },
        }
        self.delivered = true;
        if let Some(downloaded) = &self.downloaded {
            downloaded.fetch_add(len, Ordering::Relaxed);
        }
        Ok(())
    }
}

/// How a segment error ends the viewer, if it does. Origin failures skip the segment.
fn segment_end(error: SegmentError) -> Option<End> {
    match error {
        SegmentError::Stopped => Some(End::Stopped),
        SegmentError::Fatal(code) => {
            if code == "unsupported_origin_segment" {
                crate::alog!("[hls-ts] origin segment is not MPEG-TS; ending viewer");
            }
            Some(End::Failed(code))
        }
        SegmentError::Origin(error) => {
            crate::alog!("[hls-ts] segment skipped: {}", error.code());
            None
        }
    }
}

/// Which segments of a playlist to fetch next, by media sequence number.
#[derive(Default)]
struct Cursor {
    next: Option<u64>,
    discontinuity: Option<u64>,
    /// Last media sequence of the previous playlist.
    last: Option<u64>,
    /// Since when every reload has ended before `next`, and the last media sequence then.
    behind_since: Option<(Instant, u64)>,
}

struct Plan {
    segments: std::ops::Range<usize>,
    skipped: u64,
    reset: bool,
}

impl Plan {
    fn new(segments: std::ops::Range<usize>, skipped: u64, reset: bool) -> Self {
        Self {
            segments,
            skipped,
            reset,
        }
    }
}

impl Cursor {
    fn plan(&mut self, playlist: &Playlist, now: Instant) -> Plan {
        let segments = playlist.segments();
        let live_edge = segments.len().saturating_sub(START_BACK)..segments.len();
        let (Some(first), Some(last)) = (segments.first(), segments.last()) else {
            return Plan::new(0..0, 0, false);
        };
        let previous_last = self.last.replace(last.sequence);
        // A lower discontinuity sequence on a playlist that moved forward can only come from
        // a restarted origin; a higher one is normal as discontinuities slide out of the
        // window, and a lower one on a playlist that did not move is a stale cached copy.
        let discontinuity = playlist.discontinuity_sequence();
        let restarted = matches!(
            (self.discontinuity, discontinuity),
            (Some(seen), Some(current)) if current < seen
        ) && previous_last.is_some_and(|previous| last.sequence > previous);
        self.discontinuity = discontinuity;
        let Some(next) = self.next else {
            return Plan::new(live_edge, 0, false);
        };
        let end = last.sequence.saturating_add(1);
        let reset = restarted
            || end.saturating_add(MAX_SEQUENCE_LAG) < next
            || (end < next && {
                // Wholly behind: a stale reload, or a restart to a nearby sequence. Only a
                // playlist that keeps advancing while behind is a restart; a frozen one is a
                // stale cache, which the idle bound ends if it never recovers.
                let (since, behind_last) = *self.behind_since.get_or_insert((now, last.sequence));
                let target = playlist.target_duration().unwrap_or(DEFAULT_TARGET);
                playlist.ended()
                    || (last.sequence > behind_last
                        && now.duration_since(since) >= (target * 3).clamp(BEHIND_MIN, BEHIND_MAX))
            });
        if reset {
            self.behind_since = None;
            return Plan::new(live_edge, 0, true);
        }
        if end < next {
            return Plan::new(segments.len()..segments.len(), 0, false);
        }
        self.behind_since = None;
        if first.sequence > next {
            return Plan::new(0..segments.len(), first.sequence - next, false);
        }
        // Sequence numbers are consecutive within one playlist.
        let start = segments.partition_point(|segment| segment.sequence < next);
        Plan::new(start..segments.len(), 0, false)
    }
}

/// The body did not start with, or lost, MPEG-TS packet sync.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NotTs;

/// Re-cuts origin body frames on 188-byte packet boundaries without copying them.
///
/// Packet-aligned runs are forwarded as zero-copy slices of the origin frame. Only a packet
/// split across two frames is reassembled, in a fixed 188-byte buffer. A partial packet left
/// at the end of a segment is dropped so the next segment starts aligned. Every packet must
/// begin with the sync byte; anything else (fMP4, raw AAC, encrypted payloads) is refused.
pub(crate) struct TsAligner {
    carry: [u8; TS_PACKET],
    carry_len: usize,
}

impl Default for TsAligner {
    fn default() -> Self {
        Self {
            carry: [0; TS_PACKET],
            carry_len: 0,
        }
    }
}

impl TsAligner {
    pub(crate) fn begin_segment(&mut self) {
        self.carry_len = 0;
    }

    /// Returns a reassembled packet (when a split packet completes) and the aligned run.
    pub(crate) fn push(
        &mut self,
        mut frame: Bytes,
    ) -> Result<(Option<Bytes>, Option<Bytes>), NotTs> {
        let mut joined = None;
        if self.carry_len > 0 {
            let take = (TS_PACKET - self.carry_len).min(frame.len());
            self.carry[self.carry_len..self.carry_len + take].copy_from_slice(&frame[..take]);
            self.carry_len += take;
            let _ = frame.split_to(take);
            if self.carry_len < TS_PACKET {
                return Ok((None, None));
            }
            joined = Some(Bytes::copy_from_slice(&self.carry));
            self.carry_len = 0;
        }
        let whole = frame.len() - frame.len() % TS_PACKET;
        if frame[..whole]
            .iter()
            .step_by(TS_PACKET)
            .any(|&byte| byte != TS_SYNC)
        {
            return Err(NotTs);
        }
        if whole < frame.len() {
            let tail = &frame[whole..];
            if tail[0] != TS_SYNC {
                return Err(NotTs);
            }
            self.carry[..tail.len()].copy_from_slice(tail);
            self.carry_len = tail.len();
            frame.truncate(whole);
        }
        Ok((joined, (!frame.is_empty()).then_some(frame)))
    }

    /// Ends a segment, returning how many bytes of a trailing partial packet were dropped.
    pub(crate) fn finish_segment(&mut self) -> usize {
        std::mem::take(&mut self.carry_len)
    }
}
