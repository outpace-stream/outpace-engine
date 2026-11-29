//! Opt-in HLS-as-TS output (`OUTPACE_HLS_AS_TS`) for HTTP-origin HLS descriptors.
//!
//! Some clients of the AceStream HTTP API only accept MPEG-TS from `/ace/getstream`. For a
//! descriptor that names a live HTTP(S) HLS origin, this module follows the origin's media
//! playlist (the last variant of a master playlist) and forwards its unencrypted MPEG-TS
//! segments, in order, as one continuous body.
//!
//! Each viewer owns exactly one bounded task. It joins the live edge a few segments back,
//! fetches one segment at a time through the guarded resource fetcher (public destinations
//! only, every redirect re-admitted and DNS-pinned), and forwards the origin's body frames
//! zero-copy into a small bounded queue. The task ends when the client leaves, the lease is
//! stopped, the playlist ends, or no new segment arrives within [`IDLE_TIMEOUT`]. This is
//! not the managed relay (`origin_hls`), which rewrites playlists for a player to fetch.
//!
//! Origin URLs never appear in diagnostics or responses.

use crate::origin_hls::{compression, OriginError};
use ace_media::hls_input::{Playlist, MAX_PLAYLIST_BYTES};
use ace_swarm::http_fetch::{
    FetchError, FetchLimits, FetchPolicy, FetchUrl, ResourceClientPool, ResourceEncoding,
};
use ace_swarm::types::StreamMetadata;
use bytes::{Bytes, BytesMut};
use futures::Stream;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// Concurrent viewers, each with one task and at most one origin request in flight.
pub const MAX_VIEWERS: usize = 16;
/// Outstanding JSON leases (`/ace/hlsts/{token}`), opened or not.
pub const MAX_LEASES: usize = 64;
/// Origin body pieces queued per viewer. A piece is at most 256 KiB, a zero-copy slice of
/// one HTTP parser frame (at most 417,792 bytes). One viewer therefore keeps at most 8
/// such frames alive, about 3.2 MiB, and all viewers about 51 MiB.
pub const QUEUE_FRAMES: usize = 8;
/// Largest single segment response accepted.
pub const MAX_SEGMENT_BYTES: u64 = 32 * 1024 * 1024;
/// How many segments behind the live edge a viewer starts.
pub const START_BACK: usize = 3;
/// A viewer ends when no new segment has been delivered for this long.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(45);
/// An unopened or detached JSON lease expires after this long.
pub const LEASE_IDLE: Duration = Duration::from_secs(60);
/// A media sequence this far behind the viewer's position is treated as an origin restart.
const MAX_SEQUENCE_LAG: u64 = 8;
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
}

impl HlsAsTs {
    pub fn new(policy: FetchPolicy) -> Arc<Self> {
        Arc::new(Self {
            policy,
            pool: ResourceClientPool::default(),
            viewers: Arc::new(Semaphore::new(MAX_VIEWERS)),
            leases: Mutex::new(HashMap::new()),
            idle_timeout: IDLE_TIMEOUT,
        })
    }

    #[cfg(test)]
    fn with_idle_timeout(policy: FetchPolicy, idle_timeout: Duration) -> Arc<Self> {
        let mut service = Self::new(policy);
        Arc::get_mut(&mut service).unwrap().idle_timeout = idle_timeout;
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
            return Err(OriginError::Busy);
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
    /// that resolved late). `cancel` and `deadline` bound the viewer from outside.
    pub async fn open(
        self: &Arc<Self>,
        raw_url: &str,
        cancel: watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<TsStream, OriginError> {
        let url =
            FetchUrl::parse_source(raw_url, self.policy).map_err(|_| OriginError::InvalidSource)?;
        self.open_url(url, cancel, deadline, None).await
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
        // The first playlist is resolved before answering, so an unusable origin is an
        // HTTP error instead of an empty 200 body.
        let (media_url, playlist, base) = tokio::select! {
            biased;
            _ = stopped(&mut stop, deadline) => return Err(OriginError::Cancelled),
            resolved = self.resolve_media(&url, cancel.clone()) => resolved?,
        };
        let (tx, rx) = mpsc::channel(QUEUE_FRAMES);
        let viewer = Viewer {
            service: self.clone(),
            media_url,
            cancel,
            deadline,
            tx,
            downloaded,
            _permit: permit,
        };
        tokio::spawn(viewer.run(playlist, base));
        Ok(TsStream { rx, attach: None })
    }

    /// Fetch the origin playlist and, for a master, its last variant. Only one level of
    /// indirection is followed.
    async fn resolve_media(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<(FetchUrl, Playlist, FetchUrl), OriginError> {
        let (playlist, base) = self.fetch_playlist(url, cancel.clone()).await?;
        let (media_url, playlist, base) = if playlist.media_timeline().is_some() {
            (url.clone(), playlist, base)
        } else {
            let variant = playlist
                .variants()
                .next_back()
                .ok_or(OriginError::UnsupportedPlaylist)?;
            let media_url = base.join_reference(&variant.uri, self.policy)?;
            let (playlist, base) = self.fetch_playlist(&media_url, cancel).await?;
            (media_url, playlist, base)
        };
        check_joinable(&playlist)?;
        Ok((media_url, playlist, base))
    }

    async fn fetch_playlist(
        &self,
        url: &FetchUrl,
        cancel: watch::Receiver<bool>,
    ) -> Result<(Playlist, FetchUrl), OriginError> {
        let mut response = self
            .pool
            .open_playlist_resource(url, self.policy, limits(), cancel.clone())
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
}

fn limits() -> FetchLimits {
    FetchLimits {
        connect_timeout: CONNECT_TIMEOUT,
        headers_timeout: REQUEST_TIMEOUT,
        source_response: true,
    }
}

/// A media playlist whose segments can be joined into one TS body. `EXT-X-KEY` with any
/// method other than `NONE` (AES-128, SAMPLE-AES) is already refused by the parser.
fn check_joinable(playlist: &Playlist) -> Result<(), OriginError> {
    if playlist.media_timeline().is_none() || !playlist.has_whole_segments() {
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
    rx: mpsc::Receiver<Result<Bytes, &'static str>>,
    attach: Option<LeaseAttach>,
}

impl TsStream {
    pub fn into_stream(self) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        futures::stream::unfold(self, |mut stream| async move {
            match stream.rx.recv().await? {
                Ok(bytes) => Some((Ok(bytes), stream)),
                Err(code) => {
                    stream.rx.close();
                    Some((Err(std::io::Error::other(code)), stream))
                }
            }
        })
    }
}

/// Why a viewer stopped handling a segment.
#[derive(Debug)]
enum SegmentError {
    /// The client left, the lease was stopped, or the deadline passed.
    Stopped,
    /// The body is not MPEG-TS (or lost packet sync); nothing more can be joined.
    NotTs,
    /// A transient origin failure. The segment is skipped.
    Origin(OriginError),
}

struct Viewer {
    service: Arc<HlsAsTs>,
    media_url: FetchUrl,
    cancel: watch::Receiver<bool>,
    deadline: Option<Instant>,
    tx: mpsc::Sender<Result<Bytes, &'static str>>,
    downloaded: Option<Arc<AtomicU64>>,
    _permit: OwnedSemaphorePermit,
}

impl Viewer {
    async fn run(self, mut playlist: Playlist, mut base: FetchUrl) {
        let mut cursor = Cursor::default();
        let mut aligner = TsAligner::default();
        let mut last_progress = Instant::now();
        loop {
            let mut progressed = false;
            let plan = cursor.plan(&playlist);
            if plan.reset {
                crate::alog!("[hls-ts] origin media sequence restarted; rejoining the live edge");
            } else if plan.skipped > 0 {
                crate::alog!(
                    "[hls-ts] fell behind the origin playlist; skipped {} segment(s)",
                    plan.skipped
                );
            }
            for index in plan.segments {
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
                    Err(SegmentError::Stopped) => return,
                    Err(SegmentError::NotTs) => {
                        crate::alog!("[hls-ts] origin segment is not MPEG-TS; ending viewer");
                        self.fail("unsupported_origin_segment").await;
                        return;
                    }
                    Err(SegmentError::Origin(error)) => {
                        crate::alog!("[hls-ts] segment skipped: {}", error.code());
                    }
                }
            }
            if playlist.ended() {
                return;
            }
            let now = Instant::now();
            if progressed {
                last_progress = now;
            } else if now.duration_since(last_progress) >= self.service.idle_timeout {
                crate::alog!("[hls-ts] no new origin segments; ending viewer");
                return;
            }
            let target = playlist.target_duration().unwrap_or(DEFAULT_TARGET);
            // RFC 8216 6.3.4: reload after the target duration, or half of it when the
            // previous reload brought nothing new.
            let wait = if progressed { target } else { target / 2 }.clamp(MIN_RELOAD, MAX_RELOAD);
            let mut stop = self.cancel.clone();
            tokio::select! {
                biased;
                _ = stopped(&mut stop, self.deadline) => return,
                _ = self.tx.closed() => return,
                _ = tokio::time::sleep(wait) => {}
            }
            let reload = tokio::select! {
                biased;
                _ = stopped(&mut stop, self.deadline) => return,
                _ = self.tx.closed() => return,
                reload = self.service.fetch_playlist(&self.media_url, self.cancel.clone()) => reload,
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
                    self.fail("unsupported_origin_playlist").await;
                    return;
                }
                // Transient: keep the previous playlist, which yields nothing new, and let
                // the idle bound end the viewer if the origin does not recover.
                Err(error) => crate::alog!("[hls-ts] playlist reload failed: {}", error.code()),
            }
        }
    }

    /// Fetch one segment and forward its body as whole TS packets.
    async fn segment(&self, url: &FetchUrl, aligner: &mut TsAligner) -> Result<(), SegmentError> {
        let mut stop = self.cancel.clone();
        let opened = tokio::select! {
            biased;
            _ = stopped(&mut stop, self.deadline) => return Err(SegmentError::Stopped),
            _ = self.tx.closed() => return Err(SegmentError::Stopped),
            opened = self.service.pool.open_resource(
                url,
                self.service.policy,
                limits(),
                None,
                self.cancel.clone(),
            ) => opened,
        };
        let mut response = opened.map_err(|error| SegmentError::Origin(error.into()))?;
        if response.status != 200 {
            return Err(SegmentError::Origin(FetchError::UnsupportedResponse.into()));
        }
        // A backpressured read can return one parser buffer (up to about 408 KiB) at once.
        // Slicing it keeps the segment instead of skipping it, and copies nothing.
        response.body.split_oversized_frames();
        if response
            .content_length
            .is_some_and(|len| len > MAX_SEGMENT_BYTES)
        {
            return Err(SegmentError::Origin(OriginError::TooLarge));
        }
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
                // Packets already forwarded stay forwarded; a truncated segment ends on a
                // packet boundary, which demuxers tolerate.
                Err(error) => return Err(SegmentError::Origin(error.into())),
            };
            total += chunk.len() as u64;
            if total > MAX_SEGMENT_BYTES {
                return Err(SegmentError::Origin(OriginError::TooLarge));
            }
            let (joined, body) = aligner.push(chunk).map_err(|NotTs| SegmentError::NotTs)?;
            for piece in [joined, body].into_iter().flatten() {
                self.forward(piece, &mut stop).await?;
            }
        }
        let dropped = aligner.finish_segment();
        if dropped > 0 {
            crate::alog!("[hls-ts] dropped a {dropped}-byte partial packet at a segment end");
        }
        Ok(())
    }

    /// Abort the client's body with a fixed code, so it does not look like a clean end.
    async fn fail(&self, code: &'static str) {
        let mut stop = self.cancel.clone();
        tokio::select! {
            biased;
            _ = stopped(&mut stop, self.deadline) => {}
            _ = self.tx.send(Err(code)) => {}
        }
    }

    async fn forward(
        &self,
        piece: Bytes,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<(), SegmentError> {
        let len = piece.len() as u64;
        tokio::select! {
            biased;
            _ = stopped(stop, self.deadline) => return Err(SegmentError::Stopped),
            sent = self.tx.send(Ok(piece)) => sent.map_err(|_| SegmentError::Stopped)?,
        }
        if let Some(downloaded) = &self.downloaded {
            downloaded.fetch_add(len, Ordering::Relaxed);
        }
        Ok(())
    }
}

/// Which segments of a playlist to fetch next, by media sequence number.
#[derive(Default)]
struct Cursor {
    next: Option<u64>,
}

struct Plan {
    segments: std::ops::Range<usize>,
    skipped: u64,
    reset: bool,
}

impl Cursor {
    fn plan(&self, playlist: &Playlist) -> Plan {
        let segments = playlist.segments();
        let live_edge = segments.len().saturating_sub(START_BACK)..segments.len();
        let (Some(first), Some(last)) = (segments.first(), segments.last()) else {
            return Plan {
                segments: 0..0,
                skipped: 0,
                reset: false,
            };
        };
        let Some(next) = self.next else {
            return Plan {
                segments: live_edge,
                skipped: 0,
                reset: false,
            };
        };
        if last
            .sequence
            .saturating_add(1)
            .saturating_add(MAX_SEQUENCE_LAG)
            < next
        {
            return Plan {
                segments: live_edge,
                skipped: 0,
                reset: true,
            };
        }
        if first.sequence > next {
            return Plan {
                segments: 0..segments.len(),
                skipped: first.sequence - next,
                reset: false,
            };
        }
        // Sequence numbers are consecutive within one playlist.
        let start = segments.partition_point(|segment| segment.sequence < next);
        Plan {
            segments: start..segments.len(),
            skipped: 0,
            reset: false,
        }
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
