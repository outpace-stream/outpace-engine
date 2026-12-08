use super::*;
use ace_swarm::vod::VodError;

#[cfg(test)]
tokio::task_local! {
    pub(super) static VOD_DISCOVERY: Arc<dyn Fn() -> Vec<SocketAddrV4> + Send + Sync>;
}

async fn discover_vod_peers(info: &VodInfo, announce_port: u16) -> Vec<SocketAddrV4> {
    #[cfg(test)]
    if let Ok(peers) = VOD_DISCOVERY.try_with(|discover| discover()) {
        return peers;
    }
    discover_peers(
        &info.trackers,
        &info.infohash,
        &random_peer_id(),
        announce_port,
    )
    .await
}

/// One whole verified piece from the cache, assembled chunk by chunk. `shared_block` is the
/// peer-facing API and refuses anything over one 16 KiB BitTorrent request, so asking it for a
/// whole multi-chunk piece always missed and every overlapping read re-downloaded the piece.
/// Any absent or short chunk is a miss rather than a shifted, partial piece.
async fn cached_piece(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    info: &VodInfo,
    piece: u64,
) -> Option<Bytes> {
    let length = info.piece_size(piece);
    let chunk_length = info.chunk_length;
    if length == 0 || length > ace_swarm::resolve::MAX_PIECE_LENGTH || chunk_length == 0 {
        return None;
    }
    let chunks = u16::try_from(length.div_ceil(chunk_length)).ok()?;
    // Check the first chunk before reserving a whole piece, so a miss allocates nothing extra.
    let (mut bytes, _) = PieceStore::shared_chunk(store, piece, 0).await?;
    if bytes.len() as u64 != length.min(chunk_length) {
        return None;
    }
    bytes.reserve_exact(length as usize - bytes.len());
    for index in 1..chunks {
        let (chunk, _) = PieceStore::shared_chunk(store, piece, index).await?;
        let expected = (length - u64::from(index) * chunk_length).min(chunk_length);
        if chunk.len() as u64 != expected {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    Some(Bytes::from(bytes))
}

/// Remember a discovery result for later range reads, but only a nonempty one: caching an empty
/// result would make a VOD whose first lookup found nobody unplayable for the store's lifetime.
fn remember_peers(slot: &mut Option<Vec<SocketAddrV4>>, discovered: &[SocketAddrV4]) {
    if !discovered.is_empty() {
        *slot = Some(discovered.to_vec());
    }
}

/// The leading run of `[first_piece, end_piece)` already present in `cache`. Returns those pieces'
/// bytes plus `download_from`, the first index still needing download — so `open_range` serves the
/// cached prefix from memory and only fetches `[download_from, end_piece)`. For the common
/// sequential-read pattern (each segment covers a still-hot piece plus at most one new one), the
/// shared piece is served from cache and never re-downloaded.
async fn cached_prefix(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    info: &VodInfo,
    first_piece: u64,
    end_piece: u64,
) -> (Vec<Bytes>, u64) {
    let mut prefix = Vec::new();
    let mut p = first_piece;
    while p < end_piece {
        match cached_piece(store, info, p).await {
            Some(bytes) => {
                prefix.push(bytes);
                p += 1;
            }
            None => break,
        }
    }
    (prefix, p)
}

/// A resolved VOD ready to serve byte ranges. Holds the descriptor geometry plus the discovery
/// inputs `open_range` needs, along with a shared bounded piece cache and reusable peer list for
/// the many range reads of one playback (HLS segments, seeks).
pub(super) struct AceVodContent {
    pub(super) peer_policy: ace_swarm::peer_policy::PeerPolicy,
    pub(super) info: Arc<VodInfo>,
    pub(super) bootstrap_peers: Vec<SocketAddrV4>,
    pub(super) announce_peer_port: tokio::sync::watch::Receiver<Option<u16>>,
    /// Shared cache/reseed store and the producer lease anchoring its registry lifetime.
    pub(super) store: (Arc<tokio::sync::Mutex<PieceStore>>, SeedLease),
    /// Nonempty discovery result reused across range reads until those peers fail to supply a piece.
    pub(super) peers: Arc<tokio::sync::Mutex<Option<Vec<SocketAddrV4>>>>,
    /// Serializes cache inspection plus download streams so overlapping requests never fetch
    /// and write the same piece concurrently.
    pub(super) range_lock: Arc<tokio::sync::Mutex<()>>,
    /// Set when a disk cache write failed because the disk is full. The running range stops,
    /// and every later range open fails with `no_space` until the handle is dropped.
    pub(super) no_space: Arc<std::sync::atomic::AtomicBool>,
    /// Per-file free-space preflight for a multi-file torrent; `None` for single-file content
    /// (checked once at resolution) and for test handles that skip the disk check.
    pub(super) file_preflight: Option<FilePreflight>,
}

/// Selected-file disk preflight state: one bit per raw `info.files` index whose check passed,
/// so each file is checked at most once per resolved handle (as a single-file VOD is checked
/// once per resolution). Bounded by the decoder's file-count limit.
pub(super) struct FilePreflight {
    passed: Box<[std::sync::atomic::AtomicU64]>,
    cache_dir: std::path::PathBuf,
    reserve: u64,
}

impl FilePreflight {
    pub(super) fn new(files: usize, cache_dir: std::path::PathBuf, reserve: u64) -> Self {
        Self {
            passed: (0..files.div_ceil(64))
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            cache_dir,
            reserve,
        }
    }

    fn passed(&self, index: usize) -> bool {
        self.passed.get(index / 64).is_some_and(|word| {
            word.load(std::sync::atomic::Ordering::Acquire) & (1 << (index % 64)) != 0
        })
    }

    fn mark(&self, index: usize) {
        if let Some(word) = self.passed.get(index / 64) {
            word.fetch_or(1 << (index % 64), std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl AceVodContent {
    /// Peers for this VOD. Reuse a nonempty result and use configured peers directly.
    async fn peers(&self) -> Vec<SocketAddrV4> {
        let mut guard = self.peers.lock().await;
        if self.peer_policy.is_private() {
            return self.peer_policy.endpoints();
        }
        if let Some(peers) = guard.as_ref() {
            return peers.clone();
        }
        let discovered = if self.bootstrap_peers.is_empty() {
            let announce_port = self.announce_peer_port.borrow().unwrap_or(0);
            discover_vod_peers(&self.info, announce_port).await
        } else {
            self.bootstrap_peers.clone()
        };
        remember_peers(&mut guard, &discovered);
        discovered
    }
}

#[async_trait]
impl VodContent for AceVodContent {
    fn content_length(&self) -> u64 {
        self.info.total_length
    }

    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let total = self.info.total_length;
        if total == 0 || start > end || end >= total {
            return Err(ProviderError::Backend(format!(
                "vod range [{start}, {end}] out of bounds for {total}-byte content"
            )));
        }
        if self.no_space.load(std::sync::atomic::Ordering::Acquire) {
            return Err(no_space_mid_download());
        }
        let piece_length = self.info.piece_length;
        let range_guard = self.range_lock.clone().lock_owned().await;
        // A range that held the lock while we waited may have filled the disk.
        if self.no_space.load(std::sync::atomic::Ordering::Acquire) {
            return Err(no_space_mid_download());
        }
        // The contiguous pieces covering [start, end]. `download_vod_pieces` verifies each whole
        // piece against its SHA-1 hash before emitting it, so trimming its output to the range
        // never yields an unverified byte.
        let first_piece = start / piece_length;
        let end_piece = end / piece_length + 1;

        // Serve any already-cached leading pieces from memory; only download the missing suffix.
        let (prefix, download_from) =
            cached_prefix(&self.store.0, &self.info, first_piece, end_piece).await;

        let (tx, rx) = mpsc::channel::<Bytes>(64);
        if download_from < end_piece {
            let mut peers = self.peers().await;
            crate::alog!(
                "[ace] open_range [{start}, {end}]: pieces [{download_from}, {end_piece}) \
                 (prefix {} cached), {} peer(s)",
                prefix.len(),
                peers.len()
            );
            // An empty first search is not a failed cached list. The next range
            // read tries again. Rediscovery below runs only after a nonempty list
            // was unable to supply a piece.
            if peers.is_empty() {
                return Err(ProviderError::NoPeers("no VOD peers discovered".into()));
            }
            let info = self.info.clone();
            let store = self.store.0.clone();
            let chunk_length = self.info.chunk_length;
            // Download the missing suffix, teeing every whole verified piece into the cache as it
            // streams so a later overlapping read finds it instead of re-downloading. Dropping
            // `drx` on cancellation also stops the downloader or an in-flight rediscovery.
            let (dtx, mut drx) = mpsc::channel::<Bytes>(64);
            let peer_policy = self.peer_policy.clone();
            let no_space = self.no_space.clone();
            let discovery = (self.bootstrap_peers.is_empty() && !peer_policy.is_private())
                .then(|| (self.peers.clone(), self.announce_peer_port.clone()));
            let download = async move {
                let mut next_piece = download_from;
                for retry in [false, true] {
                    let Err(error) = ace_swarm::vod::download_vod_pieces_with_peer_policy(
                        info.clone(),
                        peers,
                        dtx.clone(),
                        next_piece,
                        end_piece,
                        peer_policy.clone(),
                    )
                    .await
                    else {
                        break;
                    };
                    crate::alog!("[ace] vod range download attempt failed: {error:?}");
                    let (VodError::Unrecoverable(piece), Some((peer_cache, announce_peer_port))) =
                        (error, &discovery)
                    else {
                        break;
                    };
                    *peer_cache.lock().await = None;
                    if retry {
                        break;
                    }

                    let announce_port = announce_peer_port.borrow().unwrap_or(0);
                    peers = tokio::select! {
                        biased;
                        _ = dtx.closed() => break,
                        peers = discover_vod_peers(&info, announce_port) => peers,
                    };
                    if peers.is_empty() {
                        break;
                    }
                    remember_peers(&mut *peer_cache.lock().await, &peers);
                    // The coordinator already sent the verified prefix on this channel.
                    next_piece = piece;
                }
            };
            #[cfg(test)]
            let download = {
                let discovery = VOD_DISCOVERY.try_with(Arc::clone).ok();
                async move {
                    match discovery {
                        Some(discovery) => VOD_DISCOVERY.scope(discovery, download).await,
                        None => download.await,
                    }
                }
            };
            let downloader = tokio::spawn(download);
            tokio::spawn(async move {
                // Keep the range transaction serialized until the downloader has observed
                // cancellation and exited, not merely until the HTTP consumer drops its source.
                let _range_guard = range_guard;
                let mut idx = download_from;
                loop {
                    let piece = tokio::select! {
                        _ = tx.closed() => break,
                        piece = drx.recv() => match piece {
                            Some(piece) => piece,
                            None => break,
                        },
                    };
                    // The downloader emits only whole pieces after SHA-1 verification. Populate
                    // the shared store only here, never from partial/unverified peer blocks.
                    let mut disk_full = false;
                    for (chunk, data) in piece.chunks(chunk_length as usize).enumerate() {
                        let put = PieceStore::shared_try_put_chunk_with_header(
                            &store,
                            idx,
                            chunk as u16,
                            [0; 8],
                            data,
                        )
                        .await;
                        if put.is_err_and(crate::disk_space::is_no_space) {
                            disk_full = true;
                            break;
                        }
                    }
                    if disk_full {
                        // End the download instead of streaming on with a cache that can't
                        // keep pieces; later opens report `no_space` (#485).
                        no_space.store(true, std::sync::atomic::Ordering::Release);
                        crate::alog!("[vod] download stopped at piece {idx}: code=no_space");
                        break;
                    }
                    idx += 1;
                    if tx.send(piece).await.is_err() {
                        break;
                    }
                }
                drop(drx);
                let _ = downloader.await;
            });
        } else {
            drop(range_guard);
        }
        // else: the whole range is cached — `tx` drops here, closing `rx`, so the source emits
        // only the cached prefix.

        // The first covering piece begins at `first_piece * piece_length`; drop the bytes before
        // `start`, then emit exactly the range length.
        let skip = start - first_piece * piece_length;
        let emit_len = end - start + 1;
        Ok(Box::new(VodSource {
            prefix: prefix.into(),
            rx,
            skip,
            remaining: emit_len,
            emit_len,
        }))
    }

    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        self.info.files.as_deref()
    }

    /// Check that the selected file's covering pieces, minus those the shared store already
    /// holds, fit on the disk cache. Runs once per file per handle: one store inspection and
    /// one free-space query, never on the piece path.
    async fn prepare_file(&self, index: usize) -> Result<(), ProviderError> {
        let Some(file) = self
            .info
            .files
            .as_deref()
            .and_then(|files| files.get(index))
        else {
            return Err(ProviderError::Backend("VOD file index out of range".into()));
        };
        let Some(preflight) = &self.file_preflight else {
            return Ok(());
        };
        if file.length == 0 || preflight.passed(index) {
            return Ok(());
        }
        let piece_length = self.info.piece_length;
        let first_piece = file.offset / piece_length;
        let end_piece = (file.offset + file.length - 1) / piece_length + 1;
        let covering =
            (end_piece * piece_length).min(self.info.total_length) - first_piece * piece_length;
        let (budget, held) = {
            let guard = self.store.0.lock().await;
            if !guard.is_disk_backed() {
                preflight.mark(index);
                return Ok(());
            }
            let held = guard
                .have_pieces()
                .into_iter()
                .filter(|piece| (first_piece..end_piece).contains(piece))
                .map(|piece| self.info.piece_size(piece))
                .sum::<u64>();
            (guard.max_bytes(), held)
        };
        let dir = preflight.cache_dir.clone();
        let available =
            tokio::task::spawn_blocking(move || crate::disk_space::available_bytes(&dir))
                .await
                .ok()
                .flatten();
        crate::disk_space::check_fit(
            covering,
            budget,
            held,
            self.info.chunk_length,
            available,
            preflight.reserve,
        )
        .map_err(|no_space| {
            crate::alog!(
                "[vod] file start refused: code=no_space required={} available={}",
                no_space.required,
                no_space.available
            );
            ProviderError::NoSpace(no_space.message())
        })?;
        preflight.mark(index);
        Ok(())
    }
}

/// The `no_space` failure for a VOD whose disk cache filled while it downloaded.
pub(super) fn no_space_mid_download() -> ProviderError {
    ProviderError::NoSpace("not enough free disk space: the disk filled during the download".into())
}

/// Streams verified whole-piece bytes trimmed to a byte range: it drops `skip` leading bytes (the
/// offset of `start` inside the first covering piece) and stops after `emit_len` bytes, so a caller
/// only ever sees the requested `[start, end]`. Pieces come first from `prefix` (leading pieces
/// already in the VOD's cache) and then from `rx` (the freshly downloaded suffix) — a single
/// contiguous, in-order stream of the covering pieces.
pub(super) struct VodSource {
    /// Cached leading covering pieces, emitted (and trimmed) before anything from `rx`.
    pub(super) prefix: VecDeque<Bytes>,
    pub(super) rx: mpsc::Receiver<Bytes>,
    /// Bytes still to drop from the front before emitting (offset of `start` in the first piece).
    pub(super) skip: u64,
    /// Bytes still to emit before end-of-range.
    pub(super) remaining: u64,
    /// Total bytes this source will emit (the range length); constant after construction.
    pub(super) emit_len: u64,
}

#[async_trait]
impl VodByteSource for VodSource {
    fn content_length(&self) -> u64 {
        self.emit_len
    }
    async fn next(&mut self) -> Option<Bytes> {
        while self.remaining > 0 {
            // Cached prefix pieces first, then the downloaded suffix.
            let mut chunk = match self.prefix.pop_front() {
                Some(chunk) => chunk,
                None => self.rx.recv().await?,
            };
            if self.skip > 0 {
                if self.skip >= chunk.len() as u64 {
                    self.skip -= chunk.len() as u64;
                    continue;
                }
                chunk = chunk.slice(self.skip as usize..);
                self.skip = 0;
            }
            if chunk.len() as u64 > self.remaining {
                chunk = chunk.slice(..self.remaining as usize);
            }
            self.remaining -= chunk.len() as u64;
            return Some(chunk);
        }
        None
    }
}

#[cfg(test)]
mod remember_peers_tests {
    use super::*;

    #[test]
    fn empty_discovery_is_not_cached_but_a_nonempty_one_is() {
        let mut slot = None;
        remember_peers(&mut slot, &[]);
        assert_eq!(
            slot, None,
            "an empty result must leave the next read free to rediscover"
        );

        let peer = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 6881);
        remember_peers(&mut slot, &[peer]);
        assert_eq!(slot, Some(vec![peer]));
    }
}
