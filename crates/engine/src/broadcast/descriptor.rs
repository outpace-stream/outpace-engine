//! Validate saved identities and store geometry before constructing a broadcast.
use super::*;

/// Geometry frozen from a validated transport, including consumer-valid legacy sizes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BroadcastGeometry {
    pub piece_length: u64,
    pub chunk_length: u64,
}
impl BroadcastGeometry {
    pub fn from_transport(
        descriptor: &TransportDescriptor,
        signature_len: usize,
    ) -> Result<Self, BroadcastError> {
        let piece = descriptor.piece_length;
        let chunk = descriptor.chunk_length;
        let signature = u64::try_from(signature_len).map_err(|_| BroadcastError::StateInvalid)?;
        if chunk != CHUNK_LENGTH
            || piece == 0
            || piece > acestream_swarm::resolve::MAX_PIECE_LENGTH
            || !piece.is_multiple_of(chunk)
            || u16::try_from(piece / chunk).is_err()
            || signature == 0
            || signature >= piece
            || i64::try_from(piece).is_err()
            || i64::try_from(chunk).is_err()
        {
            return Err(BroadcastError::StateInvalid);
        }
        for length in [piece, chunk, piece - signature] {
            let length = usize::try_from(length).map_err(|_| BroadcastError::StateInvalid)?;
            if length > isize::MAX as usize {
                return Err(BroadcastError::StateInvalid);
            }
        }
        Ok(Self {
            piece_length: piece,
            chunk_length: chunk,
        })
    }
}

pub(super) fn check_store_capacity(
    geometry: BroadcastGeometry,
    store_bytes: u64,
    cache_type: CacheType,
) -> Result<(), BroadcastError> {
    if store_bytes < geometry.piece_length
        || (cache_type == CacheType::Memory
            && store_bytes > crate::config::safe_in_memory_pool_limit(isize::MAX as u64))
    {
        return Err(BroadcastError::StateInvalid);
    }
    Ok(())
}

struct ValidatedPersistedBroadcast {
    auth: LiveSourceAuth,
    geometry: BroadcastGeometry,
    trackers: Vec<String>,
    start: u64,
}
fn validate_persisted(
    name: &str,
    record: &PersistedBroadcast,
    options: &BroadcastOptions,
) -> Result<ValidatedPersistedBroadcast, BroadcastError> {
    let auth = LiveSourceAuth::from_pkcs1_pem(&record.key_pkcs1_pem)
        .map_err(|_| BroadcastError::StateInvalid)?;
    let decoded = decode_transport(&record.transport).map_err(|_| BroadcastError::StateInvalid)?;
    let geometry = BroadcastGeometry::from_transport(&decoded, auth.signature_len())?;
    if !valid_broadcast_name(name)
        || decoded.pubkey != auth.pubkey_der()
        || !decoded.is_live
        || decoded.raw.get(b"pieces").is_some()
        || decoded
            .raw
            .get(b"name")
            .and_then(Bencode::as_bytes)
            .is_none()
        || decoded.bitrate.is_none_or(|bitrate| bitrate <= 0)
        || decoded.raw.get(b"authmethod").and_then(Bencode::as_bytes) != Some(b"RSA".as_slice())
        || decoded
            .raw
            .get(b"outpace_name")
            .is_some_and(|value| value.as_bytes() != Some(name.as_bytes()))
    {
        return Err(BroadcastError::StateInvalid);
    }
    infohash_of_descriptor(&decoded.raw).map_err(|_| BroadcastError::StateInvalid)?;
    let start = match record.reserved_until {
        Some(reserved) if record.next_piece <= reserved => reserved,
        Some(_) => return Err(BroadcastError::StateInvalid),
        None => record
            .next_piece
            .checked_add(CURSOR_PERSIST_INTERVAL)
            .ok_or(BroadcastError::PieceIndexExhausted)?,
    };
    start
        .checked_add(CURSOR_PERSIST_INTERVAL)
        .ok_or(BroadcastError::PieceIndexExhausted)?;
    if !options.matches_descriptor(&decoded.raw) {
        return Err(BroadcastError::OptionsConflict);
    }
    Ok(ValidatedPersistedBroadcast {
        auth,
        geometry,
        trackers: decoded.trackers,
        start,
    })
}

pub(crate) enum BroadcastStartupError {
    StoreTooSmall,
    Broadcast(BroadcastError),
}
// Boxed startup errors reach Result's Termination through Debug, including
// profile conflicts and capacity failures. Keep that presentation sanitized too.
impl std::fmt::Debug for BroadcastStartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for BroadcastStartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StoreTooSmall => f.write_str("broadcast_store_too_small"),
            Self::Broadcast(error) => f.write_str(error.code()),
        }
    }
}
impl std::error::Error for BroadcastStartupError {}

/// Whether the seed store bound holds one piece of every profile of `config`. A profile that
/// does not resolve is left to its own validation.
pub(crate) fn validate_store_fits_profiles(config: &Config) -> Result<(), BroadcastStartupError> {
    let largest = config
        .broadcast_options
        .iter()
        .filter_map(|(name, options)| options.resolve_fresh(name).ok())
        .map(|options| options.piece_length)
        .fold(PIECE_LENGTH, Ord::max);
    if config.seed_store_bytes < largest {
        return Err(BroadcastStartupError::StoreTooSmall);
    }
    Ok(())
}

/// Read-only startup policy: never generates keys, creates stores or advances reservations.
pub(crate) fn preflight_broadcasts(config: &Config) -> Result<(), BroadcastStartupError> {
    let enough = |piece_length| {
        if config.seed_store_bytes < piece_length {
            Err(BroadcastStartupError::StoreTooSmall)
        } else {
            Ok(())
        }
    };
    enough(PIECE_LENGTH)?;
    for (name, options) in &config.broadcast_options {
        let options = options
            .resolve_fresh(name)
            .map_err(|_| BroadcastStartupError::Broadcast(BroadcastError::StateInvalid))?;
        enough(options.piece_length)?;
    }
    let records = BroadcastPersist::new(&config.data_dir)
        .load_all()
        .map_err(|_| BroadcastStartupError::Broadcast(BroadcastError::PersistenceFailed))?;
    for (name, record) in records {
        let options = config
            .broadcast_options
            .get(&name)
            .cloned()
            .unwrap_or_default();
        let validated = record
            .map_err(|_| BroadcastError::StateInvalid)
            .and_then(|record| validate_persisted(&name, &record, &options));
        match validated {
            Ok(validated) => enough(validated.geometry.piece_length)?,
            Err(error)
                if error == BroadcastError::OptionsConflict
                    || config.broadcast_options.contains_key(&name)
                    || config.broadcast_sources.contains_key(&name) =>
            {
                return Err(BroadcastStartupError::Broadcast(error));
            }
            Err(_) => {} // Unrelated malformed records retain their tombstones on actual reload.
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn initialize(
    name: &str,
    options: &BroadcastOptions,
    trackers: &[String],
    seeds: &SeedRegistry,
    store_bytes: u64,
    persist: Option<BroadcastPersist>,
    cache_type: CacheType,
    cache_dir: PathBuf,
    state: &EntryState,
    require_persisted: bool,
) -> Result<(Broadcast, SeedLease), BroadcastError> {
    let loaded = match &persist {
        Some(persist) => persist
            .load(name)
            .map_err(|_| BroadcastError::StateInvalid)?,
        None => None,
    };
    let capacity = |geometry| {
        check_store_capacity(geometry, store_bytes, cache_type).inspect_err(|_| {
            state.capacity_invalid.store(true, Ordering::SeqCst);
        })
    };
    let (auth, transport, key_pkcs1_pem, geometry, trackers, start, mut catalog) = match loaded {
        Some(rec) => {
            let validated = validate_persisted(name, &rec, options)?;
            capacity(validated.geometry)?;
            (
                validated.auth,
                rec.transport,
                rec.key_pkcs1_pem,
                validated.geometry,
                validated.trackers,
                validated.start,
                CatalogRecord {
                    register: rec.register,
                    id: rec.catalog_content_id,
                },
            )
        }
        None => {
            if require_persisted {
                return Err(BroadcastError::StateInvalid);
            }
            let resolved = options
                .resolve_fresh(name)
                .map_err(|_| BroadcastError::StateInvalid)?;
            // Reject a bad direct-call budget before generating an identity or saving anything.
            capacity(BroadcastGeometry {
                piece_length: resolved.piece_length,
                chunk_length: CHUNK_LENGTH,
            })?;
            let auth = LiveSourceAuth::generate();
            let descriptor = build_descriptor(name, &resolved, trackers, &auth.pubkey_der());
            infohash_of_descriptor(&descriptor).map_err(|_| BroadcastError::StateInvalid)?;
            let transport = encode_transport(&descriptor);
            let decoded = decode_transport(&transport).map_err(|_| BroadcastError::StateInvalid)?;
            let geometry = BroadcastGeometry::from_transport(&decoded, auth.signature_len())?;
            let key = auth.to_pkcs1_pem();
            let catalog = CatalogRecord::default();
            (auth, transport, key, geometry, decoded.trackers, 0, catalog)
        }
    };
    // A profile can opt in; like any saved intent it is sticky once written.
    catalog.register |= options.register;
    let reserved = start
        .checked_add(CURSOR_PERSIST_INTERVAL)
        .ok_or(BroadcastError::PieceIndexExhausted)?;
    if let Some(persist) = &persist {
        persist
            .save(
                name,
                &PersistedBroadcast {
                    transport: transport.clone(),
                    key_pkcs1_pem: key_pkcs1_pem.clone(),
                    next_piece: start,
                    reserved_until: Some(reserved),
                    register: catalog.register,
                    catalog_content_id: catalog.id,
                },
            )
            .map_err(|_| BroadcastError::PersistenceFailed)?;
    }
    if state.service_closed.load(Ordering::SeqCst) || *state.cancel.borrow() {
        return Err(BroadcastError::Stopping);
    }
    let infohash = infohash_of_transport(&transport);
    let content_id = transport_file_hash(&transport);
    let (store, lease) =
        seeds.lease_broadcast_at(infohash, content_id, transport.clone(), start, || {
            build_piece_store(
                geometry.piece_length,
                geometry.chunk_length,
                store_bytes,
                None,
                cache_type,
                &cache_dir,
                &infohash,
            )
        });
    let cursor = Arc::new(BroadcastCursor {
        next: AtomicU64::new(start),
        reserved: AtomicU64::new(reserved),
        poisoned: Arc::new(AtomicBool::new(false)),
        closed: AtomicBool::new(false),
        service_closed: state.service_closed.clone(),
        cancel: state.cancel.subscribe(),
        published: watch::channel(BroadcastPublication::default()).0,
        sink: persist.map(|persist| CursorSink {
            persist,
            name: name.to_owned(),
            transport: transport.clone(),
            key_pkcs1_pem,
        }),
        io: state.io.clone(),
        publication: state.publication.clone(),
        io_jobs: StdMutex::new(Vec::new()),
        catalog: StdMutex::new(catalog),
        registering: AtomicBool::new(false),
    });
    Ok((
        Broadcast {
            infohash,
            content_id,
            transport_bytes: Arc::new(transport),
            geometry,
            trackers: Arc::new(trackers),
            store,
            auth: Arc::new(auth),
            cursor,
            traffic: Arc::new(BroadcastTraffic::serving(lease.slots().to_vec())),
        },
        lease,
    ))
}

/// Build the bencode descriptor dict for a fresh MPEG-TS live broadcast. Field set matches a
/// real engine-produced source-node transport (note 25): `name`, `piece_length`,
/// `chunk_length`, `bitrate`, `quality`, `categories`, `authmethod`, `pubkey`, `trackers`,
/// `allow_public_trackers`. No `pieces` key — live, matching `TransportDescriptor::is_live`.
fn build_descriptor(
    name: &str,
    options: &ResolvedBroadcastOptions,
    trackers: &[String],
    pubkey_der: &[u8],
) -> Bencode {
    let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    d.insert(
        b"name".to_vec(),
        Bencode::Bytes(options.title.as_bytes().to_vec()),
    );
    d.insert(
        b"piece_length".to_vec(),
        Bencode::Int(options.piece_length as i64),
    );
    d.insert(b"chunk_length".to_vec(), Bencode::Int(CHUNK_LENGTH as i64));
    d.insert(
        b"bitrate".to_vec(),
        Bencode::Int(options.bitrate_bytes_per_sec as i64),
    );
    d.insert(
        b"quality".to_vec(),
        Bencode::Bytes(options.quality.as_bytes().to_vec()),
    );
    d.insert(
        b"categories".to_vec(),
        Bencode::List(
            options
                .categories
                .iter()
                .map(|s| Bencode::Bytes(s.as_bytes().to_vec()))
                .collect(),
        ),
    );
    d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"RSA".to_vec()));
    d.insert(b"pubkey".to_vec(), Bencode::Bytes(pubkey_der.to_vec()));
    d.insert(
        b"trackers".to_vec(),
        Bencode::List(
            trackers
                .iter()
                .map(|t| Bencode::Bytes(t.as_bytes().to_vec()))
                .collect(),
        ),
    );
    d.insert(b"allow_public_trackers".to_vec(), Bencode::Int(1));
    // `name` above is actually reused for outpace's internal identifier too; keep the
    // ingest path segment discoverable via a dedicated key for operator tooling. The
    // official engine never writes this key, so the AceStream identity leaves it out.
    if acestream_swarm::engine_profile::identity().is_none() {
        d.insert(
            b"outpace_name".to_vec(),
            Bencode::Bytes(name.as_bytes().to_vec()),
        );
    }
    Bencode::Dict(d)
}
