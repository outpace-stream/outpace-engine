//! Which kept answers the relay may serve, and for how long: freshness, supersession, stale
//! fallback and what a restart restores. Pure decisions over cache entries, with no HTTP types.
use super::*;

/// What the cache file says about an entry besides its record set.
pub(super) struct Kept {
    pub(super) fetched: u64,
    pub(super) ttl: u64,
    pub(super) source: u64,
    pub(super) stale_limit: u64,
}

/// [`restorable`], under the relay's own attestation `key`: with one, a content-id answer is
/// served only as this relay attests it now, so an entry kept without it (or under a rotated
/// key) is dropped and fetched again.
pub(super) fn keeps(
    key: Option<&AttestationKey>,
    resolvers: &Resolvers,
    has_catalog: bool,
    has_dht: bool,
    set: &RecordSet,
    kept: Kept,
    now: u64,
) -> Option<Option<u64>> {
    if let (Some(key), Name::AceStream(_)) = (key, &set.name) {
        let public = key.public();
        let attested = set.chain.iter().any(|record| {
            matches!(record, ChainRecord::Attestation(attestation) if attestation.key == public)
        });
        if !attested && set.chain.len() < MAX_ATTESTATIONS {
            return None;
        }
    }
    restorable(resolvers, has_catalog, has_dht, set, kept, now)
}

/// Whether a restored cache entry is kept, and its expiry: its source is still configured and
/// still accepts it, and it may still be served at least stale.
pub(super) fn restorable(
    resolvers: &Resolvers,
    has_catalog: bool,
    has_dht: bool,
    set: &RecordSet,
    kept: Kept,
    now: u64,
) -> Option<Option<u64>> {
    let Kept {
        fetched,
        ttl,
        source,
        stale_limit,
    } = kept;
    if ttl == 0 || fetched > now + CLOCK_SKEW {
        return None;
    }
    // The relay's own DHT answers only while it still looks names up in the DHT.
    if source == DHT_SOURCE && !has_dht {
        return None;
    }
    let own_key_record =
        set.name.namespace() == Namespace::Key && matches!(source, DHT_SOURCE | PUT_SOURCE);
    let trust = if own_key_record {
        // Self-certifying: the relay's own DHT lookups and published records need no source.
        SourceTrust::default()
    } else if source == CATALOG_SOURCE {
        has_catalog.then_some(resolve::SourceTrust {
            vouches: true,
            pinned: None,
        })?
    } else {
        // Bundle answers are never kept; an entry claiming one is not restored either.
        let resolver = resolvers
            .iter()
            .find(|resolver| resolver.fingerprint() == source)
            .filter(|resolver| !resolver.is_bundle())?;
        resolver.source_trust().clone()
    };
    let checked = verify_set(&set.name, set, &TransportRules, now).ok()?;
    let timing = cache::Entry::timing(fetched, ttl, checked.expires_at, stale_limit);
    // A published record is kept until its pointer expires, which `verify_set` checked.
    let published = own_key_record && source == PUT_SOURCE;
    if !published && fresh_ttl(&timing, now).is_none() && !stale_allowed(&timing, now) {
        return None;
    }
    // A content id stays vouched for only by what vouched for it when it was fetched: a source
    // still trusted for content ids, or an attestation by a key still trusted.
    // A source that pins attesters vouches only through them, as on a live answer.
    if set.name.namespace() == Namespace::AceStream && (!trust.vouches || trust.pinned.is_some()) {
        let attested = checked.attested.iter().any(|attested| {
            resolvers.attesters().contains(&attested.key)
                || trust
                    .pinned
                    .as_deref()
                    .is_some_and(|pinned| pinned.contains(&attested.key))
        });
        if !attested {
            return None;
        }
    }
    // A kept pointer raises the sequence memory again, so no source can bring an older one
    // back after a restart; one older than the memory already holds is dropped.
    if set.name.namespace() == Namespace::Key {
        resolvers
            .checker()
            .accept(
                &set.name,
                set,
                &TransportRules,
                now,
                &SourceTrust::default(),
            )
            .ok()?;
    }
    Some(checked.expires_at)
}

/// The remaining reuse time of a cached answer still fresh at `now`.
pub(super) fn fresh_ttl(entry: &cache::Entry, now: u64) -> Option<u64> {
    let until = entry.fetched.saturating_add(entry.ttl);
    if now >= until || entry.expires_at.is_some_and(|x| now >= x) {
        return None;
    }
    let ttl = until - now;
    Some(entry.expires_at.map_or(ttl, |x| ttl.min(x - now)))
}

/// Whether `new` may replace `held` for one `key:` name: never with a lower `seq` than an
/// unexpired held pointer, and a published record is not replaced by the same pointer from a
/// source, so it keeps answering until it expires.
pub(super) fn supersedes(new: &cache::Entry, held: &cache::Entry, now: u64) -> bool {
    let (Some(new_seq), Some(held_seq)) = (new.seq, held.seq) else {
        return true;
    };
    if held.expires_at.is_some_and(|x| now >= x) {
        return true;
    }
    new_seq > held_seq
        || (new_seq == held_seq && (held.source != PUT_SOURCE || new.source == PUT_SOURCE))
}

/// The fresh time a published record gets when it answers: [`PUT_FRESH`], never past its
/// pointer's expiry.
pub(super) fn published_ttl(entry: &cache::Entry, now: u64) -> u64 {
    entry
        .expires_at
        .map_or(0, |x| x.saturating_sub(now).min(PUT_FRESH))
}

/// Whether a cached answer may still be served after errors: never once its pointer or
/// attestation has expired (the same boundary as fresh reuse; the clock-skew window is for a
/// fresh answer only), and at most its stale limit after its ttl ran out: the source's
/// `stale-if-error`, at most [`STALE_LIMIT`].
pub(super) fn stale_allowed(entry: &cache::Entry, now: u64) -> bool {
    entry.expires_at.is_none_or(|x| now < x)
        && now
            <= entry
                .fetched
                .saturating_add(entry.ttl)
                .saturating_add(entry.stale_limit.min(STALE_LIMIT))
}

/// How long after `ttl` (from `now`) a client may use `entry` once this relay fails: its
/// stale limit, never past its signed expiry.
pub(super) fn stale_if_error(entry: &cache::Entry, ttl: u64, now: u64) -> u64 {
    let limit = entry.stale_limit.min(STALE_LIMIT);
    match entry.expires_at {
        Some(x) => limit.min(x.saturating_sub(now.saturating_add(ttl))),
        None => limit,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(ttl: u64, expires_at: Option<u64>, stale_limit: u64) -> cache::Entry {
        cache::Entry::timing(1_000, ttl, expires_at, stale_limit)
    }

    #[test]
    fn fresh_ttl_ends_at_the_ttl_or_the_signed_expiry() {
        // (ttl, expires_at, now, remaining)
        for (ttl, expires_at, now, expected) in [
            (60, None, 1_000, Some(60)),
            (60, None, 1_059, Some(1)),
            (60, None, 1_060, None),
            (60, Some(1_030), 1_000, Some(30)),
            (60, Some(1_030), 1_029, Some(1)),
            (60, Some(1_030), 1_030, None),
            (60, Some(2_000), 1_010, Some(50)),
            (0, None, 1_000, None),
        ] {
            assert_eq!(
                fresh_ttl(&entry(ttl, expires_at, 0), now),
                expected,
                "ttl={ttl} expires_at={expires_at:?} now={now}"
            );
        }
    }

    #[test]
    fn stale_use_is_bounded_by_the_limit_and_the_signed_expiry() {
        // (expires_at, stale_limit, now, allowed); the ttl runs out at 1_060.
        for (expires_at, stale_limit, now, expected) in [
            (None, 0, 1_060, true),
            (None, 0, 1_061, false),
            (None, 100, 1_160, true),
            (None, 100, 1_161, false),
            (None, u64::MAX, 1_060 + STALE_LIMIT, true),
            (None, u64::MAX, 1_061 + STALE_LIMIT, false),
            (Some(1_100), 100, 1_099, true),
            (Some(1_100), 100, 1_100, false),
        ] {
            assert_eq!(
                stale_allowed(&entry(60, expires_at, stale_limit), now),
                expected,
                "expires_at={expires_at:?} stale_limit={stale_limit} now={now}"
            );
        }
    }

    #[test]
    fn stale_if_error_never_passes_the_signed_expiry() {
        for (expires_at, stale_limit, expected) in [
            (None, 100, 100),
            (None, u64::MAX, STALE_LIMIT),
            (Some(1_100), 100, 40),
            (Some(1_030), 100, 0),
        ] {
            assert_eq!(
                stale_if_error(&entry(60, expires_at, stale_limit), 60, 1_000),
                expected,
                "expires_at={expires_at:?} stale_limit={stale_limit}"
            );
        }
    }

    #[test]
    fn an_older_pointer_never_supersedes_an_unexpired_one() {
        let pointer = |seq, source, expires_at| {
            let mut entry = entry(60, Some(expires_at), 0);
            entry.seq = Some(seq);
            entry.source = source;
            entry
        };
        // (new seq, new source, held seq, held source, held expiry, replaces) at 1_000.
        for (new, by, held, from, expires_at, expected) in [
            (2, DHT_SOURCE, 1, DHT_SOURCE, 2_000, true),
            (1, DHT_SOURCE, 2, DHT_SOURCE, 2_000, false),
            (1, DHT_SOURCE, 2, DHT_SOURCE, 1_000, true),
            (1, DHT_SOURCE, 1, DHT_SOURCE, 2_000, true),
            (1, DHT_SOURCE, 1, PUT_SOURCE, 2_000, false),
            (1, PUT_SOURCE, 1, PUT_SOURCE, 2_000, true),
        ] {
            assert_eq!(
                supersedes(
                    &pointer(new, by, 2_000),
                    &pointer(held, from, expires_at),
                    1_000
                ),
                expected,
                "new={new}/{by} held={held}/{from} expires_at={expires_at}"
            );
        }
    }
}
