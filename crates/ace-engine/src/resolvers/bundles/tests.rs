//! Bundle sources and the imported store, against the specification's synthetic signed bundle
//! (`tests/vectors/open-resolver/signed.resolver-bundle`, §11.6).

use super::*;
use crate::resolvers::tests::PLACEHOLDER_ID;
use crate::resolvers::{Answer, ResolverSettings, BUNDLE_SOURCE};
use ace_resolve::Namespace;

const SIGNED: &[u8] =
    include_bytes!("../../../../../tests/vectors/open-resolver/signed.resolver-bundle");
const UNSIGNED: &[u8] =
    include_bytes!("../../../../../tests/vectors/open-resolver/unsigned.resolver-bundle");
/// The §11.1 bundle signer and resolver (attester) keys.
const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
const RESOLVER_KEY: &str = "8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394";
/// `now` for the vectors (§11).
const NOW: u64 = 1_796_083_200;

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "outpace-bundles-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn content_id() -> Name {
    Name::parse(&format!("acestream:{PLACEHOLDER_ID}")).unwrap()
}

fn signer() -> [u8; 32] {
    bundle::parse_key(SIGNER).unwrap()
}

/// The `file://` URL of the absolute `path`: `file:///C:/…` on Windows.
fn file_url(path: &Path) -> String {
    let text = path.to_str().unwrap().replace('\\', "/");
    match text.strip_prefix('/') {
        Some(rest) => format!("file:///{rest}"),
        None => format!("file:///{text}"),
    }
}

/// An absolute path for parse tests, valid on this platform.
fn absolute(name: &str) -> PathBuf {
    if cfg!(windows) {
        PathBuf::from(format!("C:/srv/{name}"))
    } else {
        PathBuf::from(format!("/srv/{name}"))
    }
}

/// Settings with one `file://` entry for `path` and `options`.
fn settings(path: &Path, options: &str, attesters: Option<&str>) -> ResolverSettings {
    ResolverSettings::parse(
        Some(&format!("{} {options}", file_url(path))),
        attesters,
        &|_| None,
        &|_| None,
    )
    .unwrap()
}

async fn resolve_at(resolvers: &Resolvers, name: &Name) -> Outcome<Answer, Miss> {
    resolvers
        .iter()
        .last()
        .unwrap()
        .resolve(resolvers, name)
        .await
}

fn found(outcome: Outcome<Answer, Miss>) -> Answer {
    match outcome {
        Outcome::Found(answer) => answer,
        Outcome::NotFound { reason, .. } => panic!("expected found, got not found: {reason}"),
        Outcome::Unavailable(miss) => panic!("expected found, got unavailable: {miss}"),
        Outcome::NotApplicable => panic!("expected found, got not applicable"),
    }
}

fn write(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap();
    path
}

#[tokio::test]
async fn a_signed_file_source_answers_with_bundle_provenance() {
    let dir = temp_dir();
    let path = write(&dir, "a.resolver-bundle", SIGNED);
    let resolvers =
        Resolvers::new(&settings(&path, &format!("signer={SIGNER}"), None)).with_clock(|| NOW);
    let source = resolvers.iter().next().unwrap();
    assert!(source.is_bundle());
    assert_eq!(source.source_id(), BUNDLE_SOURCE);
    assert!(source.serves(Namespace::AceStream) && source.serves(Namespace::Btih));
    assert_eq!(
        source.trust(Namespace::AceStream),
        ace_resolve::Trust::Trusted
    );
    let answer = found(resolve_at(&resolvers, &content_id()).await);
    assert_eq!(answer.vouch, Vouch::Source);
    assert_eq!(answer.claim.origin, ace_resolve::record::Origin::Catalog);
    // A name the bundle lacks is a definitive not-found from this source.
    let other = Name::parse("acestream:1111111111111111111111111111111111111111").unwrap();
    assert!(matches!(
        resolve_at(&resolvers, &other).await,
        Outcome::NotFound { .. }
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_expected_signer_refuses_unsigned_and_foreign_bundles() {
    let dir = temp_dir();
    let unsigned = write(&dir, "u.resolver-bundle", UNSIGNED);
    let resolvers =
        Resolvers::new(&settings(&unsigned, &format!("signer={SIGNER}"), None)).with_clock(|| NOW);
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(_)
    ));
    let signed = write(&dir, "s.resolver-bundle", SIGNED);
    let resolvers = Resolvers::new(&settings(&signed, &format!("signer={RESOLVER_KEY}"), None))
        .with_clock(|| NOW);
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(_)
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn trust_modes_apply_to_bundles_as_to_resolvers() {
    let dir = temp_dir();
    let path = write(&dir, "u.resolver-bundle", UNSIGNED);
    // Unsigned but trusted: the user's explicit choice.
    let trusted = Resolvers::new(&settings(&path, "trust=acestream", None)).with_clock(|| NOW);
    assert_eq!(
        found(resolve_at(&trusted, &content_id()).await).vouch,
        Vouch::Source
    );
    // Not trusted, no attester: no voucher.
    let untrusted = Resolvers::new(&settings(&path, "trust=none", None)).with_clock(|| NOW);
    assert!(matches!(
        resolve_at(&untrusted, &content_id()).await,
        Outcome::Unavailable(Miss("no trusted voucher"))
    ));
    // Not trusted, but the entry's attestation is by a trusted key.
    let attested =
        Resolvers::new(&settings(&path, "trust=none", Some(RESOLVER_KEY))).with_clock(|| NOW);
    assert_eq!(
        found(resolve_at(&attested, &content_id()).await).vouch,
        Vouch::Attester(bundle::parse_key(RESOLVER_KEY).unwrap())
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_changed_file_is_validated_again_and_a_broken_one_answers_nothing() {
    let dir = temp_dir();
    let path = write(&dir, "s.resolver-bundle", SIGNED);
    let resolvers =
        Resolvers::new(&settings(&path, &format!("signer={SIGNER}"), None)).with_clock(|| NOW);
    found(resolve_at(&resolvers, &content_id()).await);
    // A byte after the signature line rejects the whole file.
    let mut broken = SIGNED.to_vec();
    broken.extend_from_slice(b"{}\n");
    std::fs::write(&path, &broken).unwrap();
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(Miss("bundle unavailable"))
    ));
    // Repaired, it answers again; removed, it is unavailable.
    std::fs::write(&path, SIGNED).unwrap();
    found(resolve_at(&resolvers, &content_id()).await);
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(_)
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_expired_entry_does_not_answer_from_a_valid_file() {
    let dir = temp_dir();
    let path = write(&dir, "s.resolver-bundle", SIGNED);
    // 60 days on: the attestation expired, the file itself is still valid.
    let resolvers = Resolvers::new(&settings(&path, &format!("signer={SIGNER}"), None))
        .with_clock(|| NOW + 60 * 86_400);
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(Miss("entry failed its checks"))
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

/// The vector's content-id entry without its attestation, so only a bundle can vouch for it.
fn unattested_entry() -> RecordSet {
    let index = bundle::scan(SIGNED, &TransportRules, NOW, None).unwrap();
    let located = index.locate(&content_id()).unwrap();
    let line = &SIGNED[located.offset as usize..][..located.len as usize];
    RecordSet {
        chain: Vec::new(),
        ..RecordSet::decode(line).unwrap()
    }
}

#[tokio::test]
async fn a_bundle_stops_vouching_thirty_days_after_it_was_created() {
    let dir = temp_dir();
    let at = |created: Option<u64>, name: &str| {
        let mut writer = bundle::Writer::new(Vec::new(), created).unwrap();
        writer.push(&unattested_entry()).unwrap();
        write(&dir, name, &writer.finish(None).unwrap())
    };
    let lookup = |path: PathBuf| async move {
        let resolvers =
            Resolvers::new(&settings(&path, "trust=acestream", None)).with_clock(|| NOW);
        resolve_at(&resolvers, &content_id()).await
    };
    let fresh = at(
        Some(NOW - bundle::SOURCE_VOUCH_MAX_AGE),
        "fresh.resolver-bundle",
    );
    assert_eq!(found(lookup(fresh).await).vouch, Vouch::Source);
    for (created, name) in [
        (
            Some(NOW - bundle::SOURCE_VOUCH_MAX_AGE - 1),
            "old.resolver-bundle",
        ),
        (Some(NOW + 3600), "future.resolver-bundle"),
        (None, "undated.resolver-bundle"),
    ] {
        assert!(matches!(
            lookup(at(created, name)).await,
            Outcome::Unavailable(Miss("no trusted voucher"))
        ));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn pinned_attesters_still_vouch_after_the_bundle_window() {
    let dir = temp_dir();
    // The vector's attested entry, in a bundle made 31 days before `NOW`: the attestation is
    // valid, the bundle no longer vouches on its own.
    let index = bundle::scan(SIGNED, &TransportRules, NOW, None).unwrap();
    let located = index.locate(&content_id()).unwrap();
    let attested =
        RecordSet::decode(&SIGNED[located.offset as usize..][..located.len as usize]).unwrap();
    let mut writer = bundle::Writer::new(
        Vec::new(),
        Some(NOW - bundle::SOURCE_VOUCH_MAX_AGE - 86_400),
    )
    .unwrap();
    writer.push(&attested).unwrap();
    let path = write(&dir, "old.resolver-bundle", &writer.finish(None).unwrap());
    let pinned = Resolvers::new(&settings(
        &path,
        &format!("trust=acestream attesters={RESOLVER_KEY}"),
        None,
    ))
    .with_clock(|| NOW);
    assert_eq!(
        found(resolve_at(&pinned, &content_id()).await).vouch,
        Vouch::Attester(bundle::parse_key(RESOLVER_KEY).unwrap())
    );
    // Without a pinned or client-wide attester, nobody vouches for it any more.
    let plain = Resolvers::new(&settings(&path, "trust=acestream", None)).with_clock(|| NOW);
    assert!(matches!(
        resolve_at(&plain, &content_id()).await,
        Outcome::Unavailable(Miss("no trusted voucher"))
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn file_entries_parse_and_reject_bad_options() {
    let parse = |raw: &str| ResolverSettings::parse(Some(raw), None, &|_| None, &|_| None);
    let (a, b, c) = (
        absolute("a.resolver-bundle"),
        absolute("b.resolver-bundle"),
        absolute("c.resolver-bundle"),
    );
    let settings = parse(&format!(
        "{} signer={}, {} trust=none, {}",
        file_url(&a),
        SIGNER.to_uppercase(),
        file_url(&b),
        file_url(&c)
    ))
    .unwrap();
    assert_eq!(settings.resolvers.len(), 3);
    let first = &settings.resolvers[0].bundles[0];
    assert_eq!(first.path, a);
    assert_eq!(first.signer, Some(signer()));
    // With a signer and no trust=, trusted; without a signer, not trusted unless asked.
    assert!(first.trust.vouches);
    assert!(!settings.resolvers[1].bundles[0].trust.vouches);
    assert!(!settings.resolvers[2].bundles[0].trust.vouches);
    let explicit = parse(&format!("{} trust=acestream", file_url(&c))).unwrap();
    assert!(explicit.resolvers[0].bundles[0].trust.vouches);
    for (raw, reason) in [
        ("file://host/a", "no host"),
        ("file:///a?x=1", "no query"),
        ("file:///a token-env=T", "takes no token"),
        ("file:///a signer=00", "signer is a 64-hex"),
        ("file:///a bogus=1", "unknown bundle option"),
        ("file:///a trust=none attesters=8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394", "add signer= or trust=acestream"),
        ("file:///a attesters=8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394", "add signer= or trust=acestream"),
        ("file:///a, file:///a", "listed twice"),
        ("https://r.example.invalid signer=00", "signer is for file://"),
    ] {
        let error = parse(raw).unwrap_err();
        assert!(error.contains(reason), "{raw}: {error}");
    }
}

#[test]
fn a_windows_drive_path_parses_as_one_absolute_path() {
    let parsed = ResolverSettings::parse(
        Some("file:///C:/srv/a.resolver-bundle trust=none"),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    // On Windows the drive letter starts the path; elsewhere it is an ordinary directory name.
    let expected = if cfg!(windows) {
        "C:/srv/a.resolver-bundle"
    } else {
        "/C:/srv/a.resolver-bundle"
    };
    assert_eq!(parsed.resolvers[0].bundles[0].path, PathBuf::from(expected));
}

#[test]
fn imports_are_validated_named_by_signer_and_bounded() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let signed = write(&sources, "s", SIGNED);
    let unsigned = write(&sources, "u", UNSIGNED);
    // A signed import under its expected key.
    let first = import(&store, &signed, Some(signer()), true, false, NOW).unwrap();
    assert_eq!(
        (first.entries, first.replaced, first.signed_by),
        (2, 0, None)
    );
    assert_eq!(
        first.path.file_name().unwrap().to_str().unwrap(),
        format!("signed-{SIGNER}.resolver-bundle")
    );
    // The same signer again, now attested-only: it replaces the first.
    let second = import(&store, &signed, Some(signer()), false, false, NOW).unwrap();
    assert_eq!(second.replaced, 1);
    assert!(!first.path.exists());
    // Unsigned, and signed without an expected key: integrity only.
    let third = import(&store, &unsigned, None, true, false, NOW).unwrap();
    assert!(third
        .path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("unsigned-"));
    // The same bytes without an expected key: integrity only, and it replaces the earlier
    // import of the same file whatever its trust mode.
    let fourth = import(&store, &signed, None, true, false, NOW).unwrap();
    assert_eq!((fourth.signed_by, fourth.replaced), (Some(signer()), 1));
    assert!(!second.path.exists());
    let listed = list_imported(&store).unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed
        .iter()
        .all(|config| config.signer.is_none() && config.trust.vouches));
    // Files with other names are ignored.
    write(&store, "notes.txt", b"x");
    assert_eq!(list_imported(&store).unwrap().len(), 2);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&store), 0o700);
        assert_eq!(mode(&fourth.path), 0o600);
    }
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[test]
fn the_same_file_replaces_its_earlier_import_in_either_trust_mode() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let unsigned = write(&sources, "u", UNSIGNED);
    let trusted = import(&store, &unsigned, None, true, false, NOW).unwrap();
    let untrusted = import(&store, &unsigned, None, false, false, NOW).unwrap();
    assert_eq!(untrusted.replaced, 1);
    assert!(!trusted.path.exists());
    let listed = list_imported(&store).unwrap();
    assert_eq!(listed.len(), 1);
    assert!(!listed[0].trust.vouches);
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[test]
fn an_older_bundle_from_the_same_signer_needs_force() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let seed = [9; 32];
    let key = bundle::public_key(&seed);
    let at = |created: u64| {
        let writer = bundle::Writer::new(Vec::new(), Some(created)).unwrap();
        write(
            &sources,
            &format!("b{created}"),
            &writer.finish(Some(&seed)).unwrap(),
        )
    };
    import(&store, &at(NOW), Some(key), true, false, NOW).unwrap();
    let error = import(&store, &at(NOW - 60), Some(key), true, false, NOW).unwrap_err();
    assert!(
        matches!(
            error,
            ImportError::Older {
                stored: Some(stored),
                imported: Some(imported),
                ..
            } if stored == NOW && imported == NOW - 60
        ),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("--force"), "{message}");
    assert!(message.contains("(made 60 s ago)"), "{message}");
    // The same age or newer replaces it; so does an older one with force.
    assert_eq!(
        import(&store, &at(NOW + 60), Some(key), true, false, NOW)
            .unwrap()
            .replaced,
        0,
        "same signer and trust: the same file name, overwritten"
    );
    import(&store, &at(NOW - 60), Some(key), false, true, NOW).unwrap();
    let listed = list_imported(&store).unwrap();
    assert_eq!(listed.len(), 1);
    assert!(!listed[0].trust.vouches);
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[test]
fn a_stale_temporary_file_never_blocks_a_write() {
    let dir = temp_dir();
    let stale = dir.join(format!(".outpace-write-{}-0.tmp", std::process::id()));
    std::fs::write(&stale, b"left by a crash").unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
    std::fs::File::options()
        .write(true)
        .open(&stale)
        .unwrap()
        .set_modified(old)
        .unwrap();
    let target = dir.join("out.resolver-bundle");
    write_private_file(&target, b"new").unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"new");
    assert!(!stale.exists(), "a stale temporary is cleaned up");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_rejected_import_stores_nothing_and_a_full_store_refuses_more() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let unsigned = write(&sources, "u", UNSIGNED);
    // Expecting a signer, an unsigned bundle is rejected as a whole.
    let error = import(&store, &unsigned, Some(signer()), true, false, NOW).unwrap_err();
    assert!(
        matches!(error, ImportError::Bundle(BundleError::Unsigned)),
        "{error}"
    );
    let mut broken = SIGNED.to_vec();
    broken.push(b'x');
    let broken = write(&sources, "b", &broken);
    assert!(import(&store, &broken, None, true, false, NOW).is_err());
    assert!(list_imported(&store).unwrap().is_empty());
    // Fill the store with distinct unsigned bundles: each differs in its header's `created`.
    let body = &UNSIGNED[UNSIGNED.iter().position(|b| *b == b'\n').unwrap() + 1..];
    for index in 0..=MAX_IMPORTED {
        let mut bytes =
            format!("{{\"format\":\"open-resolver-bundle\",\"version\":1,\"created\":{index}}}\n")
                .into_bytes();
        bytes.extend_from_slice(body);
        let path = write(&sources, &format!("n{index}"), &bytes);
        let result = import(&store, &path, None, true, false, NOW);
        if index < MAX_IMPORTED {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(ImportError::Full)));
        }
    }
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[tokio::test]
async fn imported_bundles_answer_as_one_more_source_after_the_listed_ones() {
    let data = temp_dir();
    let sources = temp_dir();
    let signed = write(&sources, "s", SIGNED);
    import(
        &imported_dir(&data),
        &signed,
        Some(signer()),
        true,
        false,
        NOW,
    )
    .unwrap();
    let settings = ResolverSettings::parse(
        Some("https://resolver.example.invalid"),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap()
    .with_imported(&data)
    .unwrap();
    assert_eq!(settings.imported.len(), 1);
    assert!(settings.has_sources() && !settings.is_empty());
    let resolvers = Resolvers::new(&settings).with_clock(|| NOW);
    let sources_list: Vec<_> = resolvers.iter().map(Resolver::source_id).collect();
    assert_eq!(
        sources_list,
        [ace_resolve::SourceId::RESOLVER, BUNDLE_SOURCE]
    );
    let answer = found(resolve_at(&resolvers, &content_id()).await);
    assert_eq!(answer.vouch, Vouch::Source);
    // Attesters with only imported bundles are allowed; with nothing at all they are not.
    let attesters_only =
        ResolverSettings::parse(None, Some(RESOLVER_KEY), &|_| None, &|_| None).unwrap();
    assert!(attesters_only.clone().with_imported(&data).is_ok());
    assert!(attesters_only.with_imported(&sources).is_err());
    std::fs::remove_dir_all(data).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[tokio::test]
async fn a_descriptor_without_a_usable_source_key_rejects_the_whole_bundle() {
    use ace_resolve::record::{Claim, ContentRecord, VerifyError, ACESTREAM_TRANSPORT};
    // A well-formed entry with a correct hash, whose live descriptor has no usable RSA key.
    let entry = RecordSet {
        name: content_id(),
        chain: Vec::new(),
        content: ContentRecord::new(
            ACESTREAM_TRANSPORT,
            crate::resolvers::tests::junk_key_transport(),
        ),
        claim: Claim::default(),
    };
    let mut writer = bundle::Writer::new(Vec::new(), Some(NOW)).unwrap();
    writer.push(&entry).unwrap();
    let bytes = writer.finish(None).unwrap();
    let dir = temp_dir();
    let path = write(&dir, "junk.resolver-bundle", &bytes);
    let store = dir.join("bundles");
    let error = import(&store, &path, None, true, false, NOW).unwrap_err();
    assert!(
        matches!(
            error,
            ImportError::Bundle(BundleError::Check {
                line: 2,
                error: VerifyError::Unacceptable
            })
        ),
        "{error}"
    );
    assert!(list_imported(&store).unwrap().is_empty());
    let resolvers = Resolvers::new(&settings(&path, "", None)).with_clock(|| NOW);
    assert!(matches!(
        resolve_at(&resolvers, &content_id()).await,
        Outcome::Unavailable(Miss("bundle unavailable"))
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

/// How long the first lookup's validating pass takes, per entry, for a bundle of `n` entries
/// of the vector's live descriptor under distinct content ids. Bounded, local, release mode:
/// `cargo test --release -p ace-engine --lib bundle_scan_measurement -- --ignored --nocapture`
#[test]
#[ignore]
fn bundle_scan_measurement() {
    let vector = bundle::scan(SIGNED, &TransportRules, NOW, None).unwrap();
    let name = content_id();
    let located = vector.locate(&name).unwrap();
    let line = &SIGNED[located.offset as usize..][..located.len as usize];
    let template = RecordSet::decode(line).unwrap();
    for entries in [64usize, 1024, bundle::MAX_ENTRIES] {
        let mut writer = bundle::Writer::new(Vec::new(), Some(NOW)).unwrap();
        for index in 0..entries {
            let mut id = [0u8; 20];
            id[..8].copy_from_slice(&(index as u64).to_be_bytes());
            writer
                .push(&RecordSet {
                    name: Name::AceStream(id),
                    chain: Vec::new(),
                    ..template.clone()
                })
                .unwrap();
        }
        let bytes = writer.finish(Some(&[3; 32])).unwrap();
        let began = std::time::Instant::now();
        let index = bundle::scan(bytes.as_slice(), &TransportRules, NOW, None).unwrap();
        let elapsed = began.elapsed();
        assert_eq!(index.len(), entries);
        eprintln!(
            "scan: {entries} entries, {} B: {elapsed:?} ({:?} per entry)",
            bytes.len(),
            elapsed / entries as u32
        );
    }
}

#[test]
fn concurrent_imports_neither_collide_nor_overfill_the_store() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let body = &UNSIGNED[UNSIGNED.iter().position(|b| *b == b'\n').unwrap() + 1..];
    // Twice as many distinct bundles as the store holds, imported at once.
    let paths: Vec<_> = (0..2 * MAX_IMPORTED)
        .map(|index| {
            let mut bytes = format!(
                "{{\"format\":\"open-resolver-bundle\",\"version\":1,\"created\":{index}}}\n"
            )
            .into_bytes();
            bytes.extend_from_slice(body);
            write(&sources, &format!("n{index}"), &bytes)
        })
        .collect();
    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = paths
            .iter()
            .map(|path| scope.spawn(|| import(&store, path, None, true, false, NOW)))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let stored = results.iter().filter(|result| result.is_ok()).count();
    assert_eq!(stored, MAX_IMPORTED);
    assert!(results
        .iter()
        .filter_map(|result| result.as_ref().err())
        .all(|error| matches!(error, ImportError::Full)));
    assert_eq!(list_imported_all(&store).unwrap().len(), MAX_IMPORTED);
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}

#[test]
fn importing_a_trusted_bundle_past_its_window_says_what_will_not_answer() {
    let store = temp_dir().join("bundles");
    let sources = temp_dir();
    let at = |created: Option<u64>, name: &str| {
        let mut writer = bundle::Writer::new(Vec::new(), created).unwrap();
        writer.push(&unattested_entry()).unwrap();
        write(&sources, name, &writer.finish(None).unwrap())
    };
    let fresh = import(&store, &at(Some(NOW), "fresh"), None, true, false, NOW).unwrap();
    assert_eq!(fresh.content_ids, 1);
    assert_eq!(fresh.stale_vouch(true, NOW), None);
    for (created, name, said) in [
        (Some(NOW - 31 * 86_400), "old", "made 31 days ago"),
        (None, "undated", "made at no stated time"),
        (Some(NOW + 3600), "future", "made 60 min in the future"),
    ] {
        let imported = import(&store, &at(created, name), None, true, false, NOW).unwrap();
        let warning = imported.stale_vouch(true, NOW).unwrap();
        assert!(warning.contains(said), "{warning}");
        assert!(
            warning.contains("its 1 content-id entry answer"),
            "{warning}"
        );
        // Not trusted for content ids: nothing changes, nothing to say.
        assert_eq!(imported.stale_vouch(false, NOW), None);
    }
    std::fs::remove_dir_all(store.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(sources).unwrap();
}
