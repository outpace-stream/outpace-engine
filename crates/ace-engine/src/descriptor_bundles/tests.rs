//! Export from the local stores and import of the result, round trip. The saved-descriptor
//! store is Unix-only, so these are too.
#![cfg(unix)]

use super::*;
use crate::ace_provider::descriptor_fallback::{tests::temp_dir, DescriptorFallback};
use crate::resolvers::bundles::import;

const SIGNED: &[u8] =
    include_bytes!("../../../../tests/vectors/open-resolver/signed.resolver-bundle");
const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
/// `now` for the vectors (§11).
const NOW: u64 = 1_796_083_200;

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A saved catalog descriptor under a fresh store in `dir`, with its raw transport, for the
/// synthetic content id `key`.
async fn saved_catalog_descriptor(dir: &Path, key: [u8; 20]) -> Vec<u8> {
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(524_288);
    let info = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    let store = DescriptorFallback::new(dir, 8);
    descriptor_fallback::note_catalog_transport(key, &transport);
    store.record(key, &info);
    store.settled().await;
    transport
}

fn entries(bytes: &[u8], now: u64, expected: Option<&[u8; 32]>) -> Vec<RecordSet> {
    let index = format::scan(bytes, &TransportRules, now, expected).unwrap();
    let mut located: Vec<_> = index.iter().collect();
    located.sort_by_key(|entry| entry.offset);
    located
        .into_iter()
        .map(|entry| {
            let start = entry.offset as usize;
            RecordSet::decode(&bytes[start..start + entry.len as usize]).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn saved_catalog_descriptors_export_with_catalog_provenance_and_import_back() {
    let descriptors = temp_dir();
    let imported = temp_dir();
    let key = [0x61; 20];
    let transport = saved_catalog_descriptor(&descriptors, key).await;
    let seed = [9; 32];
    let now = unix_now();
    let (bytes, summary) = export(&descriptors, &imported, Some(&seed), now).unwrap();
    assert_eq!(
        summary,
        ExportSummary {
            catalog: 1,
            ..Default::default()
        }
    );
    let sets = entries(&bytes, now, Some(&format::public_key(&seed)));
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].name, Name::AceStream(key));
    assert!(sets[0].chain.is_empty());
    assert_eq!(sets[0].claim.origin, Origin::Catalog);
    assert_eq!(sets[0].content.payload(), transport.as_slice());
    // The export imports under its signer's key, into the imported store.
    std::fs::create_dir_all(&imported).unwrap();
    let file = imported.join("export.resolver-bundle");
    write_private_file(&file, &bytes).unwrap();
    let store = crate::resolvers::bundles::imported_dir(&imported);
    let done = import(&store, &file, Some(format::public_key(&seed)), true, now).unwrap();
    assert_eq!(done.entries, 1);
    let _ = std::fs::remove_dir_all(descriptors);
    let _ = std::fs::remove_dir_all(imported);
}

#[tokio::test]
async fn rows_saved_without_a_transport_are_counted_not_exported() {
    let descriptors = temp_dir();
    let imported = temp_dir();
    let store = DescriptorFallback::new(&descriptors, 8);
    // No transport was noted for this id: a row as an older version saved it.
    store.record(
        [0x62; 20],
        &crate::ace_provider::descriptor_fallback::tests::info(7),
    );
    store.settled().await;
    let (bytes, summary) = export(&descriptors, &imported, None, unix_now()).unwrap();
    assert_eq!((summary.catalog, summary.without_transport), (0, 1));
    assert!(entries(&bytes, unix_now(), None).is_empty());
    let _ = std::fs::remove_dir_all(descriptors);
    let _ = std::fs::remove_dir_all(imported);
}

#[test]
fn imported_entries_export_with_bundle_provenance_from_trusted_bundles_only() {
    let data = temp_dir();
    std::fs::create_dir_all(&data).unwrap();
    let source = data.join("in.resolver-bundle");
    std::fs::write(&source, SIGNED).unwrap();
    let store = crate::resolvers::bundles::imported_dir(&data);
    let signer = format::parse_key(SIGNER).unwrap();
    let descriptors = data.join("descriptors");
    // Imported as attested-only: its content-id entry is not re-exported; its key: entry is
    // self-certifying and is.
    import(&store, &source, Some(signer), false, NOW).unwrap();
    let (bytes, summary) = export(&descriptors, &store, None, NOW).unwrap();
    assert_eq!((summary.imported, summary.skipped), (1, 1));
    let sets = entries(&bytes, NOW, None);
    assert!(matches!(sets[0].name, Name::Key { .. }));
    assert_eq!(sets[0].claim.origin, Origin::Bundle);
    // Imported as trusted: both entries, each with the origin `bundle`.
    import(&store, &source, Some(signer), true, NOW).unwrap();
    let (bytes, summary) = export(&descriptors, &store, None, NOW).unwrap();
    assert_eq!(summary.imported, 2);
    let sets = entries(&bytes, NOW, None);
    assert!(sets.iter().all(|set| set.claim.origin == Origin::Bundle));
    // 60 days on, both entries have expired and are left out; the export is still valid.
    let later = NOW + 60 * 86_400;
    let (bytes, summary) = export(&descriptors, &store, None, later).unwrap();
    assert_eq!((summary.imported, summary.unusable), (0, 2));
    assert!(entries(&bytes, later, None).is_empty());
    std::fs::remove_dir_all(data).unwrap();
}

#[test]
fn signing_seeds_read_raw_or_as_hex() {
    let dir = temp_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let raw = dir.join("raw");
    std::fs::write(&raw, [3u8; 32]).unwrap();
    assert_eq!(read_signing_seed(&raw).unwrap(), [3; 32]);
    let text = dir.join("hex");
    std::fs::write(&text, format!("{}\n", "03".repeat(32))).unwrap();
    assert_eq!(read_signing_seed(&text).unwrap(), [3; 32]);
    assert_eq!(
        format::public_key(&read_signing_seed(&text).unwrap()),
        format::parse_key(SIGNER).unwrap(),
        "the §11.1 bundle signer"
    );
    let bad = dir.join("bad");
    std::fs::write(&bad, b"short").unwrap();
    assert!(read_signing_seed(&bad).is_err());
    std::fs::remove_dir_all(dir).unwrap();
}
