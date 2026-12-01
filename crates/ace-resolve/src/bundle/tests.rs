//! Bundles against the specification's synthetic vectors (§11.6) and every reading rule
//! (§6.3).

use super::*;
use crate::record::tests::{unhex, VectorRules, ACESTREAM_ATTESTED, KEY_DEMO, NOW};

const SIGNED: &str = include_str!("../../../../tests/vectors/open-resolver/signed.resolver-bundle");
const UNSIGNED: &str =
    include_str!("../../../../tests/vectors/open-resolver/unsigned.resolver-bundle");
/// The bundle signer of §11.1: the seed `03` repeated 32 times.
const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
const SIGNER_SEED: [u8; 32] = [3; 32];
const PLACEHOLDER: &str = "acestream:0123456789abcdef0123456789abcdef01234567";

fn signer() -> [u8; 32] {
    unhex(SIGNER)
}

fn read(bytes: &[u8], expected: Option<&[u8; 32]>) -> Result<Index, BundleError> {
    scan(bytes, &VectorRules, NOW, expected)
}

fn lines(text: &str) -> Vec<&str> {
    text.split_inclusive('\n').collect()
}

fn set(document: &str) -> RecordSet {
    RecordSet::decode(document.trim_end().as_bytes()).unwrap()
}

/// The record set stored at `located` in `bytes`.
fn entry(bytes: &[u8], located: Located) -> RecordSet {
    let start = located.offset as usize;
    RecordSet::decode(&bytes[start..start + located.len as usize]).unwrap()
}

#[test]
fn the_signed_vector_reads_under_its_expected_key() {
    let index = read(SIGNED.as_bytes(), Some(&signer())).unwrap();
    assert_eq!(index.len(), 2);
    assert_eq!(index.content_ids, 1, "one acestream: entry, one key: entry");
    assert_eq!(index.created, Some(1_796_083_200));
    assert_eq!(index.signer, Some(signer()));
    assert_eq!(index.signed_by, Some(signer()));
    assert_eq!(index.bytes, SIGNED.len() as u64);
    let name = Name::parse(PLACEHOLDER).unwrap();
    let located = index.locate(&name).unwrap();
    let found = entry(SIGNED.as_bytes(), located);
    assert_eq!(found, set(ACESTREAM_ATTESTED));
    let line = &SIGNED.as_bytes()[located.offset as usize..][..located.len as usize];
    assert_eq!(read_entry(&located, line, &name).unwrap(), Some(found));
    // The same position rewritten in place, even with the same length, is refused.
    let mut changed = line.to_vec();
    let last = changed.len() - 3;
    changed[last] ^= 1;
    assert!(read_entry(&located, &changed, &name).is_err());
    let key = set(KEY_DEMO);
    assert_eq!(
        entry(SIGNED.as_bytes(), index.locate(&key.name).unwrap()),
        key
    );
}

#[test]
fn the_signed_vector_hashes_as_the_spec_says() {
    let prefix: String = lines(SIGNED)[..3].concat();
    assert_eq!(
        crate::record::hex(&Sha256::digest(prefix.as_bytes())),
        "07f29b872a3a2ab59ad63eb30262e9cccbd9584159bf8232cf1bb310f9f0fc4d"
    );
}

#[test]
fn without_an_expected_key_a_signature_only_proves_integrity() {
    let index = read(SIGNED.as_bytes(), None).unwrap();
    assert_eq!(index.signed_by, Some(signer()));
    assert_eq!(index.signer, None, "nobody vouches without an expected key");
}

#[test]
fn the_unsigned_vector_is_the_signed_one_without_its_signature_line() {
    assert_eq!(UNSIGNED, lines(SIGNED)[..3].concat());
    let index = read(UNSIGNED.as_bytes(), None).unwrap();
    assert_eq!((index.len(), index.signed_by), (2, None));
    assert_eq!(
        read(UNSIGNED.as_bytes(), Some(&signer())).unwrap_err(),
        BundleError::Unsigned
    );
}

#[test]
fn removing_an_entry_breaks_the_signature() {
    let all = lines(SIGNED);
    let cut = [all[0], all[1], all[3]].concat();
    assert_eq!(
        read(cut.as_bytes(), None).unwrap_err(),
        BundleError::BadSignature
    );
}

#[test]
fn a_different_expected_key_is_refused() {
    assert_eq!(
        read(SIGNED.as_bytes(), Some(&[7; 32])).unwrap_err(),
        BundleError::WrongSigner
    );
}

#[test]
fn anything_after_the_signature_line_rejects_the_bundle() {
    for tail in ["x\n", "{}\n", lines(SIGNED)[3]] {
        let bytes = format!("{SIGNED}{tail}");
        assert_eq!(
            read(bytes.as_bytes(), None).unwrap_err(),
            BundleError::AfterSignature { line: 5 },
            "{tail:?}"
        );
    }
    // Even one byte without its LF.
    let bytes = format!("{SIGNED}x");
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::Framing { line: 5 }
    );
}

#[test]
fn a_signature_line_with_any_other_member_is_malformed() {
    let all = lines(SIGNED);
    let signature = all[3].trim_end();
    let inner = signature
        .strip_prefix("{\"bundle_signature\":")
        .and_then(|rest| rest.strip_suffix('}'))
        .unwrap();
    let extra_outer = format!("{{\"bundle_signature\":{inner},\"note\":1}}\n");
    let extra_inner = format!(
        "{{\"bundle_signature\":{},\"x\":1}}}}\n",
        inner.strip_suffix('}').unwrap()
    );
    let uppercase = signature.replace("ed4928c6", "ED4928C6") + "\n";
    for bad in [extra_outer, extra_inner, uppercase] {
        let bytes = [all[0], all[1], all[2], &bad].concat();
        assert_eq!(
            read(bytes.as_bytes(), None).unwrap_err(),
            BundleError::SignatureLine { line: 4 },
            "{bad}"
        );
    }
}

#[test]
fn an_entry_carrying_a_signature_member_is_never_an_entry() {
    let all = lines(SIGNED);
    let entry = all[2].trim_end();
    let smuggled = format!(
        "{},\"bundle_signature\":{{}}}}\n",
        entry.strip_suffix('}').unwrap()
    );
    let bytes = [all[0], all[1], &smuggled].concat();
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::SignatureLine { line: 3 }
    );
    // Spelled with a JSON escape, the member is still found after decoding.
    let escaped = format!(
        "{},\"bundle\\u005fsignature\":{{}}}}\n",
        entry.strip_suffix('}').unwrap()
    );
    let bytes = [all[0], all[1], &escaped].concat();
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::SignatureLine { line: 3 }
    );
}

#[test]
fn read_created_reads_only_the_header() {
    assert_eq!(read_created(SIGNED.as_bytes()), Ok(Some(NOW)));
    assert_eq!(
        read_created(&b"{\"format\":\"open-resolver-bundle\",\"version\":1}\n"[..]),
        Ok(None)
    );
    for bad in [&b""[..], b"{}\n", b"{\"format\":\"x\",\"version\":1}\n"] {
        assert_eq!(read_created(bad), Err(BundleError::Header));
    }
}

#[test]
fn a_duplicate_name_rejects_the_bundle() {
    let all = lines(SIGNED);
    let bytes = [all[0], all[1], all[2], all[2]].concat();
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::DuplicateName { line: 4 }
    );
}

#[test]
fn framing_errors_reject_the_bundle() {
    let all = lines(SIGNED);
    let crlf = all[1].replace('\n', "\r\n");
    let cases = [
        ([all[0], "\n", all[1]].concat(), 2),
        ([all[0], &crlf].concat(), 2),
        ([all[0], all[1].trim_end()].concat(), 2),
    ];
    for (bytes, line) in cases {
        assert_eq!(
            read(bytes.as_bytes(), None).unwrap_err(),
            BundleError::Framing { line }
        );
    }
}

#[test]
fn bad_headers_reject_the_bundle() {
    let entries = lines(SIGNED)[1..3].concat();
    for header in [
        "",
        "{}\n",
        "{\"format\":\"open-resolver-bundle\",\"version\":2}\n",
        "{\"format\":\"other\",\"version\":1}\n",
        "{\"format\":\"open-resolver-bundle\",\"version\":1,\"version\":1}\n",
        "{\"format\":\"open-resolver-bundle\",\"version\":1.0}\n",
    ] {
        let bytes = format!("{header}{entries}");
        let error = read(bytes.as_bytes(), None).unwrap_err();
        assert!(
            matches!(
                error,
                BundleError::Header | BundleError::Framing { line: 1 }
            ),
            "{header:?}: {error:?}"
        );
    }
    assert_eq!(read(b"", None).unwrap_err(), BundleError::Header);
    let long = format!(
        "{{\"format\":\"open-resolver-bundle\",\"version\":1,\"pad\":\"{}\"}}\n",
        "a".repeat(MAX_HEADER_BYTES)
    );
    assert_eq!(
        read(long.as_bytes(), None).unwrap_err(),
        BundleError::LineTooLong { line: 1 }
    );
    // Unknown header members are ignored; `created` is optional.
    let minimal =
        format!("{{\"format\":\"open-resolver-bundle\",\"version\":1,\"x\":0}}\n{entries}");
    assert_eq!(read(minimal.as_bytes(), None).unwrap().created, None);
}

#[test]
fn an_invalid_or_failing_entry_rejects_the_bundle() {
    let all = lines(SIGNED);
    let not_a_set = "{\"name\":\"btih:00\"}\n";
    let bytes = [all[0], not_a_set].concat();
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::Entry { line: 2 }
    );
    // A tampered payload: the base64 stays canonical, the hash no longer matches.
    let tampered = all[2].replacen("QWNlU3RyZWFt", "QWNlU3RyZWFu", 1);
    let bytes = [all[0], &tampered].concat();
    assert_eq!(
        read(bytes.as_bytes(), None).unwrap_err(),
        BundleError::Check {
            line: 2,
            error: VerifyError::HashMismatch
        }
    );
}

#[test]
fn expired_entries_stay_in_a_valid_bundle_and_do_not_answer() {
    // 60 days on, the pointer and the attestation have both expired.
    let later = NOW + 60 * 86_400;
    let index = scan(SIGNED.as_bytes(), &VectorRules, later, Some(&signer())).unwrap();
    assert_eq!(index.len(), 2);
    let name = Name::parse(PLACEHOLDER).unwrap();
    let found = entry(SIGNED.as_bytes(), index.locate(&name).unwrap());
    assert_eq!(
        verify_set(&name, &found, &VectorRules, later),
        Err(VerifyError::Expired)
    );
}

#[test]
fn size_and_count_limits_reject_the_bundle() {
    let all = lines(SIGNED);
    let small = Limits {
        line: 128,
        ..Limits::SPEC
    };
    let error = scan_with(SIGNED.as_bytes(), &VectorRules, NOW, None, small).unwrap_err();
    assert_eq!(error, BundleError::LineTooLong { line: 2 });

    let file = Limits {
        file: (all[0].len() + all[1].len()) as u64 + 10,
        ..Limits::SPEC
    };
    let error = scan_with(SIGNED.as_bytes(), &VectorRules, NOW, None, file).unwrap_err();
    assert_eq!(error, BundleError::FileTooLarge);

    let one = Limits {
        entries: 1,
        ..Limits::SPEC
    };
    let error = scan_with(SIGNED.as_bytes(), &VectorRules, NOW, None, one).unwrap_err();
    assert_eq!(error, BundleError::TooManyEntries);

    // The real entry count limit is checked before an entry is decoded.
    let mut many = all[0].to_owned();
    for _ in 0..=MAX_ENTRIES {
        many.push_str("{}\n");
    }
    let error = scan_with(
        many.as_bytes(),
        &VectorRules,
        NOW,
        None,
        Limits {
            entries: 0,
            ..Limits::SPEC
        },
    )
    .unwrap_err();
    assert_eq!(error, BundleError::TooManyEntries);
}

#[test]
fn a_written_bundle_round_trips_signed_and_unsigned() {
    let sets = [set(KEY_DEMO), set(ACESTREAM_ATTESTED)];
    for seed in [Some(&SIGNER_SEED), None] {
        let mut writer = Writer::new(Vec::new(), Some(1_796_083_200)).unwrap();
        for set in &sets {
            writer.push(set).unwrap();
        }
        assert!(matches!(
            writer.push(&sets[0]),
            Err(WriteError::DuplicateName)
        ));
        assert!(writer.contains(&sets[1].name));
        assert_eq!(writer.len(), 2);
        let bytes = writer.finish(seed).unwrap();
        let expected = seed.map(public_key);
        let index = scan(bytes.as_slice(), &VectorRules, NOW, expected.as_ref()).unwrap();
        assert_eq!(index.len(), 2);
        assert_eq!(index.signer, expected);
        for set in &sets {
            assert_eq!(&entry(&bytes, index.locate(&set.name).unwrap()), set);
        }
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.starts_with(lines(SIGNED)[0]), "the spec's header form");
    }
    assert_eq!(public_key(&SIGNER_SEED), signer());
}

#[test]
fn keys_parse_only_as_canonical_lowercase_hex() {
    assert_eq!(parse_key(SIGNER), Some(signer()));
    assert_eq!(parse_key(&SIGNER.to_uppercase()), None);
    assert_eq!(parse_key(&SIGNER[..62]), None);
}

#[test]
fn an_expired_entry_still_has_to_pass_every_other_check() {
    // The pointer names the vector's content; pair it with other content. Even once the
    // pointer has expired, the mismatch rejects the bundle: expiry never hides a bad entry.
    let mut wrong = set(KEY_DEMO);
    wrong.content = crate::record::ContentRecord::new(
        crate::record::ACESTREAM_TRANSPORT,
        b"AceStreamTransport other".to_vec(),
    );
    let mut writer = Writer::new(Vec::new(), None).unwrap();
    writer.push(&wrong).unwrap();
    let bytes = writer.finish(None).unwrap();
    for now in [NOW, NOW + 60 * 86_400] {
        assert_eq!(
            scan(bytes.as_slice(), &VectorRules, now, None).unwrap_err(),
            BundleError::Check {
                line: 2,
                error: VerifyError::WrongName
            }
        );
    }
}

#[test]
fn a_bundle_vouches_on_its_own_for_thirty_days_after_created() {
    assert!(vouches_at(Some(NOW), NOW));
    assert!(vouches_at(Some(NOW), NOW + SOURCE_VOUCH_MAX_AGE));
    assert!(!vouches_at(Some(NOW), NOW + SOURCE_VOUCH_MAX_AGE + 1));
    // A little in the future is clock skew; further is never trusted, nor a missing time.
    assert!(vouches_at(Some(NOW + crate::record::CLOCK_SKEW), NOW));
    assert!(!vouches_at(Some(NOW + crate::record::CLOCK_SKEW + 1), NOW));
    assert!(!vouches_at(None, NOW));
    // No overflow at the ends of the clock.
    assert!(vouches_at(Some(u64::MAX), u64::MAX));
    assert!(vouches_at(Some(u64::MAX - SOURCE_VOUCH_MAX_AGE), u64::MAX));
    assert!(!vouches_at(
        Some(u64::MAX - SOURCE_VOUCH_MAX_AGE - 1),
        u64::MAX
    ));
    assert!(!vouches_at(Some(u64::MAX), 0));
    assert!(vouches_at(Some(0), 0));
}
