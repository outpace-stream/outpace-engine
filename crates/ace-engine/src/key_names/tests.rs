use super::*;
use ace_resolve::record::check_pointer_alone;

/// A fixed, obviously synthetic seed; every key below derives from it.
const SEED: [u8; 32] = [7; 32];

fn publisher() -> Publisher {
    Publisher::new(SEED, Nodes::Seeds(Vec::new()), PublishTimings::DEFAULT)
}

fn key_hex() -> String {
    hex::encode(ace_resolve::bundle::public_key(&SEED))
}

#[test]
fn both_spellings_parse_to_one_name_and_one_route() {
    let key = key_hex();
    let canonical = format!("key:{key}/news");
    let route = format!("key:{key}~news");
    let upper = format!("KEY:{}/news", key.to_ascii_uppercase());
    for spelling in [&canonical, &route, &upper] {
        let name = parse_id(spelling).unwrap();
        assert_eq!(name.to_string(), canonical);
        assert_eq!(route_id(&name).as_deref(), Some(route.as_str()));
        assert_eq!(engine_id(spelling).as_deref(), Ok(route.as_str()));
    }
    // No label: both forms are the bare name.
    let bare = format!("key:{key}");
    assert_eq!(engine_id(&bare).as_deref(), Ok(bare.as_str()));
    // A route id is one path segment and never needs percent-encoding.
    assert!(route
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-._~:".contains(&b)));
}

#[test]
fn malformed_key_names_are_refused() {
    let key = key_hex();
    for bad in [
        "key:".to_owned(),
        "key:abc".to_owned(),
        format!("key:{key}/News"),
        format!("key:{key}/"),
        format!("key:{key}~"),
        format!("key:{key}/a/b"),
        format!("key:{key}~a/b"),
        format!("key:{key}/{}", "a".repeat(65)),
        format!("key:{key}/-lead"),
    ] {
        assert!(is_key_id(&bad));
        assert!(parse_id(&bad).is_none(), "{bad}");
        assert!(engine_id(&bad).is_err(), "{bad}");
    }
    assert!(!is_key_id("cid:0123456789abcdef0123456789abcdef01234567"));
    assert!(!is_key_id("0123456789abcdef0123456789abcdef01234567"));
}

#[test]
fn the_content_cache_and_held_answers_are_bounded() {
    let names = KeyNames::default();
    for index in 0..CONTENT_ENTRIES + 5 {
        let payload = Arc::new(vec![index as u8; 16]);
        names.remember_content(ContentHash::of(&payload), payload);
    }
    assert_eq!(names.contents.lock().unwrap().len(), CONTENT_ENTRIES);
    assert!(
        names.content(&ContentHash::of(&[0; 16])).is_none(),
        "oldest out"
    );
    let last = vec![(CONTENT_ENTRIES + 4) as u8; 16];
    assert!(names.content(&ContentHash::of(&last)).is_some());
    // Bytes are bounded too.
    let big = Arc::new(vec![1; CONTENT_BYTES / 2 + 1]);
    names.remember_content(ContentHash::of(&big), Arc::clone(&big));
    let other = Arc::new(vec![2; CONTENT_BYTES / 2 + 1]);
    names.remember_content(ContentHash::of(&other), other);
    assert!(names.content(&ContentHash::of(&big)).is_none());
    names.remember_content(ContentHash([9; 32]), Arc::new(vec![0; CONTENT_BYTES + 1]));
    assert!(
        names.content(&ContentHash([9; 32])).is_none(),
        "oversized never cached"
    );
}

#[test]
fn sequence_numbers_follow_time_and_never_go_back() {
    let publisher = publisher();
    assert_eq!(publisher.next_seq(Some("a"), 1_000), 1_000);
    assert_eq!(publisher.next_seq(Some("a"), 1_000), 1_001, "same second");
    assert_eq!(publisher.next_seq(Some("a"), 900), 1_002, "clock went back");
    assert_eq!(publisher.next_seq(Some("b"), 900), 900, "per label");
    publisher.saw(Some("a"), 5_000);
    assert_eq!(
        publisher.next_seq(Some("a"), 1_000),
        5_001,
        "above the DHT's"
    );
    assert_eq!(publisher.next_seq(None, 7), 7);
    assert!(publisher.next_seq(None, u64::MAX) <= MAX_SEQ);
}

#[test]
fn signed_pointers_check_and_carry_the_hints() {
    let publisher = publisher();
    let transport = b"synthetic transport bytes".to_vec();
    let (item, expires) = publisher
        .sign(Some("news"), &transport, Some([4; 20]), 1_796_083_200)
        .unwrap();
    assert_eq!(
        expires,
        1_796_083_200 + PublishTimings::DEFAULT.validity.as_secs()
    );
    assert_eq!(item.verify(), Ok(()));
    assert_eq!(item.salt, b"news");
    let pointer = Pointer {
        seq: item.seq as u64,
        value: item.value.clone(),
        signature: item.sig,
    };
    let target = check_pointer_alone(&item.key, Some("news"), &pointer, 1_796_083_200).unwrap();
    assert_eq!(target.hash, ContentHash::of(&transport));
    assert_eq!(&*target.media_type, ACESTREAM_TRANSPORT);
    assert_eq!(target.locator, Some(Sha1::digest(&transport).into()));
    assert_eq!(target.swarm, Some([4; 20]));
    // The next pointer for the same label has a higher seq.
    let (next, _) = publisher
        .sign(Some("news"), &transport, None, 1_796_083_200)
        .unwrap();
    assert!(next.seq > item.seq);
    assert_eq!(
        publisher.name(Some("news")),
        format!("key:{}/news", key_hex())
    );
}

#[test]
fn labels_are_claimed_once_and_released_by_their_own_claim() {
    let publisher = publisher();
    let first = publisher.claim("one", Some("news")).unwrap();
    assert_eq!(publisher.claim("two", Some("news")), Err(ClaimError::InUse));
    assert_eq!(
        publisher.claim("two", Some("News")),
        Err(ClaimError::InvalidLabel)
    );
    assert!(
        publisher.claim("two", None).is_ok(),
        "the bare name is its own label"
    );
    assert_eq!(
        publisher.status("one").unwrap().name,
        publisher.name(Some("news"))
    );
    // A recreated broadcast takes its label over; the old claim's release keeps it.
    let second = publisher.claim("one", Some("news")).unwrap();
    publisher.release("one", first);
    assert!(publisher.status("one").is_some());
    assert_eq!(
        publisher.claim("three", Some("news")),
        Err(ClaimError::InUse)
    );
    publisher.release("one", second);
    assert!(publisher.status("one").is_none());
    assert!(publisher.claim("three", Some("news")).is_ok());
}

fn tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "outpace-keyname-{tag}-{}-{:x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn the_seed_is_created_once_and_survives_restarts() {
    let dir = tmp_dir("seed");
    let first = load_or_create_seed(&dir).unwrap();
    let again = load_or_create_seed(&dir).unwrap();
    assert_eq!(first, again);
    let text = std::fs::read_to_string(seed_path(&dir)).unwrap();
    assert_eq!(text.trim(), hex::encode(first));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(seed_path(&dir))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        // A seed others can read is refused, not used.
        std::fs::set_permissions(seed_path(&dir), std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            load_or_create_seed(&dir).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_corrupt_seed_is_an_error_never_replaced() {
    let dir = tmp_dir("corrupt");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(seed_path(&dir))
        .unwrap()
        .write_all(b"not hex\n")
        .unwrap();
    assert_eq!(
        load_or_create_seed(&dir).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(std::fs::read(seed_path(&dir)).unwrap(), b"not hex\n");
    let _ = std::fs::remove_dir_all(&dir);
}
