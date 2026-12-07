use super::*;
use crate::props;

fn no_env(_: &str) -> bool {
    false
}

fn file_layer(text: &str) -> FileLayer {
    FileLayer {
        path: PathBuf::from("/etc/outpace/outpace.toml"),
        exists: true,
        values: parse_toml(text).unwrap(),
    }
}

fn raw(values: &BTreeMap<&'static str, Setting>, path: &str) -> Option<OsString> {
    values[path].raw.clone()
}

#[test]
fn tables_and_dotted_keys_reach_the_same_properties() {
    let nested =
        parse_toml("[stream.hls]\nwindow_segments = 10\n[http]\nbind = \"0.0.0.0:6878\"\n")
            .unwrap();
    let dotted =
        parse_toml("stream.hls.window_segments = 10\nhttp = { bind = \"0.0.0.0:6878\" }\n")
            .unwrap();
    for values in [&nested, &dotted] {
        assert_eq!(values.len(), 2);
        assert_eq!(raw(values, "stream.hls.window_segments"), Some("10".into()));
        assert_eq!(raw(values, "http.bind"), Some("0.0.0.0:6878".into()));
    }
    assert_eq!(nested["stream.hls.window_segments"].line, Some(2));
    assert_eq!(nested["http.bind"].display, "\"0.0.0.0:6878\"");
}

#[test]
fn values_take_the_environment_form() {
    let values = parse_toml(
        r#"
compat.enabled = false
discovery.tracker_allow_non_global = true
discovery.transport_allow_non_global = false
diagnostics.seed_debug = true
http.allowed_hosts = ["tv.example", "*.lan"]
discovery.trackers = []
[broadcast.sources.sports]
url = "https://origin.example/live.ts"
[support.sources]
feed = "0123456789abcdef0123456789abcdef01234567"
"#,
    )
    .unwrap();
    assert_eq!(raw(&values, "compat.enabled"), Some("false".into()));
    // Exact-`1` and presence switches: `true` is `1`, `false` removes the variable.
    assert_eq!(
        raw(&values, "discovery.tracker_allow_non_global"),
        Some("1".into())
    );
    assert_eq!(raw(&values, "discovery.transport_allow_non_global"), None);
    assert_eq!(raw(&values, "diagnostics.seed_debug"), Some("1".into()));
    assert_eq!(
        raw(&values, "http.allowed_hosts"),
        Some("tv.example,*.lan".into())
    );
    assert_eq!(
        values["http.allowed_hosts"].display,
        r#"["tv.example", "*.lan"]"#
    );
    assert_eq!(raw(&values, "discovery.trackers"), Some("".into()));
    assert_eq!(
        raw(&values, "broadcast.sources"),
        Some(r#"{"sports":{"url":"https://origin.example/live.ts"}}"#.into())
    );
    // Secret values are never kept for display.
    assert_eq!(values["broadcast.sources"].display, "(set)");
    assert_eq!(values["support.sources"].display, "(set)");
}

#[test]
fn invalid_files_name_the_key_and_line_but_not_the_value() {
    let cases = [
        (
            "[stream.hls]\nwindow_segment = 10\n",
            "line 2: unknown property stream.hls.window_segment",
        ),
        (
            "stream.hls.window_segments = \"10\"\n",
            "line 1: stream.hls.window_segments must be a non-negative integer",
        ),
        (
            "stream.hls.window_segments = -1\n",
            "must be a non-negative integer",
        ),
        (
            "compat.enabled = 1\n",
            "compat.enabled must be true or false",
        ),
        (
            "stream.hls = 3\n",
            "stream.hls is a group of properties, not a value",
        ),
        (
            "http.allowed_hosts = \"tv.example\"\n",
            "must be an array of strings",
        ),
        ("http.allowed_hosts = [\"a,b\"]\n", "without commas"),
        (
            "broadcast.options = \"x\"\n",
            "broadcast.options must be a table",
        ),
        ("[proxy]\nurl = 7\n", "line 2: proxy.url must be a string"),
        ("bogus = 1\n", "unknown property bogus"),
        ("[http\n", "invalid TOML at line 1"),
    ];
    for (text, expected) in cases {
        let error = parse_toml(text).unwrap_err();
        assert!(error.contains(expected), "{text:?}: {error}");
    }
    // A secret's value never appears in a parse error.
    let error =
        parse_toml("proxy.url = \"socks5://user:hunter2@h:1\"\nproxy.url = \"x\"\n").unwrap_err();
    assert!(!error.contains("hunter2"), "{error}");
}

#[test]
fn set_arguments_parse_by_type() {
    let (prop, setting) = parse_set("stream.hls.window_segments=10").unwrap();
    assert_eq!(prop.path, "stream.hls.window_segments");
    assert_eq!(setting.raw, Some("10".into()));
    let (_, setting) = parse_set("compat.enabled=0").unwrap();
    assert_eq!(setting.raw, Some("false".into()));
    let (_, setting) = parse_set("discovery.tracker_allow_non_global=true").unwrap();
    assert_eq!(setting.raw, Some("1".into()));
    let (_, setting) = parse_set("discovery.tracker_allow_non_global=false").unwrap();
    assert_eq!(setting.raw, None);
    let (_, setting) = parse_set("http.allowed_hosts=a.example,b.example").unwrap();
    assert_eq!(setting.raw, Some("a.example,b.example".into()));
    let (_, setting) = parse_set("proxy.url=socks5://u:secret@h:1").unwrap();
    assert_eq!(setting.display, "(set)");
    for bad in [
        "stream.hls.window_segments",
        "stream.hls.window_segments=ten",
        "compat.enabled=yes",
        "stream.hls=1",
        "nope=1",
    ] {
        assert!(parse_set(bad).is_err(), "{bad}");
    }
}

#[test]
fn layers_rank_default_image_file_env_cli() {
    let mut layers = Layers {
        image: Some(file_layer(
            "http.bind = \"0.0.0.0:6878\"\nbroadcast.ingest.rtmp.bind = \"0.0.0.0:1935\"\nengine.data_dir = \"/var/lib/outpace\"\n",
        )),
        file: Some(file_layer(
            "http.bind = \"127.0.0.1:9000\"\nstream.hls.window_segments = 10\nengine.max_sessions = 4\n",
        )),
        cli: BTreeMap::new(),
    };
    let (prop, setting) = parse_set("engine.max_sessions=2").unwrap();
    layers.cli.insert(prop.path, setting);
    let env = |name: &str| name == "OUTPACE_HLS_WINDOW_SEGMENTS" || name == "OUTPACE_MAX_SESSIONS";

    assert_eq!(layers.source_with(&props::HTTP_BIND, &env), Source::File);
    assert_eq!(
        layers.source_with(&props::BROADCAST_INGEST_RTMP_BIND, &env),
        Source::Image
    );
    assert_eq!(
        layers.source_with(&props::STREAM_HLS_WINDOW_SEGMENTS, &env),
        Source::Env("OUTPACE_HLS_WINDOW_SEGMENTS")
    );
    assert_eq!(
        layers.source_with(&props::ENGINE_MAX_SESSIONS, &env),
        Source::Cli
    );
    assert_eq!(
        layers.source_with(&props::PEER_LISTEN, &env),
        Source::Default
    );

    let overlay = layers.overlay_with(&env);
    assert_eq!(
        overlay.above.get("OUTPACE_MAX_SESSIONS"),
        Some(&Some("2".into()))
    );
    assert_eq!(
        overlay.below.get("OUTPACE_BIND"),
        Some(&Some("127.0.0.1:9000".into()))
    );
    assert_eq!(
        overlay.below.get("OUTPACE_RTMP_BIND"),
        Some(&Some("0.0.0.0:1935".into()))
    );
    // Set in the environment: no file value is offered beneath it.
    assert!(!overlay.below.contains_key("OUTPACE_HLS_WINDOW_SEGMENTS"));
    assert!(!overlay.below.contains_key("OUTPACE_PEER_LISTEN"));
}

#[test]
fn a_deprecated_alias_in_the_environment_outranks_the_file() {
    let layers = Layers {
        file: Some(file_layer("compat.enabled = false\n")),
        ..Default::default()
    };
    let env = |name: &str| name == "OUTPACE_EXPERIMENTAL_ACE_COMPAT";
    assert_eq!(
        layers.source_with(&props::COMPAT_ENABLED, &env),
        Source::Env("OUTPACE_EXPERIMENTAL_ACE_COMPAT")
    );
    assert!(layers.overlay_with(&env).below.is_empty());
    assert_eq!(
        layers.overlay_with(&no_env).below.get("OUTPACE_ACE_COMPAT"),
        Some(&Some("false".into()))
    );
}

#[test]
fn image_defaults_set_by_the_service_yield_to_the_defaults_file() {
    let mut layers = Layers {
        image: Some(file_layer("engine.data_dir = \"/srv/outpace\"\n")),
        ..Default::default()
    };
    layers.set_image_default(&props::ENGINE_DATA_DIR, "/elsewhere".into());
    assert_eq!(
        layers.overlay_with(&no_env).below.get("OUTPACE_DATA_DIR"),
        Some(&Some("/srv/outpace".into()))
    );
    let mut layers = Layers::default();
    layers.set_image_default(&props::ENGINE_DATA_DIR, "/elsewhere".into());
    assert_eq!(
        layers.source_with(&props::ENGINE_DATA_DIR, &no_env),
        Source::Image
    );
}

#[test]
fn no_layers_install_nothing() {
    let layers = Layers {
        file: Some(FileLayer {
            path: "/missing.toml".into(),
            exists: false,
            values: BTreeMap::new(),
        }),
        ..Default::default()
    };
    assert!(layers.is_empty());
    assert!(layers.overlay_with(&no_env).is_empty());
}

#[test]
fn errors_say_which_layer_set_the_property() {
    let layers = Layers {
        file: Some(file_layer("\n[stream.hls]\nwindow_segments = 0\n")),
        ..Default::default()
    };
    // Only meaningful while the variable is unset, as in a clean test environment.
    if std::env::var_os("OUTPACE_HLS_WINDOW_SEGMENTS").is_some() {
        return;
    }
    let error = layers
        .explain("stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1".into());
    assert_eq!(
        error.to_string(),
        "stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1; stream.hls.window_segments is set in /etc/outpace/outpace.toml, line 3"
    );
    let untouched = layers.explain("invalid_broadcast_options".into());
    assert_eq!(untouched.to_string(), "invalid_broadcast_options");
}

#[test]
fn every_property_converts_from_a_file_value() {
    // One value of the right type per property; the whole file is accepted.
    let mut text = String::new();
    for prop in PROPS {
        let value = match prop.ty {
            Type::Bool => "true".to_owned(),
            Type::Uint => "1".to_owned(),
            Type::Addr => "\"127.0.0.1:1\"".to_owned(),
            Type::Path | Type::Str | Type::Enum(_) => "\"x\"".to_owned(),
            Type::List(_) => "[\"x\"]".to_owned(),
            Type::Map => "{}".to_owned(),
        };
        let _ = writeln!(text, "{} = {value}", prop.path);
    }
    assert_eq!(parse_toml(&text).unwrap().len(), PROPS.len());
}
