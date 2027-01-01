//! Opt-in channel library. Only explicit subscription URLs cause outbound requests.
use super::base_url;
use axum::{
    extract::{Path, Query, State},
    http::{header, uri::Authority, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router,
};
use lists::{Channel, MAX_BYTES};
use net::http_fetch::{self, FetchLimits, FetchPolicy, FetchUrl};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    io,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

const MAX_STORE: usize = 8 * 1024 * 1024;
type Error = (StatusCode, &'static str);
const STORAGE: Error = (StatusCode::INTERNAL_SERVER_ERROR, "list_storage_failed");
const MISSING: Error = (StatusCode::NOT_FOUND, "unknown_list");
const BUSY: Error = (StatusCode::CONFLICT, "list_update_busy");
fn bad(reason: &'static str) -> Error {
    (StatusCode::UNPROCESSABLE_ENTITY, reason)
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    id: String,
    name: String,
    url: Option<String>,
    updated: u64,
    attempted: u64,
    failed: bool,
    unsupported: usize,
    channels: Vec<Channel>,
}
impl Record {
    fn visible(&self, tvbus: bool) -> impl Iterator<Item = &Channel> {
        self.channels
            .iter()
            .filter(move |c| tvbus || c.network != "tvbus")
    }

    fn info(&self, tvbus: bool) -> serde_json::Value {
        serde_json::json!({
            "id": self.id, "name": self.name, "remote": self.url.is_some(),
            "updated": self.updated, "attempted": self.attempted, "failed": self.failed,
            "unsupported": self.unsupported, "channels": self.visible(tvbus).count()
        })
    }
    fn stale(&self) -> bool {
        self.url.is_some()
            && now().saturating_sub(self.attempted) >= if self.failed { 900 } else { 86400 }
    }
}
struct Store {
    path: PathBuf,
    records: RwLock<Arc<Vec<Record>>>,
    writer: Arc<Mutex<()>>,
    refreshing: Arc<Mutex<()>>,
    tvbus: bool,
}
impl Store {
    fn snapshot(&self) -> Arc<Vec<Record>> {
        self.records.read().unwrap().clone()
    }
}

pub(crate) async fn router(path: PathBuf, tvbus: bool) -> io::Result<Router> {
    use tokio::io::AsyncReadExt;
    let records = match tokio::fs::File::open(&path).await {
        Ok(file) => {
            let mut data = Vec::new();
            file.take(MAX_STORE as u64 + 1)
                .read_to_end(&mut data)
                .await?;
            if data.len() > MAX_STORE {
                return Err(io::Error::other("channel library too large"));
            }
            serde_json::from_slice(&data)
                .map_err(|_| io::Error::other("invalid channel library"))?
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e),
    };
    let store = Arc::new(Store {
        path,
        records: RwLock::new(Arc::new(records)),
        writer: Arc::default(),
        refreshing: Arc::default(),
        tvbus,
    });
    Ok(Router::new()
        .route("/lists", get(index).post(add))
        .route("/lists/{id}", patch(edit).delete(remove))
        .route("/lists/{id}/refresh", post(refresh))
        .route("/lists/{id}/groups", get(groups))
        .route("/lists/{id}/channels", get(channels))
        .route("/channels", get(channels))
        .route("/lists/{id}/playlist.m3u", get(export))
        .route("/playlist.m3u", get(export))
        .with_state(store))
}

async fn download(url: &str) -> Result<String, Error> {
    let policy = FetchPolicy::default();
    let url = FetchUrl::parse_source(url, policy).map_err(|_| bad("invalid_list_url"))?;
    let failed = (StatusCode::BAD_GATEWAY, "list_download_failed");
    tokio::time::timeout(Duration::from_secs(20), async {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let limits = FetchLimits {
            connect_timeout: Duration::from_secs(5),
            headers_timeout: Duration::from_secs(10),
            source_response: true,
        };
        let mut body = http_fetch::open(&url, policy, limits, rx)
            .await
            .map_err(|_| failed)?;
        body.split_oversized_frames();
        let mut data = Vec::new();
        while let Some(chunk) = body.next_chunk().await.map_err(|_| failed)? {
            if data.len() + chunk.len() > MAX_BYTES {
                return Err(bad("list_too_large"));
            }
            data.extend_from_slice(&chunk);
        }
        String::from_utf8(data).map_err(|_| bad("invalid_utf8"))
    })
    .await
    .map_err(|_| failed)?
}

async fn parse_channels(content: String, tvbus: bool) -> Result<lists::Parsed, Error> {
    tokio::task::spawn_blocking(move || {
        let mut parsed = lists::parse(&content).map_err(bad)?;
        parsed.channels.retain(|c| {
            let valid = c.network == "ace"
                || (tvbus
                    && format!("tvbus://{}", c.id)
                        .parse::<tvbus::Address>()
                        .is_ok());
            if !valid {
                parsed.unsupported += 1;
            }
            valid
        });
        if parsed.channels.is_empty() {
            return Err(bad("no_supported_channels"));
        }
        Ok(parsed)
    })
    .await
    .map_err(|_| STORAGE)?
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    name: Option<String>,
    url: Option<String>,
    content: Option<String>,
}
enum Change {
    Add,
    Edit(String),
    Remove(String),
    Refresh(String),
}
async fn update(store: Arc<Store>, change: Change, input: Input) -> Result<Response, Error> {
    let guard = store.writer.clone().try_lock_owned().map_err(|_| BUSY)?;
    let snapshot = store.snapshot();
    let mut records = tokio::task::spawn_blocking(move || (*snapshot).clone())
        .await
        .map_err(|_| STORAGE)?;
    let index = match &change {
        Change::Add => {
            if records.len() >= 20 {
                return Err(bad("too_many_lists"));
            }
            records.push(Record {
                id: format!("{:016x}", rand::random::<u64>()),
                name: String::new(),
                url: None,
                updated: 0,
                attempted: 0,
                failed: false,
                unsupported: 0,
                channels: vec![],
            });
            records.len() - 1
        }
        Change::Remove(id) | Change::Refresh(id) | Change::Edit(id) => {
            records.iter().position(|r| &r.id == id).ok_or(MISSING)?
        }
    };
    let result = if matches!(change, Change::Remove(_)) {
        records.remove(index);
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        let r = &mut records[index];
        if let Some(name) = input.name {
            r.name = name.trim().to_owned();
        }
        if r.name.is_empty() || r.name.len() > 128 || r.name.chars().any(char::is_control) {
            return Err(bad("invalid_list_name"));
        }
        let refresh = matches!(change, Change::Refresh(_));
        if refresh && r.url.is_none() {
            return Err(bad("local_list"));
        }
        if input.url.is_some() && input.content.is_some() {
            return Err(bad("ambiguous_source"));
        }
        let mut failure = None;
        if refresh || input.url.is_some() || input.content.is_some() {
            if !refresh {
                r.url = input.url;
            }
            let content = match &r.url {
                Some(url) => download(url).await,
                None => input.content.ok_or(bad("missing_source")),
            };
            r.attempted = now();
            // Refresh a previously mixed subscription without losing hidden TVBus rows.
            let keep_tvbus =
                store.tvbus || (refresh && r.channels.iter().any(|c| c.network == "tvbus"));
            let parsed = match content {
                Ok(content) => parse_channels(content, keep_tvbus).await,
                Err(e) => Err(e),
            };
            match parsed {
                Ok(parsed) => {
                    r.channels = parsed.channels;
                    r.unsupported = parsed.unsupported;
                    r.updated = r.attempted;
                    r.failed = false;
                }
                Err(e) if refresh => {
                    r.failed = true;
                    failure = Some(e);
                }
                Err(e) => return Err(e),
            }
        } else if matches!(change, Change::Add) {
            return Err(bad("missing_source"));
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(Json(r.info(store.tvbus)).into_response()),
        }
    };
    // Finish the atomic replacement and publication together even if the client disconnects.
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let refresh = matches!(change, Change::Refresh(_)).then_some(index);
        persist(&store, records, refresh, crate::dir_sync::sync_directory)?;
        result
    })
    .await
    .map_err(|_| STORAGE)?
}

fn persist(
    store: &Store,
    records: Vec<Record>,
    refresh: Option<usize>,
    sync: impl FnOnce(&std::path::Path) -> io::Result<()>,
) -> Result<(), Error> {
    let publish = || {
        let bytes = serde_json::to_vec(&records).map_err(|_| STORAGE)?;
        if bytes.len() > MAX_STORE {
            return Err(bad("library_too_large"));
        }
        crate::key_names::publish_private(&store.path, &bytes, true).map_err(|_| STORAGE)
    };
    let dir = match publish() {
        Ok(dir) => dir,
        Err(error) => {
            // The old copy is still authoritative. Back off even when the disk is full.
            if let Some(index) = refresh {
                let mut snapshot = store.records.write().unwrap();
                let previous = &mut Arc::make_mut(&mut snapshot)[index];
                previous.attempted = now();
                previous.failed = true;
            }
            return Err(error);
        }
    };
    *store.records.write().unwrap() = Arc::new(records);
    sync(dir).map_err(|_| STORAGE)
}

async fn add(State(s): State<Arc<Store>>, Json(input): Json<Input>) -> Result<Response, Error> {
    update(s, Change::Add, input).await
}
async fn edit(
    State(s): State<Arc<Store>>,
    Path(id): Path<String>,
    Json(input): Json<Input>,
) -> Result<Response, Error> {
    update(s, Change::Edit(id), input).await
}
async fn remove(State(s): State<Arc<Store>>, Path(id): Path<String>) -> Result<Response, Error> {
    update(s, Change::Remove(id), Input::default()).await
}
async fn refresh(
    State(s): State<Arc<Store>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    if super::cross_site(&headers) {
        return Err((StatusCode::FORBIDDEN, "cross_origin"));
    }
    update(s, Change::Refresh(id), Input::default()).await
}

fn read(s: Arc<Store>) -> Arc<Vec<Record>> {
    let snapshot = s.snapshot();
    if snapshot.iter().any(Record::stale) {
        let Ok(refreshing) = s.refreshing.clone().try_lock_owned() else {
            return snapshot;
        };
        tokio::spawn(async move {
            let _refreshing = refreshing;
            for r in s.snapshot().iter().filter(|r| r.stale()) {
                if update(s.clone(), Change::Refresh(r.id.clone()), Input::default())
                    .await
                    .err()
                    == Some(BUSY)
                {
                    break;
                }
            }
        });
    }
    snapshot
}
async fn index(State(s): State<Arc<Store>>) -> impl IntoResponse {
    let tvbus = s.tvbus;
    Json(read(s).iter().map(|r| r.info(tvbus)).collect::<Vec<_>>())
}

fn select<'a>(records: &'a [Record], id: Option<&str>) -> Result<&'a [Record], Error> {
    match id {
        None => Ok(records),
        Some(id) => records
            .iter()
            .find(|r| r.id == id)
            .map(std::slice::from_ref)
            .ok_or(MISSING),
    }
}
async fn groups(State(s): State<Arc<Store>>, Path(id): Path<String>) -> Result<Response, Error> {
    let tvbus = s.tvbus;
    let snapshot = read(s);
    let mut seen = HashSet::new();
    let groups = select(&snapshot, Some(&id))?[0]
        .visible(tvbus)
        .map(|c| &c.group)
        .filter(|g| seen.insert(*g))
        .collect::<Vec<_>>();
    Ok(Json(groups).into_response())
}
#[derive(Deserialize)]
struct Filter {
    q: Option<String>,
    group: Option<String>,
}
/// Export options that are not filters.
#[derive(Deserialize)]
struct Links {
    base_url: Option<String>,
}
fn rows(
    records: &[Record],
    id: Option<Path<String>>,
    filter: Filter,
    tvbus: bool,
) -> Result<Vec<&Channel>, Error> {
    let q = lists::fold(filter.q.as_deref().unwrap_or_default());
    let mut seen = HashSet::new();
    Ok(select(records, id.as_ref().map(|p| p.0.as_str()))?
        .iter()
        .flat_map(|r| r.visible(tvbus))
        .filter(|c| filter.group.as_ref().is_none_or(|g| &c.group == g))
        .filter(|c| q.is_empty() || lists::fold(&c.name).contains(&q))
        .filter(|c| id.is_some() || seen.insert((&c.network, &c.id)))
        .collect())
}
async fn channels(
    State(s): State<Arc<Store>>,
    id: Option<Path<String>>,
    Query(filter): Query<Filter>,
) -> Result<Response, Error> {
    let tvbus = s.tvbus;
    let snapshot = read(s);
    Ok(Json(rows(&snapshot, id, filter, tvbus)?).into_response())
}
async fn export(
    State(s): State<Arc<Store>>,
    id: Option<Path<String>>,
    Query(filter): Query<Filter>,
    Query(links): Query<Links>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let base = match links.base_url {
        Some(raw) => base_url::parse(&raw).map_err(bad)?,
        None => host_base(&headers)?,
    };
    let tvbus = s.tvbus;
    let snapshot = read(s);
    Ok((
        [
            (header::CONTENT_TYPE, "audio/x-mpegurl; charset=utf-8"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        lists::playlist(&base, rows(&snapshot, id, filter, tvbus)?),
    )
        .into_response())
}
/// `http://` plus the request's `Host`, the address the player already reached.
fn host_base(headers: &HeaderMap) -> Result<String, Error> {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<Authority>().ok())
        .filter(|a| a.as_str().len() <= 261 && !a.as_str().contains('@'))
        .ok_or(bad("invalid_host"))?;
    Ok(format!("http://{host}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use serde_json::{json, Value};
    use tower::ServiceExt;

    const ID: &str = "0123456789abcdef0123456789abcdef01234567";
    async fn call(app: &Router, method: &str, path: &str, input: Value, status: u16) -> String {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "outpace:6878")
            .header("content-type", "application/json")
            .body(Body::from(input.to_string()))
            .unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        let actual = response.status();
        let text = String::from_utf8(
            to_bytes(response.into_body(), MAX_BYTES)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(actual.as_u16(), status, "{text}");
        text
    }
    #[tokio::test]
    async fn library_round_trip() {
        let dir = crate::test_dir::TestDir::new("lists");
        let file = dir.join("lists.json");
        let app = router(file.clone(), false).await.unwrap();
        let content=format!("#EXTM3U\n#EXTINF:-1 group-title=\"A,B\" tvg-id=\"1\",Á\nacestream://{ID}\n{ID}\nhttps://example.org/unsupported");
        let info = call(
            &app,
            "POST",
            "/lists",
            json!({"name":"A","content":content}),
            200,
        )
        .await;
        let info: Value = serde_json::from_str(&info).unwrap();
        assert_eq!(info["channels"], 2);
        assert_eq!(info["unsupported"], 1);
        let path = format!("/lists/{}", info["id"].as_str().unwrap());
        call(&app, "PATCH", &path, json!({"name":"B"}), 200).await;
        call(&app, "PATCH", &path, json!({"content":"bad"}), 422).await;
        let app = router(file.clone(), false).await.unwrap();
        assert!(call(&app, "GET", "/lists", Value::Null, 200)
            .await
            .contains("\"name\":\"B\""));
        assert_eq!(
            call(&app, "GET", &format!("{path}/groups"), Value::Null, 200).await,
            r#"["A,B",""]"#
        );
        let found = call(&app, "GET", "/channels?q=a&group=A%2CB", Value::Null, 200).await;
        assert!(found.contains("Á"));
        let playlist = call(&app, "GET", "/playlist.m3u", Value::Null, 200).await;
        assert_eq!(playlist,format!("#EXTM3U\n#EXTINF:-1 tvg-id=\"1\" group-title=\"A,B\",Á\nhttp://outpace:6878/streams/ace/{ID}\n"));
        assert_eq!(
            call(
                &app,
                "GET",
                &format!("{path}/playlist.m3u"),
                Value::Null,
                200
            )
            .await
            .lines()
            .count(),
            5
        );
        call(&app, "DELETE", &path, Value::Null, 204).await;
        call(&app, "GET", &format!("{path}/channels"), Value::Null, 404).await;
        assert_eq!(call(&app, "GET", "/lists", Value::Null, 200).await, "[]");
    }

    #[tokio::test]
    async fn denied_refresh_keeps_last_copy_and_redacts_url() {
        let dir = crate::test_dir::TestDir::new("refresh");
        let file = dir.join("lists.json");
        let app = router(file.clone(), false).await.unwrap();
        call(
            &app,
            "POST",
            "/lists",
            json!({"name":"A","content":ID}),
            200,
        )
        .await;
        let mut records: Vec<Record> =
            serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        records[0].url = Some("http://127.0.0.1/?secret".into());
        std::fs::write(&file, serde_json::to_vec(&records).unwrap()).unwrap();
        let app = router(file, false).await.unwrap();
        let path = format!("/lists/{}/refresh", records[0].id);
        let request = Request::post(&path)
            .header(header::HOST, "localhost")
            .header(header::ORIGIN, "https://example.org")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        assert!(call(&app, "GET", "/lists", Value::Null, 200)
            .await
            .contains("\"failed\":false"));
        let error = call(&app, "POST", &path, Value::Null, 422).await;
        assert!(!error.contains("secret"));
        let info = call(&app, "GET", "/lists", Value::Null, 200).await;
        assert!(!info.contains("secret"));
        assert!(info.contains("\"failed\":true"));
        assert!(call(&app, "GET", "/playlist.m3u", Value::Null, 200)
            .await
            .contains(ID));
    }

    #[tokio::test]
    async fn export_links_start_with_the_chosen_base_url() {
        let dir = crate::test_dir::TestDir::new("lists-base-url");
        let app = router(dir.join("lists.json"), false).await.unwrap();
        call(
            &app,
            "POST",
            "/lists",
            json!({"name":"A","content":ID}),
            200,
        )
        .await;
        let at = |path: &str| format!("{path}base_url=https%3A%2F%2Fdash.lan%2Fe%2Fhome%2F");
        let link = format!("\nhttps://dash.lan/e/home/streams/ace/{ID}\n");
        for path in [at("/playlist.m3u?"), at("/playlist.m3u?q=&")] {
            assert!(call(&app, "GET", &path, Value::Null, 200)
                .await
                .contains(&link));
        }
        let error = call(
            &app,
            "GET",
            "/playlist.m3u?base_url=ftp://x",
            Value::Null,
            422,
        )
        .await;
        assert_eq!(error, "invalid_base_url");
    }

    #[test]
    fn refresh_failure_before_and_after_rename() {
        let dir = crate::test_dir::TestDir::new("list-publish");
        let record = Record {
            id: "a".into(),
            name: "A".into(),
            url: Some("https://example.org".into()),
            attempted: 0,
            updated: 0,
            failed: false,
            unsupported: 0,
            channels: vec![Channel::default()],
        };
        let mut store = Store {
            path: dir.join("absent/lists.json"),
            records: RwLock::new(Arc::new(vec![record.clone()])),
            writer: Arc::default(),
            refreshing: Arc::default(),
            tvbus: false,
        };
        let mut replacement = record;
        replacement.channels[0].name = "B".into();
        assert_eq!(
            persist(&store, vec![replacement.clone()], Some(0), |_| Ok(())),
            Err(STORAGE)
        );
        let old = store.snapshot();
        assert!(old[0].failed && !old[0].stale());
        assert_eq!(old[0].channels[0].name, "");
        store.path = dir.join("lists.json");
        assert_eq!(
            persist(&store, vec![replacement], Some(0), |_| Err(
                io::Error::other("sync")
            )),
            Err(STORAGE)
        );
        let disk: Vec<Record> =
            serde_json::from_slice(&std::fs::read(&store.path).unwrap()).unwrap();
        assert_eq!(store.snapshot()[0].channels, disk[0].channels);
        assert_eq!(disk[0].channels[0].name, "B");
    }

    #[tokio::test]
    async fn cached_tvbus_rows_follow_the_current_provider_setting() {
        let dir = crate::test_dir::TestDir::new("lists-tvbus");
        let file = dir.join("lists.json");
        let app = router(file.clone(), true).await.unwrap();
        let content = format!("#EXTM3U\n{ID}\n#EXTINF:-1 group-title=\"B\",B\ntvbus://12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo");
        let info: Value = serde_json::from_str(
            &call(
                &app,
                "POST",
                "/lists",
                json!({"name":"A","content":content}),
                200,
            )
            .await,
        )
        .unwrap();
        assert_eq!(info["channels"], 2);
        let path = format!("/lists/{}", info["id"].as_str().unwrap());
        for enabled in [false, true] {
            let app = router(file.clone(), enabled).await.unwrap();
            let index: Value =
                serde_json::from_str(&call(&app, "GET", "/lists", Value::Null, 200).await).unwrap();
            assert_eq!(index[0]["channels"], if enabled { 2 } else { 1 });
            assert_eq!(
                call(&app, "GET", &format!("{path}/groups"), Value::Null, 200)
                    .await
                    .contains("B"),
                enabled
            );
            for prefix in ["", path.as_str()] {
                for route in ["channels", "playlist.m3u"] {
                    let body =
                        call(&app, "GET", &format!("{prefix}/{route}"), Value::Null, 200).await;
                    assert!(body.contains(ID));
                    assert_eq!(body.contains("tvbus"), enabled);
                }
            }
        }
    }
}
