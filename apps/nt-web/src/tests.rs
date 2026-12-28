use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future as _;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use http_body_util::BodyExt;
use hyper::body::Frame;
use hyper::header::{CONTENT_LENGTH, COOKIE, ETAG, IF_NONE_MATCH, ORIGIN, WWW_AUTHENTICATE};
use nt_api::command::Preallocation;
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use serde_json::Value;
use tokio::sync::oneshot;

use super::*;
use crate::paths::{AuthorizedPath, PathError, authorize_path};
use crate::request::{BODY_READ_TIMEOUT, read_body};
use ntops::{LabelDefinition, MAX_TORRENT_BYTES};

mod preview_fixture {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../nt-ops/tests/fixtures/preview.rs"
    ));
}

const PEER: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const OTHER: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
const LOGIN: &str = "/api/v1/login";
const LOGOUT: &str = "/api/v1/logout";
const INFO: &str = "/api/v1/info";
const VALID: &str = r#"{"username":"alice","password":"s3cret"}"#;
const INVALID: &str = r#"{"username":"alice","password":"wrong"}"#;
const TEST_CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
                        connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'none'; \
                        form-action 'self'";

fn config() -> WebConfig {
    WebConfig {
        credentials: Some(Credentials::new("alice", "s3cret")),
        ..WebConfig::default()
    }
}

fn get(path: &str) -> Request<Full<Bytes>> {
    Request::builder()
        .uri(path)
        .header(HOST, "localhost:9091")
        .body(Full::default())
        .unwrap()
}

fn post<B>(path: &str, body: B) -> Request<B> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(HOST, "localhost:9091")
        .header("X-NT-Request", "1")
        .body(body)
        .unwrap()
}

fn login(body: &'static str) -> Request<Full<Bytes>> {
    post(LOGIN, Full::new(Bytes::from_static(body.as_bytes())))
}

fn basic(user: &str, password: &str) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "Basic {}",
        STANDARD.encode(format!("{user}:{password}"))
    ))
    .unwrap()
}

fn with_cookie<B>(mut req: Request<B>, cookie: &str) -> Request<B> {
    req.headers_mut()
        .insert(COOKIE, HeaderValue::from_str(cookie).unwrap());
    req
}

fn assert_headers(reply: &Reply, cache: &str) {
    assert_eq!(reply.headers()[CONTENT_SECURITY_POLICY], TEST_CSP);
    assert_eq!(reply.headers()[X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(reply.headers()[REFERRER_POLICY], "no-referrer");
    assert_eq!(reply.headers()[CACHE_CONTROL], cache);
    assert!(!reply.headers().contains_key("access-control-allow-origin"));
}

struct AddDefaultsHost {
    root: PathBuf,
    defaults: Mutex<(bool, Preallocation)>,
    incomplete: Mutex<(Option<PathBuf>, bool)>,
    definitions: Mutex<Vec<LabelDefinition>>,
}

impl ApiHost for AddDefaultsHost {
    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, PathError> {
        authorize_path(std::slice::from_ref(&self.root), path)
    }

    fn get_session_settings(&self) -> SessionSettings {
        let (paused, preallocation) = *self.defaults.lock().unwrap();
        let incomplete = self.incomplete.lock().unwrap();
        SessionSettings {
            download_dir: Some(self.root.clone()),
            label_definitions: Some(self.definitions.lock().unwrap().clone()),
            label_definitions_editable: Some(false),
            start_paused: Some(paused),
            preallocation: Some(preallocation),
            incomplete_dir: incomplete.0.clone(),
            incomplete_dir_enabled: Some(incomplete.1),
            allowed_dirs: Some(vec![self.root.clone()]),
            ..SessionSettings::default()
        }
    }

    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionSettingsError>> + Send + '_>> {
        Box::pin(async move {
            let mut defaults = self.defaults.lock().unwrap();
            if let Some(paused) = settings.start_paused {
                defaults.0 = paused;
            }
            if let Some(preallocation) = settings.preallocation {
                defaults.1 = preallocation;
            }
            let mut incomplete = self.incomplete.lock().unwrap();
            if let Some(dir) = settings.incomplete_dir {
                incomplete.0 = Some(dir);
            }
            if let Some(enabled) = settings.incomplete_dir_enabled {
                incomplete.1 = enabled;
            }
            if let Some(definitions) = settings.label_definitions {
                *self.definitions.lock().unwrap() = definitions;
            }
            Ok(())
        })
    }
}

fn web_with_add_defaults(
    root: &Path,
    paused: bool,
    preallocation: Preallocation,
) -> (Web, Arc<Engine>, Arc<AddDefaultsHost>) {
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: root.join("state"),
            settings: EngineSettings {
                // These requests need no sockets or discovery to persist an add.
                proxy: ProxySettings {
                    kind: ProxyKind::Http,
                    host: "127.0.0.1".into(),
                    port: 1,
                    force_proxy: true,
                    ..ProxySettings::default()
                },
                enable_trackers: false,
                worker_threads: Some(2),
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    );
    let host = Arc::new(AddDefaultsHost {
        root: root.to_owned(),
        defaults: Mutex::new((paused, preallocation)),
        incomplete: Mutex::default(),
        definitions: Mutex::default(),
    });
    let web = Web::new(config()).with_api(Arc::clone(&engine), host.clone());
    (web, engine, host)
}

const ADD: &str = "/api/v1/torrents";

#[tokio::test]
async fn renamed_root_native_uploads_preserve_the_mapping() {
    for json_upload in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let root = work.path();
        let (web, engine, _) = web_with_add_defaults(root, true, Preallocation::Sparse);
        let cookie = issued_cookie(&web).await;
        let bytes =
            preview_fixture::files_with_directories("original", 2, "", false, |_| Some("sub"));
        let request = if json_upload {
            json_post(
                ADD,
                json!({
                    "metainfo": STANDARD.encode(&bytes), "savePath": root,
                    "rootName": "Existing folder", "pathMappings": [["sub", "renamed/sub"]], "paused": true
                }),
            )
        } else {
            let query = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("save_path", root.to_str().unwrap())
                .append_pair("root_name", "Existing folder")
                .append_pair("path_mappings", r#"[["sub","renamed/sub"]]"#)
                .append_pair("paused", "true")
                .finish();
            raw_add_query(&query, Full::new(Bytes::from(bytes)))
        };
        let reply = web
            .handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        let added: Value = serde_json::from_slice(&body(reply).await).unwrap();
        let id = serde_json::from_value(added["id"].clone()).unwrap();
        let meta = engine.metainfo(id).await.unwrap().unwrap();
        assert_eq!(meta.name, "original");
        assert_eq!(meta.storage_root_name(), "Existing folder");
        assert!(
            meta.storage_file_path(0)
                .join("/")
                .starts_with("Existing folder/renamed/sub/")
        );
        assert_eq!(
            last_saved_torrent(root)["source"]["path_mappings"],
            json!([["sub", "renamed/sub"]])
        );
        assert_eq!(
            last_saved_torrent(root)["source"]["root_name"],
            "Existing folder"
        );
        assert_eq!(engine.snapshot().torrents[&id].row.name, "Existing folder");
        assert!(!root.join("original").exists());
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn seed_only_native_uploads_share_data_and_report_mode() {
    let dir = tempfile::tempdir().unwrap();
    let (web, engine, _) = web_with_add_defaults(dir.path(), true, Preallocation::Full);
    std::fs::write(dir.path().join("x"), b"x").unwrap();
    let cookie = issued_cookie(&web).await;
    for (source, raw) in [('a', true), ('b', false)] {
        let bytes = format!(
            "d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:000000000000000000006:source1:{source}ee"
        );
        let mut req = if raw {
            let mut query = url::form_urlencoded::Serializer::new(String::new());
            query.append_pair("save_path", dir.path().to_str().unwrap());
            query.append_pair("seed_only", "true");
            let mut req = post(
                &format!("{ADD}?{}", query.finish()),
                Full::new(Bytes::from(bytes)),
            );
            req.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/x-bittorrent"),
            );
            req
        } else {
            let data = serde_json::json!({
                "metainfo": STANDARD.encode(bytes),
                "savePath": dir.path(),
                "seedOnly": true,
                "paused": true,
            });
            let mut req = post(ADD, Full::new(Bytes::from(data.to_string())));
            req.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            req
        };
        req = with_cookie(req, &cookie);
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
    }
    let snapshot = engine.snapshot();
    assert_eq!(snapshot.torrents.len(), 2);
    assert!(
        snapshot
            .torrents
            .values()
            .all(|torrent| torrent.row.seed_only)
    );
    assert_eq!(std::fs::read(dir.path().join("x")).unwrap(), b"x");
    engine.shutdown().await;
}

fn unique_metainfo(suffix: char) -> Bytes {
    Bytes::from(format!(
        "d4:infod6:lengthi1e4:name5:test{suffix}12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee"
    ))
}

fn raw_add<B>(root: &Path, paused: Option<&str>, body: B) -> Request<B> {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("save_path", root.to_str().unwrap());
    if let Some(paused) = paused {
        query.append_pair("paused", paused);
    }
    raw_add_query(&query.finish(), body)
}

fn raw_add_query<B>(query: &str, body: B) -> Request<B> {
    let mut request = post(&format!("{ADD}?{query}"), body);
    request.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-bittorrent"),
    );
    request
}

#[tokio::test]
async fn add_replies_preserve_duplicate_details_and_accept_auto_confirm() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path();
    let (web, engine, _) = web_with_add_defaults(root, true, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let send = |request| async {
        web.handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap()
    };
    let bytes = unique_metainfo('a');
    let raw = || raw_add(root, None, Full::new(bytes.clone()));
    let reply = send(raw()).await;
    assert_eq!(reply.status(), StatusCode::OK);
    let added: Value = serde_json::from_slice(&body(reply).await).unwrap();
    let id = serde_json::from_value(added["id"].clone()).unwrap();
    let meta = engine.metainfo(id).await.unwrap().unwrap();
    let magnet = |hash: &str| {
        json_post(
            "/api/v1/cmd/add_magnet_for_selection",
            json!({"uri": format!("magnet:?xt=urn:btih:{hash}"), "paused": true, "autoConfirm": true}),
        )
    };
    for request in [
        raw(),
        json_post(ADD, json!({"metainfo": STANDARD.encode(&bytes)})),
        magnet(&meta.info_hash.to_string()),
    ] {
        let reply = send(request).await;
        assert_eq!(reply.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            serde_json::from_slice::<Value>(&body(reply).await).unwrap(),
            json!({
                "error": "torrent already added",
                "code": "duplicate",
                "existing_id": added["id"],
            })
        );
    }

    let reply = send(magnet(&format!("{:040x}", 10))).await;
    assert_eq!(reply.status(), StatusCode::OK);
    let pending: Value = serde_json::from_slice(&body(reply).await).unwrap();
    let entry = last_saved_torrent(root);
    assert_eq!(entry["id"], pending["id"]);
    assert_eq!(entry["magnet_selection"], "awaiting");
    assert_eq!(entry["auto_confirm"], true);
    engine.shutdown().await;
}

#[tokio::test]
async fn label_destination_applies_to_all_add_variants() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path();
    let (web, engine, host) = web_with_add_defaults(root, true, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let target = root.join("tv");
    let incomplete = root.join("staging");
    *host.incomplete.lock().unwrap() = (Some(incomplete.clone()), true);
    *host.definitions.lock().unwrap() = vec![LabelDefinition {
        name: "TV".into(),
        download_dir: Some(target.clone()),
    }];
    let send = |request| async {
        web.handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap()
    };
    let magnet_add = |name, hash: u8| {
        json_post(
            &format!("/api/v1/cmd/{name}"),
            json!({"uri": format!("magnet:?xt=urn:btih:{hash:040x}"), "labels": ["tv"], "paused": true}),
        )
    };
    let adds = [
        raw_add_query("labels=tv", Full::new(unique_metainfo('k'))),
        json_post(
            ADD,
            json!({"metainfo": STANDARD.encode(unique_metainfo('l')), "labels": ["tv"]}),
        ),
        magnet_add("add_magnet", 21),
        magnet_add("add_magnet_for_selection", 22),
    ];
    let allowed_root = root.canonicalize().unwrap();
    for (index, request) in adds.into_iter().enumerate() {
        let reply = send(request).await;
        let status = reply.status();
        assert_eq!(status, StatusCode::OK, "{:?}", body(reply).await);
        let entry = last_saved_torrent(root);
        assert_eq!(entry["labels"], json!(["tv"]));
        assert_eq!(entry["save_path"], json!(incomplete));
        assert_eq!(
            entry["save_scope"],
            json!({
                "allowed_root": allowed_root, "resolved_path": allowed_root.join("staging")
            })
        );
        assert_eq!(entry["completion"]["path"], json!(target));
        assert_eq!(
            entry["completion"]["scope"],
            json!({
                "allowed_root": allowed_root, "resolved_path": allowed_root.join("tv")
            })
        );
        if index == 3 {
            let id = serde_json::from_value(entry["id"].clone()).unwrap();
            assert!(engine.snapshot().torrents[&id].row.awaiting_file_selection);
        }
    }

    let manual = root.join("manual");
    let reply = send(json_post(
        ADD,
        json!({
            "metainfo": STANDARD.encode(unique_metainfo('m')), "labels": ["tv"], "savePath": manual
        }),
    ))
    .await;
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(
        last_saved_torrent(root)["completion"]["path"],
        json!(manual)
    );
    for (request, expected) in [
        (
            raw_add_query("labels=tv&save_path=", Full::new(unique_metainfo('n'))),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json_post(
                ADD,
                json!({"metainfo": STANDARD.encode(unique_metainfo('n')), "labels": ["tv"], "savePath": null}),
            ),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(send(request).await.status(), expected);
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn remote_read_only_label_definitions_hide_disallowed_folders_and_ignore_edits() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("allowed");
    let outside = work.path().join("local-only");
    let (web, engine, host) = web_with_add_defaults(&root, true, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let approved = LabelDefinition {
        name: "TV".into(),
        download_dir: Some(root.join("tv")),
    };
    let folderless = LabelDefinition {
        name: "Archive".into(),
        download_dir: None,
    };
    *host.definitions.lock().unwrap() = vec![
        approved.clone(),
        folderless.clone(),
        LabelDefinition {
            name: "Local".into(),
            download_dir: Some(outside.clone()),
        },
    ];
    let command = |name, args| {
        web.handle(
            PEER,
            with_cookie(json_post(&format!("/api/v1/cmd/{name}"), args), &cookie),
        )
    };
    let reply = command("get_session_settings", json!({})).await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let settings: Value = serde_json::from_slice(&body(reply).await).unwrap();
    assert_eq!(settings["label_definitions_editable"], false);
    assert_eq!(settings["label_definitions"], json!([approved, folderless]));
    assert_eq!(
        command(
            "set_session_settings",
            json!({"label_definitions": [], "label_definitions_editable": true})
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
    assert_eq!(host.definitions.lock().unwrap().len(), 3);
    assert_eq!(
        command(
            "add_magnet",
            json!({
                "uri": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
                "labels": ["Local", "TV"],
                "paused": true
            })
        )
        .await
        .unwrap()
        .status(),
        StatusCode::FORBIDDEN
    );
    assert!(!outside.exists());
    engine.shutdown().await;
}

fn json_post(path: &str, args: Value) -> Request<Full<Bytes>> {
    let mut request = post(path, Full::new(Bytes::from(args.to_string())));
    request
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    request
}

fn last_saved_torrent(root: &Path) -> Value {
    let bytes = std::fs::read(root.join("state").join("torrents.json")).unwrap();
    let mut state: Value = serde_json::from_slice(&bytes).unwrap();
    state["torrents"].as_array_mut().unwrap().pop().unwrap()
}

#[tokio::test]
async fn web_adds_inherit_host_defaults_and_keep_explicit_overrides() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path();
    let (web, engine, _) = web_with_add_defaults(root, true, Preallocation::Full);
    let cookie = issued_cookie(&web).await;
    let json_add = |suffix, overrides: Value| {
        let mut args = json!({
            "metainfo": STANDARD.encode(unique_metainfo(suffix)),
            "savePath": root,
            "filePriorities": [["0", "high"]],
        });
        args.as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        json_post(ADD, args)
    };
    let magnet_add = |name, hash: u8, paused, preallocation: Option<&str>| {
        let mut args = json!({
            "uri": format!("magnet:?xt=urn:btih:{hash:040x}"),
            "savePath": root,
            "paused": paused,
        });
        if let Some(preallocation) = preallocation {
            args["preallocation"] = json!(preallocation);
        }
        json_post(&format!("/api/v1/cmd/{name}"), args)
    };
    let cases = [
        (
            "raw inherited",
            raw_add(root, None, Full::new(unique_metainfo('a'))),
            true,
            "full",
        ),
        (
            "raw explicit",
            raw_add(root, Some("false"), Full::new(unique_metainfo('b'))),
            false,
            "full",
        ),
        ("JSON inherited", json_add('c', json!({})), true, "full"),
        (
            "JSON null allocation",
            json_add('d', json!({"preallocation": null})),
            true,
            "full",
        ),
        (
            "JSON explicit",
            json_add('e', json!({"paused": false, "preallocation": "none"})),
            false,
            "none",
        ),
        (
            "magnet inherited",
            magnet_add("add_magnet", 1, true, None),
            true,
            "full",
        ),
        (
            "magnet explicit",
            magnet_add("add_magnet", 2, false, Some("none")),
            false,
            "none",
        ),
        (
            "held inherited",
            magnet_add("add_magnet_for_selection", 3, true, None),
            true,
            "full",
        ),
        (
            "held explicit",
            magnet_add("add_magnet_for_selection", 4, false, Some("none")),
            false,
            "none",
        ),
    ];
    let mut actual = Vec::new();
    let mut expected = Vec::new();
    for (name, request, paused, preallocation) in cases {
        let reply = web
            .handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap();
        let status = reply.status();
        let result: Value = serde_json::from_slice(&body(reply).await).unwrap();
        assert_eq!(status, StatusCode::OK, "{name}: {result}");
        let entry = last_saved_torrent(root);
        if let Some(id) = result.get("id") {
            assert_eq!(entry["id"], *id, "{name}");
        }
        assert_eq!(
            entry["save_scope"]["allowed_root"],
            json!(root.canonicalize().unwrap()),
            "{name}"
        );
        if name.starts_with("JSON") {
            assert_eq!(entry["file_priorities"], json!([["0", "high"]]), "{name}");
        }
        if name.starts_with("held") {
            assert_eq!(entry["magnet_selection"], "awaiting", "{name}");
        }
        actual.push((
            name,
            entry["paused"].clone(),
            entry["preallocation"].clone(),
        ));
        expected.push((name, json!(paused), json!(preallocation)));
    }
    engine.shutdown().await;
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn web_adds_reject_supplied_paused_values_other_than_booleans() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path();
    let (web, engine, _) = web_with_add_defaults(root, true, Preallocation::Full);
    let cookie = issued_cookie(&web).await;
    let raw = raw_add(root, Some("1"), Full::new(unique_metainfo('f')));
    let json = [Value::Null, json!("false"), json!(0)].map(|paused| {
        json_post(
            ADD,
            json!({
                "metainfo": STANDARD.encode(unique_metainfo('f')),
                "savePath": root,
                "paused": paused,
            }),
        )
    });
    let magnet = ["add_magnet", "add_magnet_for_selection"].map(|name| {
        json_post(
            &format!("/api/v1/cmd/{name}"),
            json!({
                "uri": format!("magnet:?xt=urn:btih:{:040x}", 5),
                "savePath": root,
            }),
        )
    });
    for request in [raw].into_iter().chain(json).chain(magnet) {
        let reply = web
            .handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn web_settings_ignore_echoed_add_defaults() {
    let work = tempfile::tempdir().unwrap();
    let (web, engine, host) = web_with_add_defaults(work.path(), false, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let request = json_post(
        "/api/v1/cmd/set_session_settings",
        json!({
            "start_paused": true,
            "preallocation": "full",
        }),
    );
    let reply = web
        .handle(PEER, with_cookie(request, &cookie))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    engine.shutdown().await;
    assert_eq!(
        *host.defaults.lock().unwrap(),
        (false, Preallocation::Sparse)
    );
}

#[tokio::test]
async fn web_incomplete_dir_is_authorized_on_settings_edits_and_adds() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("allowed");
    let outside = work.path().join("outside");
    let incomplete = root.join("incomplete");
    let (web, engine, host) = web_with_add_defaults(&root, true, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let send = |request| async {
        web.handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap()
    };
    let set_folder = |path: &Path| {
        json_post(
            "/api/v1/cmd/set_session_settings",
            json!({"incomplete_dir": path, "incomplete_dir_enabled": true}),
        )
    };
    for (path, status) in [
        (outside.as_path(), StatusCode::FORBIDDEN),
        (Path::new("relative"), StatusCode::BAD_REQUEST),
    ] {
        let reply = send(set_folder(path)).await;
        assert_eq!(reply.status(), status);
        let error: Value = serde_json::from_slice(&body(reply).await).unwrap();
        assert_eq!(error["field"], "incomplete_dir");
    }
    assert_eq!(*host.incomplete.lock().unwrap(), (None, false));
    assert_eq!(
        send(set_folder(&root.join("unused/../incomplete")))
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        *host.incomplete.lock().unwrap(),
        (Some(incomplete.clone()), true)
    );

    let magnet_add = |name, hash: u8, save: &Path| {
        json_post(
            &format!("/api/v1/cmd/{name}"),
            json!({"uri": format!("magnet:?xt=urn:btih:{hash:040x}"), "savePath": save, "paused": true}),
        )
    };
    let canonical_root = root.canonicalize().unwrap();
    let adds = [
        raw_add(&root, None, Full::new(unique_metainfo('i'))),
        json_post(
            ADD,
            json!({"metainfo": STANDARD.encode(unique_metainfo('j')), "savePath": root}),
        ),
        magnet_add("add_magnet", 11, &root),
        magnet_add("add_magnet_for_selection", 12, &root),
    ];
    for request in adds {
        let reply = send(request).await;
        let status = reply.status();
        assert_eq!(status, StatusCode::OK, "{:?}", body(reply).await);
        let entry = last_saved_torrent(&root);
        assert_eq!(entry["save_path"], json!(incomplete));
        assert_eq!(
            entry["save_scope"]["resolved_path"],
            json!(canonical_root.join("incomplete"))
        );
        assert_eq!(entry["completion"]["path"], json!(root));
        assert_eq!(
            entry["completion"]["scope"]["resolved_path"],
            json!(canonical_root)
        );
    }

    assert_eq!(
        send(magnet_add("add_magnet", 13, &incomplete))
            .await
            .status(),
        StatusCode::OK
    );
    assert!(last_saved_torrent(&root).get("completion").is_none());
    // A folder selected locally or whose scope changed must still be checked during add.
    *host.incomplete.lock().unwrap() = (Some(outside.clone()), true);
    assert_eq!(
        send(magnet_add("add_magnet", 14, &root)).await.status(),
        StatusCode::FORBIDDEN
    );
    assert!(!outside.exists());
    engine.shutdown().await;
}

#[tokio::test]
async fn web_save_path_errors_report_status_message_and_field() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("allowed");
    let outside = work.path().join("outside");
    let file = root.join("file");
    let (web, engine, _) = web_with_add_defaults(&root, true, Preallocation::Sparse);
    std::fs::write(&file, "").unwrap();
    let cookie = issued_cookie(&web).await;
    let outside_message = format!(
        "Choose a folder inside one of the allowed download folders. Allowed folders: {}.",
        root.display()
    );
    let cases = [
        (
            PathBuf::from("relative/dir"),
            StatusCode::BAD_REQUEST,
            "Enter an absolute folder path.",
        ),
        (
            outside.clone(),
            StatusCode::FORBIDDEN,
            outside_message.as_str(),
        ),
        (
            file,
            StatusCode::UNPROCESSABLE_ENTITY,
            "The server could not access this folder. Check the path and permissions.",
        ),
        #[cfg(windows)]
        (
            root.join(r"sub\D:invalid"),
            StatusCode::BAD_REQUEST,
            "Choose a folder with a valid path.",
        ),
        #[cfg(unix)]
        {
            std::fs::create_dir(&outside).unwrap();
            let link = root.join("escape");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            (
                link.join("missing"),
                StatusCode::FORBIDDEN,
                outside_message.as_str(),
            )
        },
    ];
    for (path, status, message) in cases {
        for (request, field) in [
            (
                json_post(
                    "/api/v1/cmd/move_storage",
                    json!({"id": "1", "savePath": path}),
                ),
                "save_path",
            ),
            (
                raw_add(&path, None, Full::new(unique_metainfo('a'))),
                "save_path",
            ),
            (
                json_post(
                    ADD,
                    json!({"metainfo": STANDARD.encode(unique_metainfo('a')), "savePath": path}),
                ),
                "save_path",
            ),
            (
                json_post(
                    "/api/v1/cmd/add_magnet",
                    json!({
                        "uri": format!("magnet:?xt=urn:btih:{:040x}", 1), "savePath": path, "paused": true
                    }),
                ),
                "save_path",
            ),
            (
                json_post(
                    "/api/v1/cmd/set_session_settings",
                    json!({"download_dir": path}),
                ),
                "download_dir",
            ),
        ] {
            let endpoint = request.uri().path().to_owned();
            let reply = web
                .handle(PEER, with_cookie(request, &cookie))
                .await
                .unwrap();
            let actual_status = reply.status();
            let error: Value = serde_json::from_slice(&body(reply).await).unwrap();
            assert_eq!(actual_status, status, "{endpoint} {path:?}: {error}");
            assert_eq!(
                error,
                json!({"error": message, "field": field}),
                "{endpoint} {path:?}"
            );
        }
    }
    assert!(!outside.join("missing").exists());
    engine.shutdown().await;
}

#[derive(Debug)]
struct DeferredUpload {
    first_poll: Option<oneshot::Sender<()>>,
    last_frame: Option<oneshot::Receiver<Bytes>>,
}

impl Body for DeferredUpload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(signal) = self.first_poll.take() {
            signal.send(()).unwrap();
        }
        let Some(frame) = &mut self.last_frame else {
            return Poll::Ready(None);
        };
        let bytes = std::task::ready!(Pin::new(frame).poll(cx)).unwrap();
        self.last_frame = None;
        Poll::Ready(Some(Ok(Frame::data(bytes))))
    }
}

#[tokio::test]
async fn raw_upload_reads_host_defaults_after_body_arrives() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path();
    let (web, engine, host) = web_with_add_defaults(root, false, Preallocation::Sparse);
    let cookie = issued_cookie(&web).await;
    let (first_poll, polled) = oneshot::channel();
    let (release_frame, last_frame) = oneshot::channel();
    let upload = raw_add_query(
        "labels=TV",
        DeferredUpload {
            first_poll: Some(first_poll),
            last_frame: Some(last_frame),
        },
    );
    let (reply, ()) = tokio::join!(web.handle(PEER, with_cookie(upload, &cookie)), async {
        polled.await.unwrap();
        *host.defaults.lock().unwrap() = (true, Preallocation::Full);
        *host.definitions.lock().unwrap() = vec![LabelDefinition {
            name: "TV".into(),
            download_dir: Some(root.join("late")),
        }];
        release_frame.send(unique_metainfo('g')).unwrap();
    });
    assert_eq!(reply.unwrap().status(), StatusCode::OK);
    let entry = last_saved_torrent(root);
    assert_eq!(entry["save_path"], json!(root.join("late")));
    engine.shutdown().await;
    assert_eq!(
        (entry["paused"].clone(), entry["preallocation"].clone()),
        (json!(true), json!("full"))
    );
}

const FETCH_TORRENT_URL: &str = "/api/v1/cmd/fetch_torrent_url";

#[tokio::test]
async fn fetch_torrent_url_requires_auth_and_csrf() {
    let web = Web::new(config());
    let request = || {
        json_post(
            FETCH_TORRENT_URL,
            json!({"url": "https://example.com/a.torrent"}),
        )
    };
    assert_eq!(
        web.handle(PEER, request()).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    let cookie = issued_cookie(&web).await;
    let mut missing_header = with_cookie(request(), &cookie);
    missing_header.headers_mut().remove("X-NT-Request");
    let mut foreign_origin = with_cookie(request(), &cookie);
    foreign_origin
        .headers_mut()
        .insert(ORIGIN, HeaderValue::from_static("https://example.com"));
    for request in [missing_header, foreign_origin] {
        assert_eq!(
            web.handle(PEER, request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let reply = web
        .handle(PEER, with_cookie(get(FETCH_TORRENT_URL), &cookie))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.headers()[ALLOW], "POST");
}

#[tokio::test]
async fn fetch_torrent_url_routes_validated_torrents_and_magnets() {
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let serve = tokio::spawn(async move {
        for _ in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(|request: Request<_>| async move {
                        let reply = match request.uri().path() {
                            "/torrent" => {
                                assert_eq!(request.headers()[COOKIE], "upstream=session");
                                Response::new(Full::new(unique_metainfo('a')))
                            }
                            "/redirect" => Response::builder()
                                .status(StatusCode::FOUND)
                                .header(hyper::header::LOCATION, MAGNET)
                                .body(Full::default())
                                .unwrap(),
                            "/missing" => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::default())
                                .unwrap(),
                            _ => panic!("unexpected upstream request"),
                        };
                        Ok::<_, Infallible>(reply)
                    }),
                )
                .await
                .unwrap();
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: dir.path().join("state"),
            settings: EngineSettings {
                metainfo_url_allow_local: true,
                listen_port: 0,
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    );
    let host = Arc::new(AddDefaultsHost {
        root: dir.path().to_path_buf(),
        defaults: Mutex::new((false, Preallocation::Sparse)),
        incomplete: Mutex::default(),
        definitions: Mutex::default(),
    });
    let web = Web::new(config()).with_api(Arc::clone(&engine), host);
    let cookie = issued_cookie(&web).await;
    let call = |path, args| web.handle(PEER, with_cookie(json_post(path, args), &cookie));
    let invalid = call(FETCH_TORRENT_URL, json!({"url": "file:///test.torrent"}))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let error: Value = serde_json::from_slice(&body(invalid).await).unwrap();
    assert_eq!(error["error"], "Torrent URL must use HTTP or HTTPS.");
    let update = call(
        "/api/v1/cmd/set_session_settings",
        json!({"metainfo_url_allow_local": false}),
    )
    .await
    .unwrap();
    assert_eq!(update.status(), StatusCode::BAD_REQUEST);

    for (args, expected) in [
        (
            json!({"url": format!("{origin}/torrent"), "cookie": "upstream=session"}),
            json!({
                "kind": "torrent", "name": "testa", "metainfo": STANDARD.encode(unique_metainfo('a'))
            }),
        ),
        (
            json!({"url": format!("{origin}/redirect")}),
            json!({"kind": "magnet", "uri": MAGNET}),
        ),
    ] {
        let reply = tokio::time::timeout(Duration::from_secs(5), call(FETCH_TORRENT_URL, args))
            .await
            .unwrap()
            .unwrap();
        let status = reply.status();
        let body: Value = serde_json::from_slice(&body(reply).await).unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, expected);
    }
    let failed = call(
        FETCH_TORRENT_URL,
        json!({"url": format!("{origin}/missing")}),
    )
    .await
    .unwrap();
    assert_eq!(failed.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let error: Value = serde_json::from_slice(&body(failed).await).unwrap();
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .starts_with("Could not download the torrent: ")
    );
    serve.await.unwrap();
    assert!(engine.snapshot().torrents.is_empty());
    engine.shutdown().await;
}

#[tokio::test]
async fn torrent_preview_validates_uploads_without_needing_a_running_engine() {
    const PREVIEW: &str = "/api/v1/torrents/preview";
    let web = Web::new(config());
    let request = |bytes| {
        let mut req = post(PREVIEW, Full::new(Bytes::from_static(bytes)));
        req.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-bittorrent"),
        );
        req
    };
    let denied = web.handle(PEER, request(b"invalid")).await.unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let cookie = issued_cookie(&web).await;
    let mut missing_csrf = with_cookie(request(b"invalid"), &cookie);
    missing_csrf.headers_mut().remove("X-NT-Request");
    assert_eq!(
        web.handle(PEER, missing_csrf).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );

    let metainfo = b"d4:infod5:filesld6:lengthi2e4:pathl5:a.txteed4:attr1:p6:lengthi1e4:pathl4:.pad1:1eed6:lengthi4e4:pathl3:sub5:b.txteee4:name4:pack12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
    let reply = web
        .handle(PEER, with_cookie(request(metainfo), &cookie))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let value: Value = serde_json::from_slice(&body(reply).await).unwrap();
    assert_eq!(value["name"], "pack");
    assert_eq!(value["total_size"], 6);
    assert_eq!(value["info_hash"].as_str().unwrap().len(), 40);
    assert_eq!(
        value["files"],
        serde_json::json!([
            {"index": "0", "path": ["pack", "a.txt"], "size": 2},
            {"index": "2", "path": ["pack", "sub", "b.txt"], "size": 4}
        ])
    );

    let paged = |query: &str, bytes: Bytes| {
        let mut req = post(&format!("{PREVIEW}{query}"), Full::new(bytes));
        req.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-bittorrent"),
        );
        with_cookie(req, &cookie)
    };
    let root = "r".repeat(255);
    let many = Bytes::from(preview_fixture::many_files(&root, 10_000, "", true));
    let legacy = web.handle(PEER, paged("", many.clone())).await.unwrap();
    assert_eq!(legacy.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        std::str::from_utf8(&body(legacy).await)
            .unwrap()
            .contains("Paged preview required")
    );
    // The row count fits, but repeating the root alongside long paths exhausts the
    // conservative JSON allowance. The root-relative version fits in one page.
    let long = Bytes::from(preview_fixture::many_files(
        &root,
        120,
        &"x".repeat(120),
        false,
    ));
    let legacy = web.handle(PEER, paged("", long.clone())).await.unwrap();
    assert_eq!(legacy.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let compact = web.handle(PEER, paged("?paged=1", long)).await.unwrap();
    assert_eq!(compact.status(), StatusCode::OK);
    let compact: Value = serde_json::from_slice(&body(compact).await).unwrap();
    assert_eq!(compact["files"].as_array().unwrap().len(), 120);
    assert!(compact["next_cursor"].is_null());

    let first = web
        .handle(PEER, paged("?paged=1", many.clone()))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let bytes = body(first).await;
    assert!(bytes.len() <= ntops::MAX_PREVIEW_BYTES);
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap().matches(&root).count(),
        1
    );
    let first: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(first["files_total"], 10_000);
    assert_eq!(first["files"].as_array().unwrap().len(), 120);
    assert_eq!(
        first["files"][0],
        serde_json::json!({"index": "1", "path": ["file-0"], "size": 0})
    );
    let cursor = first["next_cursor"].as_str().unwrap();
    let hash = first["info_hash"].as_str().unwrap();
    let next = web
        .handle(
            PEER,
            paged(
                &format!("?paged=1&cursor={cursor}&info_hash={hash}"),
                many.clone(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(next.status(), StatusCode::OK);
    let bytes = body(next).await;
    assert!(bytes.len() <= ntops::MAX_PREVIEW_BYTES);
    let next: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(next["files"][0]["index"], cursor);
    assert_eq!(next["files"][0]["path"], serde_json::json!(["file-120"]));
    for cursor in ["-1", "%2B1", "oops", "999999", "18446744073709551616"] {
        let reply = web
            .handle(
                PEER,
                paged(
                    &format!("?paged=1&cursor={cursor}&info_hash={hash}"),
                    many.clone(),
                ),
            )
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            std::str::from_utf8(&body(reply).await)
                .unwrap()
                .contains("Invalid preview cursor")
        );
    }
    let missing_hash = web
        .handle(PEER, paged("?paged=1&cursor=1", many))
        .await
        .unwrap();
    assert_eq!(missing_hash.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut wrong_type = with_cookie(request(metainfo), &cookie);
    wrong_type
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    assert_eq!(
        web.handle(PEER, wrong_type).await.unwrap().status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );

    let invalid = web
        .handle(PEER, with_cookie(request(b"invalid"), &cookie))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut oversized = with_cookie(request(b""), &cookie);
    oversized
        .headers_mut()
        .insert(CONTENT_LENGTH, (MAX_TORRENT_BYTES + 1).into());
    assert_eq!(
        web.handle(PEER, oversized).await.unwrap().status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

#[tokio::test]
async fn paged_choices_submit_unopened_files_for_upload_and_held_magnet() {
    paginated_selection_routes(false).await;
    paginated_selection_routes(true).await;
}

#[tokio::test]
async fn file_browser_commands_round_trip() {
    use nt_api::command::{Command, CommandOutcome, MetainfoSource};

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: dir.path().join("state"),
            settings: EngineSettings {
                listen_port: 0,
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                proxy: ProxySettings {
                    kind: ProxyKind::Socks5,
                    host: "127.0.0.1".into(),
                    port: 1,
                    force_proxy: true,
                    ..Default::default()
                },
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    );
    let bytes = preview_fixture::files_with_directories("browse", 121, "", false, |_| Some("a"));
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes),
            save_path: dir.path().join("downloads"),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent ID")
    };
    let host = Arc::new(AddDefaultsHost {
        root: dir.path().into(),
        defaults: Mutex::new((true, Preallocation::Sparse)),
        incomplete: Mutex::default(),
        definitions: Mutex::default(),
    });
    let web = Web::new(config()).with_api(Arc::clone(&engine), host);
    let cookie = issued_cookie(&web).await;
    let request = |name, args: Value| {
        let mut req = post(
            &format!("/api/v1/cmd/{name}"),
            Full::new(Bytes::from(args.to_string())),
        );
        req.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        req
    };
    let send = async |name, args| {
        web.handle(PEER, with_cookie(request(name, args), &cookie))
            .await
            .unwrap()
    };
    let read = async |reply: Reply| -> Value {
        assert_eq!(reply.status(), StatusCode::OK);
        serde_json::from_slice(&body(reply).await).unwrap()
    };
    let root = read(send("get_file_children", json!({"id": id})).await).await;
    assert_eq!(root["path"], json!([]));
    let hash = root["infoHash"].as_str().unwrap();
    let folder = json!({"index": "0", "folderDepth": 1});
    assert_eq!(
        root["entries"][0],
        json!({
            "kind": "folder", "name": "a", "index": "0", "folderDepth": 1, "files": 121, "size": 103,
        })
    );
    let page = read(
        send(
            "get_file_children",
            json!({"id": id, "infoHash": hash, "folder": folder}),
        )
        .await,
    )
    .await;
    assert_eq!(page["entries"].as_array().unwrap().len(), 100);
    assert_eq!(page["nextCursor"], 100);
    let edit = json!({"id": id, "infoHash": hash, "folder": folder, "priority": "skip"});
    let name = "set_folder_priority";
    assert_eq!(
        web.handle(PEER, request(name, edit.clone()))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let mut no_csrf = with_cookie(request(name, edit.clone()), &cookie);
    no_csrf.headers_mut().remove("X-NT-Request");
    assert_eq!(
        web.handle(PEER, no_csrf).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(read(send(name, edit).await).await, Value::Null);

    let status = read(
        send(
            "get_file_status",
            json!({"id": id, "infoHash": hash, "indices": ["119", "120"]}),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        json!({"files": [
            {"index": "119", "downloaded": 0, "progress": 1_000_000, "priority": "skip"},
            {"index": "120", "downloaded": 0, "progress": 0, "priority": "skip"},
        ]})
    );
    for (name, args) in [
        ("get_file_children", json!({"id": id, "infoHash": "wrong"})),
        (
            "get_file_status",
            json!({"id": id, "infoHash": hash, "indices": vec!["0"; 1_001]}),
        ),
    ] {
        let reply = send(name, args).await;
        assert_eq!(reply.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let err: Value = serde_json::from_slice(&body(reply).await).unwrap();
        assert_eq!(err["code"], "invalid_input");
    }
    let too_large = send(
        "get_file_children",
        json!({"id": id, "infoHash": "a".repeat(1024 * 1024)}),
    )
    .await;
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        send(
            "open_file",
            json!({"id": id, "index": "119", "confirmed": false})
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    engine.shutdown().await;
}

async fn paginated_selection_routes(use_folders: bool) {
    use nt_api::command::{Command, CommandOutcome, DetailParts, FilePriority};
    use nt_api::{FileIndex, TorrentId};
    use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: state.clone(),
            settings: EngineSettings {
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                worker_threads: Some(2),
                proxy: ProxySettings {
                    kind: ProxyKind::Socks5,
                    host: Ipv4Addr::LOCALHOST.to_string(),
                    port: 1,
                    force_proxy: true,
                    ..ProxySettings::default()
                },
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    );
    let host = Arc::new(AddDefaultsHost {
        root: dir.path().into(),
        defaults: Mutex::new((true, Preallocation::Full)),
        incomplete: Mutex::default(),
        definitions: Mutex::default(),
    });
    let web = Web::new(config()).with_api(Arc::clone(&engine), host);
    let cookie = issued_cookie(&web).await;
    let send = |uri: &str, ty: &'static str, bytes| {
        let mut req = with_cookie(post(uri, Full::new(bytes)), &cookie);
        req.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(ty));
        web.handle(PEER, req)
    };
    let json = |uri: &str, value: Value| {
        send(
            uri,
            "application/json",
            Bytes::from(serde_json::to_vec(&value).unwrap()),
        )
    };
    let assert_priorities = async |id, wanted: Vec<_>| {
        let detail = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let detail = engine
                    .command(Command::GetTorrentDetail {
                        id,
                        include: DetailParts {
                            files: true,
                            ..Default::default()
                        },
                    })
                    .await
                    .unwrap();
                let CommandOutcome::TorrentDetail(detail) = detail else {
                    panic!("expected torrent detail");
                };
                // A confirmed magnet can publish paths while its initial priorities
                // still await the storage binding. Wait for the selection to be visible.
                if detail
                    .files
                    .iter()
                    .any(|file| file.priority != FilePriority::Normal)
                {
                    break detail;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("selected file table becomes available");
        assert_eq!(detail.files.len(), 121);
        let selected: Vec<_> = detail
            .files
            .into_iter()
            .filter(|file| file.priority != FilePriority::Skip)
            .map(|file| (file.index, file.priority))
            .collect();
        assert_eq!(
            selected,
            wanted
                .into_iter()
                .map(|index| (index, FilePriority::High))
                .collect::<Vec<_>>()
        );
    };

    for (upload, long) in [(true, false), (false, false), (false, true)] {
        if use_folders && long {
            continue;
        }
        let root = if long {
            "r".repeat(255)
        } else {
            format!("selection-{upload}")
        };
        let suffix = if long { "x".repeat(120) } else { String::new() };
        let bytes = Bytes::from(preview_fixture::files_with_directories(
            &root,
            121,
            &suffix,
            true,
            |index| match (use_folders, index) {
                (true, 0 | 120) => Some("pack"),
                (true, _) => Some("pack-other"),
                _ => None,
            },
        ));
        let reply = send(
            "/api/v1/torrents/preview?paged=1",
            "application/x-bittorrent",
            bytes.clone(),
        )
        .await
        .unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        let page: Value = serde_json::from_slice(&body(reply).await).unwrap();
        let hash = page["info_hash"].as_str().unwrap();
        let wanted = page["next_cursor"].as_str().unwrap();
        let wanted_index = FileIndex(wanted.parse().unwrap());
        let target = dir.path().join(match (upload, long) {
            (true, _) => "upload",
            (false, true) => "held-long",
            (false, false) => "held",
        });
        let (key, selection, selected) = if use_folders {
            let first = page["files"][0]["index"].as_str().unwrap();
            (
                "selectionRules",
                serde_json::json!({
                    "infoHash": hash, "defaultWanted": false,
                    "edits": [{ "index": first, "folderDepth": 1, "wanted": true, "priority": "high" }],
                }),
                vec![FileIndex(first.parse().unwrap()), wanted_index],
            )
        } else {
            (
                "skipDefault",
                serde_json::json!({ "infoHash": hash, "exceptions": [[wanted, "high"]] }),
                vec![wanted_index],
            )
        };
        if upload {
            if use_folders {
                let summary = json(
                    "/api/v1/torrents/preview/selection",
                    serde_json::json!({ "metainfo": STANDARD.encode(&bytes), "rules": selection,
                        "folder": { "index": wanted, "folderDepth": 1 } }),
                )
                .await
                .unwrap();
                assert_eq!(summary.status(), StatusCode::OK);
                let summary: Value = serde_json::from_slice(&body(summary).await).unwrap();
                assert_eq!(
                    summary,
                    serde_json::json!({ "selected": 2, "size": 1,
                    "folder": { "selected": 2, "count": 2 } })
                );
            }
            let mismatch = json(
                "/api/v1/torrents",
                serde_json::json!({
                    "metainfo": STANDARD.encode(&bytes),
                    "savePath": target,
                    "filePriorities": [],
                    "previewInfoHash": "0000000000000000000000000000000000000000",
                }),
            )
            .await
            .unwrap();
            assert_eq!(mismatch.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(
                std::str::from_utf8(&body(mismatch).await)
                    .unwrap()
                    .contains("metadata changed")
            );
            assert!(!target.exists());
            let reply = json(
                "/api/v1/torrents",
                serde_json::json!({
                    "metainfo": STANDARD.encode(bytes),
                    "savePath": target,
                    "previewInfoHash": hash,
                    (key): selection,
                }),
            )
            .await
            .unwrap();
            assert_eq!(reply.status(), StatusCode::OK);
            let added: Value = serde_json::from_slice(&body(reply).await).unwrap();
            let id: TorrentId = serde_json::from_value(added["id"].clone()).unwrap();
            let entry = last_saved_torrent(dir.path());
            assert_eq!(entry["id"], added["id"]);
            assert_eq!(
                (&entry["paused"], &entry["preallocation"]),
                (&json!(true), &json!("full"))
            );
            assert_priorities(id, selected).await;
        } else {
            let resume = state.join("resume");
            std::fs::create_dir_all(&resume).unwrap();
            // The fixture's only top-level key is info.
            std::fs::write(
                resume.join(format!("{hash}.info")),
                &bytes[7..bytes.len() - 1],
            )
            .unwrap();
            let reply = json(
                "/api/v1/cmd/add_magnet_for_selection",
                serde_json::json!({
                    "uri": format!("magnet:?xt=urn:btih:{hash}&so=1"),
                    "savePath": target, "paused": true,
                }),
            )
            .await
            .unwrap();
            assert_eq!(reply.status(), StatusCode::OK);
            let added: Value = serde_json::from_slice(&body(reply).await).unwrap();
            let id: TorrentId = serde_json::from_value(added["id"].clone()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while engine.held_magnet_metainfo(id).await.unwrap().is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            if !use_folders {
                // Wait for the engine entry to publish metadata, as the detail pane does.
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while !engine.detail_summary(id).await.unwrap().has_metadata {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                let detail = json(
                    "/api/v1/cmd/get_detail",
                    serde_json::json!({ "id": id, "general": false, "parts": { "files": true } }),
                )
                .await
                .unwrap();
                assert_eq!(detail.status(), StatusCode::OK);
                let detail: Value = serde_json::from_slice(&body(detail).await).unwrap();
                assert_eq!(detail["files_total"], 121);
                let files = detail["parts"]["files"].as_array().unwrap();
                assert_eq!(files.len() < ntops::MAX_PREVIEW_ROWS, long);
                assert!(files.len() <= ntops::MAX_PREVIEW_ROWS);
                assert!(serde_json::to_vec(files).unwrap().len() <= ntops::MAX_PREVIEW_BYTES);
                assert_eq!(files[0]["path"], format!("{root}/file-0{suffix}"));
            }
            let path = "/api/v1/cmd/get_magnet_files";
            let legacy = json(path, serde_json::json!({ "id": id })).await.unwrap();
            assert_eq!(legacy.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let first = json(path, serde_json::json!({ "id": id, "page": {} }))
                .await
                .unwrap();
            assert_eq!(first.status(), StatusCode::OK);
            let first: Value = serde_json::from_slice(&body(first).await).unwrap();
            assert_eq!(first, page);
            if use_folders {
                let summary = json(
                    "/api/v1/cmd/magnet_selection_summary",
                    serde_json::json!({ "id": id, "rules": selection,
                        "folder": { "index": wanted, "folderDepth": 1 } }),
                )
                .await
                .unwrap();
                assert_eq!(summary.status(), StatusCode::OK);
                let summary: Value = serde_json::from_slice(&body(summary).await).unwrap();
                assert_eq!(
                    summary,
                    serde_json::json!({ "selected": 2, "size": 1,
                    "folder": { "selected": 2, "count": 2 } })
                );
            }
            let next_args = serde_json::json!({
                "id": id, "page": { "cursor": wanted, "infoHash": hash },
            });
            if !use_folders {
                let next = json(path, next_args.clone()).await.unwrap();
                assert_eq!(next.status(), StatusCode::OK);
                let next: Value = serde_json::from_slice(&body(next).await).unwrap();
                assert_eq!(next["files"].as_array().unwrap().len(), 1);
                assert_eq!(next["files"][0]["index"], wanted);
            }
            assert!(!target.exists());
            let confirm = json(
                "/api/v1/cmd/confirm_file_selection",
                serde_json::json!({
                    "id": id, "paused": true, "files": [], (key): selection,
                }),
            )
            .await
            .unwrap();
            assert_eq!(confirm.status(), StatusCode::OK);
            assert_priorities(id, selected).await;
            let resolved = json(path, next_args).await.unwrap();
            assert_eq!(resolved.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(
                std::str::from_utf8(&body(resolved).await)
                    .unwrap()
                    .contains("file selection")
            );
        }
    }
    engine.shutdown().await;
}

async fn body(reply: Reply) -> Bytes {
    reply.into_body().collect().await.unwrap().to_bytes()
}

async fn read_info(web: &Web, request: Request<Full<Bytes>>) -> Value {
    let reply = web.handle(PEER, request).await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_headers(&reply, "no-store");
    assert_eq!(
        reply.headers()[CONTENT_TYPE],
        "application/json; charset=utf-8"
    );
    serde_json::from_slice(&body(reply).await).unwrap()
}

async fn issued_cookie(web: &Web) -> String {
    let reply = web.handle(PEER, login(VALID)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::NO_CONTENT);
    reply.headers()[SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn static_assets_and_conditional_requests() {
    let web = Web::new(config());
    for (path, mime, content) in [
        (
            "/",
            "text/html; charset=utf-8",
            include_bytes!("../../../ui/index.html").as_slice(),
        ),
        (
            "/login",
            "text/html; charset=utf-8",
            include_bytes!("../../../ui/login.html").as_slice(),
        ),
        (
            "/style.css",
            "text/css; charset=utf-8",
            include_bytes!("../../../ui/style.css").as_slice(),
        ),
        (
            "/login.js",
            "text/javascript; charset=utf-8",
            include_bytes!("../../../ui/login.js").as_slice(),
        ),
        (
            "/suspicious-files.js",
            "text/javascript; charset=utf-8",
            include_bytes!("../../../ui/suspicious-files.js").as_slice(),
        ),
        (
            "/favicon.ico",
            "image/png",
            include_bytes!("../../nertorrent-desktop/icons/32x32.png").as_slice(),
        ),
    ] {
        assert!(Web::owns_path(path));
        let reply = web.handle(PEER, get(path)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert_headers(&reply, "no-cache");
        assert_eq!(reply.headers()[CONTENT_TYPE], mime);
        let etag = reply.headers()[ETAG].clone();
        assert_eq!(body(reply).await, content);
        for tag in [
            etag.to_str().unwrap().to_owned(),
            format!("\"other\", W/{}", etag.to_str().unwrap()),
            "*".to_owned(),
        ] {
            let mut req = get(path);
            req.headers_mut()
                .insert(IF_NONE_MATCH, HeaderValue::from_str(&tag).unwrap());
            let reply = web.handle(PEER, req).await.unwrap();
            assert_eq!(reply.status(), StatusCode::NOT_MODIFIED);
            assert_headers(&reply, "no-cache");
            assert_eq!(reply.headers()[ETAG], etag);
            assert!(body(reply).await.is_empty());
        }
        let mut req = get(path);
        req.headers_mut()
            .insert(IF_NONE_MATCH, HeaderValue::from_static("\"stale\""));
        assert_eq!(
            web.handle(PEER, req).await.unwrap().status(),
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn routes_leave_unowned_paths_to_the_caller() {
    let web = Web::new(WebConfig::default());
    for path in [
        "/transmission/rpc",
        "/api/v1/unknown",
        "/missing",
        "/tests/csp.test.mjs",
        "/%2e%2e/Cargo.toml",
    ] {
        assert!(!Web::owns_path(path));
        assert!(web.handle(PEER, get(path)).await.is_none(), "{path}");
        assert!(
            web.handle(PEER, post(path, Full::<Bytes>::default()))
                .await
                .is_none(),
            "{path}"
        );
    }
    let reply = web
        .handle(PEER, post(INFO, Full::<Bytes>::default()))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.headers()[ALLOW], "GET");
    assert_headers(&reply, "no-store");
}

#[tokio::test]
async fn info_and_auth_helper_accept_cookie_or_basic() {
    let web = Web::new(config());
    assert_eq!(
        read_info(&web, get(INFO)).await,
        json!({
            "version": env!("CARGO_PKG_VERSION"), "platform": std::env::consts::OS,
            "caps": { "nativeDialogs": false, "reveal": false, "createTorrent": false, "appSettings": false, "localPaths": false },
            "auth_required": true, "logged_in": false, "update": null,
        })
    );
    let mut req = with_cookie(get(INFO), "nt_session=invalid");
    req.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert!(web.is_authenticated(PEER, req.headers()).await);
    assert_eq!(read_info(&web, req).await["logged_in"], true);

    let cookie = issued_cookie(&web).await;
    let mut req = with_cookie(get(INFO), &format!("other=1; {cookie}; another=2"));
    req.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "wrong"));
    assert!(web.is_authenticated(PEER, req.headers()).await);
    assert_eq!(read_info(&web, req).await["logged_in"], true);
    let wrong_name = with_cookie(get(INFO), &format!("other_{cookie}"));
    assert!(!web.is_authenticated(PEER, wrong_name.headers()).await);
    let restarted = Web::new(config());
    assert!(
        !restarted
            .is_authenticated(PEER, with_cookie(get(INFO), &cookie).headers())
            .await
    );
}

#[tokio::test]
async fn info_only_serves_release_metadata_to_authenticated_clients() {
    let (updates, receiver) = watch::channel(None);
    let web = Web::new(config()).with_release_updates(Some(receiver));
    let cookie = issued_cookie(&web).await;
    assert!(read_info(&web, with_cookie(get(INFO), &cookie)).await["update"].is_null());
    updates.send_replace(Some(AvailableUpdate {
        version: "1.2.3".into(),
        url: "https://github.com/example/project/releases/tag/v1.2.3".into(),
    }));
    assert!(read_info(&web, get(INFO)).await["update"].is_null());
    assert_eq!(
        read_info(&web, with_cookie(get(INFO), &cookie)).await["update"],
        json!({"version": "1.2.3", "url": "https://github.com/example/project/releases/tag/v1.2.3"})
    );
}

#[tokio::test]
async fn hashed_credentials_work_for_basic_auth_and_cookie_login() {
    let hash = tokio::task::spawn_blocking(|| auth::PasswordHash::new("s3cret"))
        .await
        .unwrap()
        .unwrap();
    let web = Web::new(WebConfig {
        credentials: Some(Credentials::from_hash("alice", hash)),
        ..WebConfig::default()
    });
    let mut request = get(INFO);
    request
        .headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert_eq!(read_info(&web, request).await["logged_in"], true);
    assert_eq!(
        web.handle(PEER, login(INVALID)).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let cookie = issued_cookie(&web).await;
    assert_eq!(
        read_info(&web, with_cookie(get(INFO), &cookie)).await["logged_in"],
        true
    );
}

#[tokio::test]
async fn login_cookies_and_logout() {
    for secure_cookie in [false, true] {
        let web = Web::new(WebConfig {
            secure_cookie,
            ..config()
        });
        let mut req = login(VALID);
        req.headers_mut()
            .insert(ORIGIN, HeaderValue::from_static("https://localhost:9091"));
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::NO_CONTENT);
        assert_headers(&reply, "no-store");
        assert!(reply.headers()[SET_COOKIE].is_sensitive());
        let cookie = reply.headers()[SET_COOKIE].to_str().unwrap();
        let (pair, attrs) = cookie.split_once(';').unwrap();
        let token = pair.strip_prefix("nt_session=").unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(token).unwrap().len(), 32);
        let secure = if secure_cookie { "; Secure" } else { "" };
        assert_eq!(attrs, format!(" HttpOnly; SameSite=Strict; Path=/{secure}"));
        let pair = pair.to_owned();
        assert!(body(reply).await.is_empty());
        let other = issued_cookie(&web).await;
        assert_ne!(pair, other);

        let logout = || with_cookie(post(LOGOUT, Full::<Bytes>::default()), &pair);
        let mut invalid = logout();
        invalid.headers_mut().remove("x-nt-request");
        let reply = web.handle(PEER, invalid).await.unwrap();
        assert_eq!(reply.status(), StatusCode::FORBIDDEN);
        assert!(
            web.is_authenticated(PEER, with_cookie(get(INFO), &pair).headers())
                .await
        );

        let reply = web.handle(PEER, logout()).await.unwrap();
        assert_eq!(reply.status(), StatusCode::NO_CONTENT);
        assert_headers(&reply, "no-store");
        assert_eq!(
            reply.headers()[SET_COOKIE],
            format!("nt_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0{secure}")
        );
        assert!(body(reply).await.is_empty());
        assert!(
            !web.is_authenticated(PEER, with_cookie(get(INFO), &pair).headers())
                .await
        );
        assert!(
            web.is_authenticated(PEER, with_cookie(get(INFO), &other).headers())
                .await
        );
        assert_eq!(
            web.handle(PEER, logout()).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }
}

#[tokio::test(start_paused = true)]
async fn oldest_created_session_is_evicted_even_with_equal_times() {
    let web = Web::new(config());
    let mut cookies = Vec::new();
    for _ in 0..64 {
        cookies.push(issued_cookie(&web).await);
    }
    let valid = |cookie: &str| {
        let request = with_cookie(get(INFO), cookie);
        let web = &web;
        async move { web.is_authenticated(PEER, request.headers()).await }
    };
    assert!(valid(&cookies[0]).await);
    let last = issued_cookie(&web).await;
    assert!(!valid(&cookies[0]).await);
    for cookie in &cookies[1..] {
        assert!(valid(cookie).await);
    }
    assert!(valid(&last).await);
}

#[tokio::test(start_paused = true)]
async fn session_use_refreshes_the_configured_idle_deadline() {
    let day = Duration::from_secs(86_400);
    assert_eq!(WebConfig::default().session_idle_days, 7);
    let web = Web::new(WebConfig {
        session_idle_days: 2,
        ..config()
    });
    let unused = issued_cookie(&web).await;
    let cookie = issued_cookie(&web).await;
    let req = |cookie| with_cookie(get(INFO), cookie);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&cookie)).await["logged_in"], true);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&unused)).await["logged_in"], false);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&cookie)).await["logged_in"], false);
}

#[tokio::test]
async fn disabled_auth_uses_host_guard_on_every_owned_path() {
    let web = Web::new(WebConfig {
        credentials: Some(Credentials::new("alice", "")),
        host_whitelist: vec!["nas.lan".to_owned()],
        ..WebConfig::default()
    });
    let info = read_info(&web, get(INFO)).await;
    assert_eq!(info["auth_required"], false);
    assert_eq!(info["logged_in"], true);
    for req in [
        get("/"),
        get("/login"),
        get("/style.css"),
        get("/favicon.ico"),
        get(INFO),
        login(VALID),
        post(LOGOUT, Full::default()),
    ] {
        let mut req = req;
        req.headers_mut()
            .insert(HOST, HeaderValue::from_static("evil.example"));
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::MISDIRECTED_REQUEST);
        assert_headers(&reply, "no-store");
    }
    for host in ["NAS.lan:9091", "127.0.0.1:9091", "[::1]:9091"] {
        let mut req = get("/");
        req.headers_mut()
            .insert(HOST, HeaderValue::from_str(host).unwrap());
        assert_eq!(
            web.handle(PEER, req).await.unwrap().status(),
            StatusCode::OK
        );
    }
    let mut req = get("/");
    req.headers_mut()
        .insert(HOST, HeaderValue::from_static("example.com"));
    assert_eq!(
        Web::new(config()).handle(PEER, req).await.unwrap().status(),
        StatusCode::OK
    );
}

#[test]
fn csrf_checks_header_origin_host_and_port() {
    let mut headers = HeaderMap::new();
    assert!(csrf_allowed(&Method::GET, &headers));
    for method in [
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::HEAD,
        Method::OPTIONS,
    ] {
        assert!(!csrf_allowed(&method, &headers));
    }
    headers.insert("x-nt-request", HeaderValue::from_static("0"));
    assert!(!csrf_allowed(&Method::POST, &headers));
    headers.insert("x-nt-request", HeaderValue::from_static("1"));
    assert!(csrf_allowed(&Method::POST, &headers));
    headers.insert(HOST, HeaderValue::from_static("localhost:9091"));
    for origin in ["http://localhost:9091", "https://LOCALHOST:9091"] {
        headers.insert(ORIGIN, HeaderValue::from_static(origin));
        assert!(csrf_allowed(&Method::POST, &headers), "{origin}");
    }
    for origin in [
        "null",
        "http://localhost",
        "http://evil.example:9091",
        "http://localhost:9092",
        "http://user@localhost:9091",
        "http://localhost:9091/path",
        "ftp://localhost:9091",
        "http://localhost:9091, http://evil.example",
    ] {
        headers.insert(ORIGIN, HeaderValue::from_static(origin));
        assert!(!csrf_allowed(&Method::POST, &headers), "{origin}");
        assert!(!csrf_allowed(&Method::GET, &headers), "{origin}");
    }
    headers.insert(HOST, HeaderValue::from_static("[::1]:9091"));
    headers.insert(ORIGIN, HeaderValue::from_static("http://[::1]:9091"));
    assert!(csrf_allowed(&Method::POST, &headers));
    for name in ["x-nt-request", "origin", "host"] {
        let mut duplicate = headers.clone();
        duplicate.append(name, headers[name].clone());
        assert!(!csrf_allowed(&Method::POST, &duplicate), "{name}");
    }
    headers.remove(HOST);
    assert!(!csrf_allowed(&Method::POST, &headers));
}

#[tokio::test]
async fn login_rejects_cross_origin_requests_and_preflights() {
    let web = Web::new(config());
    let mut req = login(VALID);
    req.headers_mut().insert(
        ORIGIN,
        HeaderValue::from_static("https://evil.example:9091"),
    );
    let reply = web.handle(PEER, req).await.unwrap();
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    assert_headers(&reply, "no-store");
    assert!(!reply.headers().contains_key(SET_COOKIE));
    let mut req = get(LOGIN);
    *req.method_mut() = Method::OPTIONS;
    req.headers_mut().insert(
        "access-control-request-method",
        HeaderValue::from_static("POST"),
    );
    let reply = web.handle(PEER, req).await.unwrap();
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    assert_headers(&reply, "no-store");
    assert!(!reply.headers().contains_key("access-control-allow-headers"));
}

#[tokio::test(start_paused = true)]
async fn login_and_basic_share_the_injected_per_peer_throttle() {
    let throttle = SharedThrottle::default();
    let web = Web::with_throttle(config(), throttle.clone());
    let now = Instant::now().into_std();
    // Failures recorded through the RPC's throttle also constrain browser logins.
    for _ in 0..4 {
        throttle.lock().unwrap().record_failure(PEER, now);
    }
    let mut info = get(INFO);
    info.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "wrong"));
    assert_eq!(read_info(&web, info).await["logged_in"], false);
    for _ in 0..5 {
        let reply = web.handle(PEER, login(INVALID)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
        assert!(!reply.headers().contains_key(WWW_AUTHENTICATE));
        assert_headers(&reply, "no-store");
        assert_eq!(
            serde_json::from_slice::<Value>(&body(reply).await).unwrap(),
            json!({"error": "Invalid username or password."})
        );
    }
    assert!(throttle.lock().unwrap().is_blocked(PEER, now));
    assert_eq!(
        web.handle(PEER, login(VALID)).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let mut info = get(INFO);
    info.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert_eq!(read_info(&web, info).await["logged_in"], false);
    assert_eq!(
        web.handle(OTHER, login(VALID)).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        web.handle(PEER, login(VALID)).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
}

struct Frames(VecDeque<Bytes>);

impl Body for Frames {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|bytes| Ok(Frame::data(bytes))))
    }
}

struct Unpolled;

impl Body for Unpolled {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        panic!("oversized request body was polled");
    }
}

#[tokio::test]
async fn torrent_limit_checked_before_polling_and_across_frames() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_LENGTH, (MAX_TORRENT_BYTES + 1).into());
    let too_large = "Torrent body exceeds 32 MiB.";
    assert_eq!(
        read_body(
            &headers,
            Unpolled,
            MAX_TORRENT_BYTES,
            too_large,
            BODY_READ_TIMEOUT
        )
        .await,
        Err((StatusCode::PAYLOAD_TOO_LARGE, too_large))
    );

    headers.remove(CONTENT_LENGTH);
    let mib = Bytes::from(vec![0; MAX_TORRENT_BYTES / 32]);
    let frames = Frames(VecDeque::from(vec![mib; 33]));
    assert_eq!(
        read_body(
            &headers,
            frames,
            MAX_TORRENT_BYTES,
            too_large,
            BODY_READ_TIMEOUT
        )
        .await,
        Err((StatusCode::PAYLOAD_TOO_LARGE, too_large))
    );
}

#[tokio::test]
async fn login_limit_checked_before_polling_and_across_frames() {
    let web = Web::new(config());
    for len in [
        (MAX_LOGIN_BYTES + 1).to_string(),
        "99999999999999999999999999".to_owned(),
    ] {
        let mut req = post(LOGIN, Unpolled);
        req.headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from_str(&len).unwrap());
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_headers(&reply, "no-store");
    }
    for len in [None, Some("1")] {
        let frames = Frames(
            [
                Bytes::from(vec![b' '; MAX_LOGIN_BYTES]),
                Bytes::from_static(b" "),
            ]
            .into(),
        );
        let mut req = post(LOGIN, frames);
        if let Some(len) = len {
            req.headers_mut()
                .insert(CONTENT_LENGTH, HeaderValue::from_static(len));
        }
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_headers(&reply, "no-store");
    }
    let frames = Frames(
        [
            Bytes::from(vec![b' '; MAX_LOGIN_BYTES - VALID.len()]),
            Bytes::from_static(VALID.as_bytes()),
        ]
        .into(),
    );
    let reply = web.handle(PEER, post(LOGIN, frames)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::NO_CONTENT);
}

#[tokio::test(start_paused = true)]
async fn login_body_deadline_is_ten_seconds() {
    struct Stalled;

    impl Body for Stalled {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            Poll::Pending
        }
    }

    let web = Web::new(config());
    let start = Instant::now();
    let reply = web.handle(PEER, post(LOGIN, Stalled)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

#[tokio::test]
async fn body_reader_releases_each_tiny_frame_before_polling_the_next() {
    struct TinyFrames {
        left: usize,
        owner: Arc<[u8]>,
    }

    impl Body for TinyFrames {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            assert_eq!(Arc::strong_count(&self.owner), 1, "previous frame retained");
            if self.left == 0 {
                return Poll::Ready(None);
            }
            self.left -= 1;
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(Arc::clone(
                &self.owner,
            ))))))
        }
    }

    let body = TinyFrames {
        left: 4097,
        owner: Arc::from(&b"x"[..]),
    };
    let result = read_body(
        &HeaderMap::new(),
        body,
        4097,
        "too large",
        BODY_READ_TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(result, vec![b'x'; 4097]);
    assert_eq!(result.capacity(), 4097);
}

#[tokio::test]
async fn login_requires_well_formed_typed_json() {
    let web = Web::new(config());
    for input in [
        "{",
        "",
        r#"["alice","s3cret"]"#,
        r#"{"username":"alice"}"#,
        r#"{"username":3,"password":"x"}"#,
        r#"{"username":"alice","password":"wrong","password":"s3cret"}"#,
        r#"{"username":"alice","password":"s3cret","extra":null}"#,
    ] {
        let reply = web.handle(PEER, login(input)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
        assert_headers(&reply, "no-store");
        assert!(!reply.headers().contains_key(SET_COOKIE));
    }
}

const PROXY_PASSWORD: &str = "sentinel-pw-7f3a";

/// A host that stores a full proxy (with password) and merges updates like a real host.
struct ProxyHost {
    proxy: Mutex<ProxySettings>,
}

impl ApiHost for ProxyHost {
    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, PathError> {
        authorize_path(&[std::env::temp_dir()], path)
    }

    fn get_session_settings(&self) -> SessionSettings {
        SessionSettings {
            proxy: Some(ntops::ProxyView::from(&*self.proxy.lock().unwrap())),
            ..SessionSettings::default()
        }
    }

    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionSettingsError>> + Send + '_>> {
        Box::pin(async move {
            let Some(update) = settings.proxy_update else {
                return Ok(());
            };
            let mut proxy = self.proxy.lock().unwrap();
            *proxy = ntops::apply_proxy_update(&proxy, update, &nt_engine::NetworkInterface::Any)?;
            Ok(())
        })
    }
}

fn web_with_proxy_host(root: &Path) -> (Web, Arc<Engine>, Arc<ProxyHost>) {
    let (_, engine, _) = web_with_add_defaults(root, false, Preallocation::Sparse);
    let host = Arc::new(ProxyHost {
        proxy: Mutex::new(ProxySettings {
            kind: ProxyKind::Socks5,
            host: "proxy.example".into(),
            port: 1080,
            username: Some("alice".into()),
            password: Some(PROXY_PASSWORD.into()),
            ..ProxySettings::default()
        }),
    });
    let web = Web::new(config()).with_api(Arc::clone(&engine), host.clone());
    (web, engine, host)
}

#[tokio::test]
async fn session_settings_never_echo_proxy_password() {
    let work = tempfile::tempdir().unwrap();
    let (web, engine, host) = web_with_proxy_host(work.path());
    let cookie = issued_cookie(&web).await;
    let send = |request| async {
        let reply = web
            .handle(PEER, with_cookie(request, &cookie))
            .await
            .unwrap();
        let status = reply.status();
        (
            status,
            String::from_utf8(body(reply).await.to_vec()).unwrap(),
        )
    };
    let read = || send(json_post("/api/v1/cmd/get_session_settings", json!({})));

    let (status, text) = read().await;
    assert_eq!(status, StatusCode::OK);
    assert!(!text.contains(PROXY_PASSWORD), "{text}");
    let view: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(view["proxy"]["password_set"], true);
    assert!(view["proxy"].get("password").is_none());
    assert!(view.get("proxy_update").is_none());

    // A saved update that echoes the read-only view back changes nothing.
    let (status, text) = send(json_post(
        "/api/v1/cmd/set_session_settings",
        json!({"proxy": view["proxy"], "proxy_update": {"peers": false}}),
    ))
    .await;
    assert_eq!((status, text.as_str()), (StatusCode::OK, "null"));
    assert!(!host.proxy.lock().unwrap().peers);
    assert_eq!(
        host.proxy.lock().unwrap().password.as_deref(),
        Some(PROXY_PASSWORD)
    );

    // Neither a failed save nor the new password come back in any reply.
    for args in [
        json!({"proxy_update": {"host": "other.example", "password": "second-sentinel"}}),
        json!({"proxy_update": {"host": "http://bad", "password": "third-sentinel"}}),
        json!({"proxy_update": {"port": 65536, "password": "fourth-sentinel"}}),
    ] {
        let (_, text) = send(json_post("/api/v1/cmd/set_session_settings", args)).await;
        for secret in [
            PROXY_PASSWORD,
            "second-sentinel",
            "third-sentinel",
            "fourth-sentinel",
        ] {
            assert!(!text.contains(secret), "{text}");
        }
        let (_, text) = read().await;
        for secret in [PROXY_PASSWORD, "second-sentinel"] {
            assert!(!text.contains(secret), "{text}");
        }
    }
    assert_eq!(host.proxy.lock().unwrap().host, "other.example");
    let reply = web
        .handle(PEER, with_cookie(get(INFO), &cookie))
        .await
        .unwrap();
    let info = String::from_utf8(body(reply).await.to_vec()).unwrap();
    assert!(!info.contains("sentinel"), "{info}");
    engine.shutdown().await;
}

#[tokio::test]
async fn proxy_update_rejects_invalid_input_without_mutation() {
    let work = tempfile::tempdir().unwrap();
    let (web, engine, host) = web_with_proxy_host(work.path());
    let cookie = issued_cookie(&web).await;
    let before = host.proxy.lock().unwrap().clone();
    let cases = [
        // Malformed shapes are client errors.
        (
            json!({"proxy_update": {"port": 65536}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"proxy_update": {"port": -1}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"proxy_update": {"kind": "ftp"}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"proxy_update": {"hots": "x"}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"proxy_update": {"password_set": true}}),
            StatusCode::BAD_REQUEST,
        ),
        (json!({"proxy_update": "nope"}), StatusCode::BAD_REQUEST),
        // Well-formed but invalid merged settings are rejected as unprocessable.
        (
            json!({"proxy_update": {"host": "http://proxy", "password": "x"}}),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({"proxy_update": {"host": "other.example"}}),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({"proxy_update": {"username": "a:b", "password": "x"}}),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({"proxy_update": {"clear_password": true, "password": "x"}}),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({"proxy_update": {"port": 0}}),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ];
    for (args, expected) in cases {
        let reply = web
            .handle(
                PEER,
                with_cookie(
                    json_post("/api/v1/cmd/set_session_settings", args.clone()),
                    &cookie,
                ),
            )
            .await
            .unwrap();
        assert_eq!(reply.status(), expected, "{args}");
        let text = String::from_utf8(body(reply).await.to_vec()).unwrap();
        assert!(!text.contains(PROXY_PASSWORD), "{text}");
        assert!(!text.contains("a:b"), "{text}");
        assert_eq!(*host.proxy.lock().unwrap(), before, "{args}");
    }
    engine.shutdown().await;
}
