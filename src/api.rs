//! Local HTTP API + embedded web UI. Bound to loopback and guarded by a per-launch token.
use crate::engine::{self, AddOpts, Session, Settings};
use crate::metainfo;
use crate::torrent::Ev;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

/// Set by the GUI: called with (message, is_error) pairs after another launch of the app
/// handed over files or links, so the window can come to the front and report them.
pub static ON_OPEN: OnceLock<Box<dyn Fn(Vec<(String, bool)>) + Send + Sync>> = OnceLock::new();

#[derive(Clone)]
struct App {
    s: Arc<Session>,
    token: Arc<String>,
}

type R = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn err(msg: impl ToString) -> (StatusCode, Json<Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": msg.to_string() })))
}

pub async fn serve(s: Arc<Session>, port: u16, token: String) -> anyhow::Result<SocketAddr> {
    let app = App { s, token: Arc::new(token) };
    let api = Router::new()
        .route("/state", get(state))
        .route("/torrent/:hash", get(detail))
        .route("/torrent/:hash/:action", post(action))
        .route("/add", post(add))
        .route("/preview", post(preview))
        .route("/settings", post(set_settings))
        .route("/default-app", get(default_status).post(make_default))
        .route("/open", post(open))
        .layer(middleware::from_fn_with_state(app.clone(), auth));
    let router = Router::new()
        .route("/", get(|| async { ([(header::CACHE_CONTROL, "no-store")], Html(include_str!("../ui/index.html"))) }))
        .nest("/api", api)
        .layer(DefaultBodyLimit::max(96 << 20))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok(addr)
}

async fn auth(State(app): State<App>, headers: HeaderMap, req: Request, next: Next) -> Response {
    // Token stops other local users/pages; Host check stops DNS rebinding.
    let host_ok = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|h| h.starts_with("127.0.0.1") || h.starts_with("localhost") || h.starts_with("[::1]"));
    let token_ok = headers.get("x-bc-token").and_then(|h| h.to_str().ok()) == Some(app.token.as_str());
    if !host_ok || !token_ok {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    next.run(req).await
}

async fn state(State(app): State<App>) -> Json<Value> {
    let list = app.s.list();
    let torrents: Vec<_> = list.iter().map(|t| t.snap.read().status.clone()).collect();
    let (down, up): (u64, u64) = torrents.iter().fold((0, 0), |a, t| (a.0 + t.down_rate, a.1 + t.up_rate));
    let ctx = &app.s.ctx;
    Json(json!({
        "torrents": torrents,
        "global": {
            "down_rate": down,
            "up_rate": up,
            "dht_nodes": ctx.dht.read().as_ref().map(|d| d.node_count()),
            "listen_port": ctx.listen_port.load(Ordering::Relaxed),
            "port_status": app.s.port_status.lock().clone(),
            "connections": ctx.conns.load(Ordering::Relaxed),
            "version": env!("CARGO_PKG_VERSION"),
        },
        "settings": &*ctx.settings.read(),
    }))
}

async fn detail(State(app): State<App>, Path(hash): Path<String>) -> R {
    let t = app.s.get(&hash).ok_or_else(|| err("no such torrent"))?;
    let sn = t.snap.read();
    let have = crate::util::Bitfield::from_bytes(&sn.have, sn.status.pieces);
    let files: Vec<Value> = match &sn.info {
        Some(info) => info
            .files
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let mut done = 0u64;
                if let (Some(have), true) = (&have, f.length > 0) {
                    let a = (f.offset / info.piece_length) as usize;
                    let b = ((f.offset + f.length - 1) / info.piece_length) as usize;
                    for p in a..=b {
                        if have.get(p) {
                            let ps = p as u64 * info.piece_length;
                            let pe = ps + info.piece_size(p) as u64;
                            done += pe.min(f.offset + f.length) - ps.max(f.offset);
                        }
                    }
                }
                json!({
                    "path": f.path.to_string_lossy(),
                    "size": f.length,
                    "done": done,
                    "priority": sn.file_prio.get(i).copied().unwrap_or(1),
                })
            })
            .collect(),
        None => Vec::new(),
    };
    Ok(Json(json!({
        "status": sn.status,
        "peers": sn.peers,
        "trackers": sn.trackers,
        "files": files,
        "pieces": base64::engine::general_purpose::STANDARD.encode(&sn.have),
    })))
}

async fn action(State(app): State<App>, Path((hash, action)): Path<(String, String)>, body: Option<Json<Value>>) -> R {
    let body = body.map(|b| b.0).unwrap_or(Value::Null);
    if action == "remove" {
        let del = body.get("delete_data").and_then(|v| v.as_bool()).unwrap_or(false);
        return if app.s.remove(&hash, del).await { Ok(Json(json!({}))) } else { Err(err("no such torrent")) };
    }
    let t = app.s.get(&hash).ok_or_else(|| err("no such torrent"))?;
    let ev = match action.as_str() {
        "pause" => Ev::Pause,
        "resume" => Ev::Resume,
        "recheck" => Ev::Recheck,
        "reannounce" => Ev::Reannounce,
        "sequential" => Ev::SetSequential(body.get("on").and_then(|v| v.as_bool()).unwrap_or(false)),
        "files" => {
            let p: Vec<u8> = serde_json::from_value(body.get("priorities").cloned().unwrap_or(Value::Null)).map_err(err)?;
            Ev::SetFilePrio(p)
        }
        "reveal" | "open" => {
            let (path, is_file) = {
                let sn = t.snap.read();
                let base = std::path::PathBuf::from(&sn.status.save_path);
                match &sn.info {
                    Some(info) => (base.join(&info.name), true),
                    None => (base, false),
                }
            };
            if action == "reveal" && is_file && path.exists() {
                crate::os::open_path(&path, true);
            } else if path.exists() {
                crate::os::open_path(&path, false);
            } else {
                crate::os::open_path(path.parent().unwrap_or(&path), false);
            }
            return Ok(Json(json!({})));
        }
        _ => return Err(err("unknown action")),
    };
    t.tx.send(ev).await.map_err(|_| err("torrent stopped"))?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct AddReq {
    magnet: Option<String>,
    torrent: Option<String>,
    #[serde(flatten)]
    opts: AddOpts,
}

async fn add(State(app): State<App>, Json(req): Json<AddReq>) -> R {
    let hash = if let Some(t) = req.torrent {
        let data = base64::engine::general_purpose::STANDARD.decode(t.trim()).map_err(|_| err("bad torrent data"))?;
        app.s.add_torrent(&data, req.opts).map_err(err)?
    } else if let Some(m) = req.magnet {
        app.s.add_magnet(&m, req.opts).map_err(err)?
    } else {
        return Err(err("nothing to add"));
    };
    Ok(Json(json!({ "hash": hash })))
}

async fn preview(Json(req): Json<AddReq>) -> R {
    if let Some(t) = req.torrent {
        let data = base64::engine::general_purpose::STANDARD.decode(t.trim()).map_err(|_| err("bad torrent data"))?;
        let m = metainfo::parse_torrent(&data).map_err(err)?;
        Ok(Json(engine::preview(&m.info)))
    } else if let Some(m) = req.magnet {
        let m = metainfo::parse_magnet(&m).map_err(err)?;
        Ok(Json(json!({ "name": m.name, "hash": crate::util::hex(&m.info_hash) })))
    } else {
        Err(err("nothing to preview"))
    }
}

#[derive(Deserialize)]
struct OpenReq {
    #[serde(default)]
    args: Vec<String>,
}

/// Files and links passed along by a second launch of the app (see `instance.rs`).
async fn open(State(app): State<App>, Json(req): Json<OpenReq>) -> R {
    let results: Vec<(String, bool)> = req
        .args
        .iter()
        .map(|a| match crate::open_arg(&app.s, a) {
            Ok(_) => ("Torrent added".to_string(), false),
            Err(e) => (e, true),
        })
        .collect();
    if let Some(hook) = ON_OPEN.get() {
        hook(results);
    }
    Ok(Json(json!({})))
}

async fn set_settings(State(app): State<App>, Json(new): Json<Settings>) -> R {
    app.s.update_settings(new);
    Ok(Json(json!({})))
}

async fn default_status() -> Json<Value> {
    let (magnet, torrent) = tokio::task::spawn_blocking(crate::defaults::status).await.unwrap_or((false, false));
    Json(json!({ "magnet": magnet, "torrent": torrent }))
}

async fn make_default() -> R {
    tokio::task::spawn_blocking(|| crate::defaults::set_handlers(crate::defaults::BUNDLE_ID)).await.map_err(err)?.map_err(err)?;
    Ok(default_status().await)
}
