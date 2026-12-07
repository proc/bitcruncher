//! Session: owns all torrents plus the shared services (listener, DHT, LSD, port mapping).
use crate::dht::{self, DhtHandle};
use crate::metainfo::{self, Info};
use crate::mse::{self, Conn};
use crate::peer::PROTO;
use crate::ratelimit::RateLimiter;
use crate::torrent::{self, Ev, Resume, TorrentHandle, TorrentInit};
use crate::util::{canonical, hex, now_unix, unhex, Id20};
use anyhow::{anyhow, bail, Result};
use base64::Engine as _;
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::oneshot;

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Settings {
    pub download_dir: String,
    pub listen_port: u16,
    /// KiB/s, 0 = unlimited
    pub max_down_kbps: u64,
    pub max_up_kbps: u64,
    pub max_peers_per_torrent: usize,
    pub max_connections: usize,
    pub upload_slots: usize,
    pub dht: bool,
    pub pex: bool,
    pub lsd: bool,
    pub port_forwarding: bool,
    /// 0 = seed forever
    pub seed_ratio_limit: f64,
    pub notify_on_complete: bool,
    pub prevent_sleep: bool,
    pub start_paused: bool,
    /// 0 = off, 1 = enabled (plaintext preferred, encrypted accepted/fallback), 2 = required
    pub encryption: u8,
    /// Interface preferences (sort order, panel visibility). Owned by the UI, opaque here.
    pub ui: serde_json::Value,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            download_dir: dirs::download_dir().or_else(dirs::home_dir).unwrap_or_else(|| PathBuf::from(".")).to_string_lossy().into_owned(),
            listen_port: rand::thread_rng().gen_range(20000..60000),
            max_down_kbps: 0,
            max_up_kbps: 0,
            max_peers_per_torrent: 100,
            max_connections: 600,
            upload_slots: 8,
            dht: true,
            pex: true,
            lsd: true,
            port_forwarding: true,
            seed_ratio_limit: 0.0,
            notify_on_complete: true,
            prevent_sleep: true,
            start_paused: false,
            encryption: 1,
            ui: serde_json::Value::Null,
        }
    }
}

pub struct SessionCtx {
    pub peer_id: Id20,
    pub key: u32,
    pub settings: RwLock<Settings>,
    pub dl: Arc<RateLimiter>,
    pub ul: Arc<RateLimiter>,
    pub dht: RwLock<Option<DhtHandle>>,
    pub data_dir: PathBuf,
    pub http: reqwest::Client,
    pub conns: AtomicUsize,
    pub listen_port: AtomicU16,
}

pub struct Session {
    pub ctx: Arc<SessionCtx>,
    torrents: RwLock<Vec<Arc<TorrentHandle>>>,
    pub port_status: Mutex<String>,
}

#[derive(Default, Deserialize)]
pub struct AddOpts {
    pub save_path: Option<String>,
    pub paused: Option<bool>,
}

fn expand(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Some(h) = dirs::home_dir() {
            return h.join(rest);
        }
    }
    PathBuf::from(p)
}

impl Session {
    pub async fn start(data_dir: PathBuf) -> Result<Arc<Session>> {
        std::fs::create_dir_all(data_dir.join("torrents"))?;
        let settings_path = data_dir.join("settings.json");
        let settings: Settings = std::fs::read(&settings_path).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();

        let mut peer_id = *b"-BC0100-000000000000";
        let mut rng = rand::thread_rng();
        for b in &mut peer_id[8..] {
            *b = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"[rng.gen_range(0..62)];
        }
        let http = reqwest::Client::builder()
            .user_agent(concat!("bitcruncher/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;

        // Bind the peer listener, preferring the configured port.
        let mut listener = None;
        for off in 0..12u16 {
            let port = if off < 11 { settings.listen_port.wrapping_add(off).max(1024) } else { 0 };
            let l = match TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await {
                Ok(l) => l,
                Err(_) => continue,
            };
            listener = Some(l);
            break;
        }
        let listener = listener.ok_or_else(|| anyhow!("could not bind a listening port"))?;
        let port = listener.local_addr()?.port();
        let listener6 = TcpListener::bind((std::net::Ipv6Addr::UNSPECIFIED, port)).await.ok();

        let ctx = Arc::new(SessionCtx {
            peer_id,
            key: rng.gen(),
            dl: Arc::new(RateLimiter::new(settings.max_down_kbps * 1024)),
            ul: Arc::new(RateLimiter::new(settings.max_up_kbps * 1024)),
            settings: RwLock::new(settings.clone()),
            dht: RwLock::new(None),
            data_dir: data_dir.clone(),
            http,
            conns: AtomicUsize::new(0),
            listen_port: AtomicU16::new(port),
        });
        let s = Arc::new(Session { ctx: ctx.clone(), torrents: RwLock::new(Vec::new()), port_status: Mutex::new(String::new()) });
        s.save_settings();
        log!("listening on port {port}");

        if settings.dht {
            match dht::start(port, data_dir.clone()).await {
                Ok(h) => *ctx.dht.write() = Some(h),
                Err(e) => log!("DHT disabled: {e}"),
            }
        }
        tokio::spawn(accept_loop(s.clone(), listener));
        if let Some(l) = listener6 {
            tokio::spawn(accept_loop(s.clone(), l));
        }
        tokio::spawn(lsd_loop(s.clone()));
        tokio::spawn(port_map_loop(s.clone()));
        sleep_guard(&s);
        s.load_saved();
        Ok(s)
    }

    fn load_saved(self: &Arc<Self>) {
        let dir = self.ctx.data_dir.join("torrents");
        let mut inits = Vec::new();
        for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = e.path();
            if path.extension().and_then(|x| x.to_str()) != Some("json") {
                continue;
            }
            let Some(r) = std::fs::read(&path).ok().and_then(|b| serde_json::from_slice::<Resume>(&b).ok()) else { continue };
            let Some(ih) = unhex(&r.info_hash).and_then(|b| Id20::try_from(&b[..]).ok()) else { continue };
            let meta = std::fs::read(path.with_extension("torrent"))
                .ok()
                .and_then(|b| metainfo::parse_torrent(&b).ok())
                .filter(|m| m.info_hash == ih)
                .map(|m| (Arc::new(m.info), bytes::Bytes::from(m.info_bytes)));
            inits.push(TorrentInit {
                info_hash: ih,
                meta,
                name: r.name,
                trackers: r.trackers,
                save_path: PathBuf::from(r.save_path),
                paused: r.paused,
                have: r.have.filter(|_| r.clean).and_then(|h| base64::engine::general_purpose::STANDARD.decode(h).ok()),
                file_prio: r.file_prio,
                sequential: r.sequential,
                added_at: r.added_at,
                completed_at: r.completed_at,
                uploaded: r.uploaded,
                downloaded: r.downloaded,
                peers: Vec::new(),
                comment: r.comment,
            });
        }
        inits.sort_by_key(|i| i.added_at);
        let mut list = self.torrents.write();
        for init in inits {
            list.push(Arc::new(torrent::spawn(self.ctx.clone(), init)));
        }
    }

    pub fn save_settings(&self) {
        if let Ok(j) = serde_json::to_vec_pretty(&*self.ctx.settings.read()) {
            let _ = std::fs::write(self.ctx.data_dir.join("settings.json"), j);
        }
    }

    pub fn update_settings(&self, mut new: Settings) {
        new.max_peers_per_torrent = new.max_peers_per_torrent.clamp(4, 2000);
        new.max_connections = new.max_connections.clamp(8, 20000);
        new.upload_slots = new.upload_slots.clamp(2, 200);
        if new.download_dir.trim().is_empty() {
            new.download_dir = Settings::default().download_dir;
        }
        self.ctx.dl.set_rate(new.max_down_kbps * 1024);
        self.ctx.ul.set_rate(new.max_up_kbps * 1024);
        *self.ctx.settings.write() = new;
        self.save_settings();
    }

    pub fn list(&self) -> Vec<Arc<TorrentHandle>> {
        self.torrents.read().clone()
    }

    pub fn get_ih(&self, ih: &Id20) -> Option<Arc<TorrentHandle>> {
        self.torrents.read().iter().find(|t| t.info_hash == *ih).cloned()
    }

    pub fn get(&self, hash: &str) -> Option<Arc<TorrentHandle>> {
        let ih = Id20::try_from(&unhex(hash)?[..]).ok()?;
        self.get_ih(&ih)
    }

    fn make_init(&self, ih: Id20, name: String, trackers: Vec<String>, opts: &AddOpts) -> TorrentInit {
        let s = self.ctx.settings.read();
        let save = opts.save_path.as_deref().map(str::trim).filter(|p| !p.is_empty()).unwrap_or(&s.download_dir);
        TorrentInit {
            info_hash: ih,
            meta: None,
            name,
            trackers,
            save_path: expand(save),
            paused: opts.paused.unwrap_or(s.start_paused),
            have: None,
            file_prio: Vec::new(),
            sequential: false,
            added_at: now_unix(),
            completed_at: 0,
            uploaded: 0,
            downloaded: 0,
            peers: Vec::new(),
            comment: String::new(),
        }
    }

    fn insert(&self, init: TorrentInit) -> String {
        let h = hex(&init.info_hash);
        self.torrents.write().push(Arc::new(torrent::spawn(self.ctx.clone(), init)));
        h
    }

    pub fn add_torrent(&self, data: &[u8], opts: AddOpts) -> Result<String> {
        let m = metainfo::parse_torrent(data)?;
        if let Some(t) = self.get_ih(&m.info_hash) {
            let _ = t.tx.try_send(Ev::AddTrackers(m.trackers));
            bail!("“{}” is already in your list", m.info.name);
        }
        let dir = self.ctx.data_dir.join("torrents");
        std::fs::write(dir.join(format!("{}.torrent", hex(&m.info_hash))), data)?;
        let mut init = self.make_init(m.info_hash, m.info.name.clone(), m.trackers, &opts);
        init.comment = m.comment;
        init.meta = Some((Arc::new(m.info), m.info_bytes.into()));
        Ok(self.insert(init))
    }

    pub fn add_magnet(&self, uri: &str, opts: AddOpts) -> Result<String> {
        let m = metainfo::parse_magnet(uri)?;
        if let Some(t) = self.get_ih(&m.info_hash) {
            let _ = t.tx.try_send(Ev::AddTrackers(m.trackers));
            bail!("This torrent is already in your list");
        }
        let name = m.name.clone().unwrap_or_else(|| hex(&m.info_hash));
        let mut init = self.make_init(m.info_hash, name, m.trackers, &opts);
        init.peers = m.peers;
        Ok(self.insert(init))
    }

    pub async fn remove(&self, hash: &str, delete_data: bool) -> bool {
        let Some(t) = self.get(hash) else { return false };
        self.torrents.write().retain(|x| x.info_hash != t.info_hash);
        let (tx, rx) = oneshot::channel();
        if t.tx.send(Ev::Remove { delete_data, done: tx }).await.is_ok() {
            let _ = rx.await;
        }
        true
    }

    pub async fn shutdown(&self) {
        let list = self.list();
        let mut waits = Vec::new();
        for t in &list {
            let (tx, rx) = oneshot::channel();
            if t.tx.send(Ev::Shutdown { done: tx }).await.is_ok() {
                waits.push(rx);
            }
        }
        for w in waits {
            let _ = w.await;
        }
        if let Some(d) = self.ctx.dht.read().as_ref() {
            d.save();
        }
        // Give "stopped" announces and the DHT save a moment.
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
}

pub fn preview(info: &Info) -> serde_json::Value {
    serde_json::json!({ "name": info.name, "size": info.total_length, "files": info.files.len() })
}

async fn accept_loop(s: Arc<Session>, listener: TcpListener) {
    loop {
        let Ok((stream, addr)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        if s.ctx.conns.load(Ordering::Relaxed) >= s.ctx.settings.read().max_connections {
            continue;
        }
        let s = s.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(25), incoming(s, stream, canonical(addr))).await;
        });
    }
}

async fn incoming(s: Arc<Session>, mut stream: tokio::net::TcpStream, addr: SocketAddr) -> Result<()> {
    let mode = s.ctx.settings.read().encryption;
    let mut first = [0u8; 20];
    stream.read_exact(&mut first).await?;
    let mut buf = [0u8; 68];
    let (mut conn, skey) = if first[0] == 19 && &first[1..20] == PROTO {
        if mode == 2 {
            bail!("plaintext refused");
        }
        buf[..20].copy_from_slice(&first);
        stream.read_exact(&mut buf[20..]).await?;
        (Conn::plain(stream), None)
    } else {
        if mode == 0 {
            bail!("encryption disabled");
        }
        let hashes: Vec<(Id20, Id20)> = s.list().iter().map(|t| (crate::util::sha1_of(&[b"req2".as_slice(), &t.info_hash].concat()), t.info_hash)).collect();
        let (conn, skey) = mse::accept(stream, &first, |want| hashes.iter().find(|(h, _)| h == want).map(|(_, ih)| *ih), mode != 2).await?;
        (conn, Some(skey))
    };
    if skey.is_some() {
        conn.read_exact(&mut buf).await?;
        if buf[0] != 19 || &buf[1..20] != PROTO {
            bail!("bad handshake");
        }
    }
    let ih: Id20 = buf[28..48].try_into().unwrap();
    if skey.is_some_and(|k| k != ih) {
        bail!("info-hash mismatch");
    }
    if let Some(t) = s.get_ih(&ih) {
        let _ = t.tx.send(Ev::Incoming { conn, addr, reserved: buf[20..28].try_into().unwrap(), peer_id: buf[48..68].try_into().unwrap() }).await;
    }
    Ok(())
}

/// Local Service Discovery (BEP 14).
async fn lsd_loop(s: Arc<Session>) {
    const GROUP: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
    let sock = (|| -> std::io::Result<UdpSocket> {
        let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
        sock.set_reuse_address(true)?;
        #[cfg(unix)]
        sock.set_reuse_port(true)?;
        sock.set_nonblocking(true)?;
        sock.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, 6771)).into())?;
        sock.join_multicast_v4(&GROUP, &Ipv4Addr::UNSPECIFIED)?;
        sock.set_multicast_loop_v4(false)?;
        UdpSocket::from_std(sock.into())
    })();
    let sock = match sock {
        Ok(s) => s,
        Err(e) => {
            log!("LSD disabled: {e}");
            return;
        }
    };
    let cookie = format!("{:08x}", rand::thread_rng().gen::<u32>());
    let mut tick = tokio::time::interval(Duration::from_secs(300));
    let mut buf = [0u8; 2048];
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if !s.ctx.settings.read().lsd {
                    continue;
                }
                let port = s.ctx.listen_port.load(Ordering::Relaxed);
                for t in s.list() {
                    let (st, private) = {
                        let sn = t.snap.read();
                        (sn.status.state, sn.status.private)
                    };
                    if private || !matches!(st, "downloading" | "seeding" | "metadata") {
                        continue;
                    }
                    let msg = format!(
                        "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: {port}\r\nInfohash: {}\r\ncookie: {cookie}\r\n\r\n\r\n",
                        hex(&t.info_hash).to_uppercase()
                    );
                    let _ = sock.send_to(msg.as_bytes(), (GROUP, 6771)).await;
                }
            }
            r = sock.recv_from(&mut buf) => {
                let Ok((n, from)) = r else { continue };
                if !s.ctx.settings.read().lsd {
                    continue;
                }
                let text = String::from_utf8_lossy(&buf[..n]);
                if !text.starts_with("BT-SEARCH") {
                    continue;
                }
                let (mut port, mut hashes, mut theirs) = (0u16, Vec::new(), String::new());
                for line in text.lines() {
                    let Some((k, v)) = line.split_once(':') else { continue };
                    match k.trim().to_ascii_lowercase().as_str() {
                        "port" => port = v.trim().parse().unwrap_or(0),
                        "infohash" => hashes.push(v.trim().to_string()),
                        "cookie" => theirs = v.trim().to_string(),
                        _ => {}
                    }
                }
                if port == 0 || theirs == cookie {
                    continue;
                }
                for h in hashes {
                    if let Some(t) = s.get(&h) {
                        if !t.snap.read().status.private {
                            let _ = t.tx.try_send(Ev::Peers { addrs: vec![SocketAddr::new(from.ip(), port)] });
                        }
                    }
                }
            }
        }
    }
}

async fn natpmp(gw: Ipv4Addr, port: u16, tcp: bool) -> Result<u16> {
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    sock.connect((gw, 5351)).await?;
    let mut req = vec![0u8, if tcp { 2 } else { 1 }, 0, 0];
    req.extend_from_slice(&port.to_be_bytes());
    req.extend_from_slice(&port.to_be_bytes());
    req.extend_from_slice(&7200u32.to_be_bytes());
    let mut buf = [0u8; 16];
    for attempt in 0..3 {
        sock.send(&req).await?;
        if let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(400 << attempt), sock.recv(&mut buf)).await {
            if n >= 16 && buf[1] == req[1] + 128 && buf[2] == 0 && buf[3] == 0 {
                return Ok(u16::from_be_bytes([buf[10], buf[11]]));
            }
            bail!("gateway refused");
        }
    }
    bail!("no NAT-PMP response")
}

async fn upnp(port: u16) -> Result<()> {
    use igd_next::{aio::tokio::search_gateway, PortMappingProtocol, SearchOptions};
    let mut so = SearchOptions::default();
    so.timeout = Some(Duration::from_secs(4));
    let gw = search_gateway(so).await?;
    // Find the local address that routes to the gateway.
    let probe = UdpSocket::bind("0.0.0.0:0").await?;
    probe.connect(gw.addr).await?;
    let local = SocketAddr::new(probe.local_addr()?.ip(), port);
    gw.add_port(PortMappingProtocol::TCP, port, local, 7200, "bitcruncher").await.map_err(|e| anyhow!("{e}"))?;
    let _ = gw.add_port(PortMappingProtocol::UDP, port, local, 7200, "bitcruncher").await;
    Ok(())
}

async fn port_map_loop(s: Arc<Session>) {
    loop {
        let port = s.ctx.listen_port.load(Ordering::Relaxed);
        if !s.ctx.settings.read().port_forwarding {
            *s.port_status.lock() = "off".into();
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        }
        let gw = tokio::task::spawn_blocking(crate::os::default_gateway).await.ok().flatten();
        let mut status = String::from("unavailable");
        let is_private = gw.is_some_and(|g| g.is_private());
        if let Some(gw) = gw.filter(|_| is_private) {
            if let Ok(ext) = natpmp(gw, port, true).await {
                let _ = natpmp(gw, port, false).await;
                status = if ext == port { "NAT-PMP".into() } else { format!("NAT-PMP (ext {ext})") };
            }
        } else if gw.is_some() {
            status = "direct".into();
        }
        if status == "unavailable" {
            if upnp(port).await.is_ok() {
                status = "UPnP".into();
            }
        }
        *s.port_status.lock() = status;
        tokio::time::sleep(Duration::from_secs(1800)).await;
    }
}

/// Keep the computer awake while something is downloading. Runs on its own thread because
/// Windows scopes the stay-awake request to the thread that made it.
fn sleep_guard(s: &Arc<Session>) {
    let s = Arc::downgrade(s);
    std::thread::spawn(move || {
        let mut awake = crate::os::Awake::default();
        loop {
            std::thread::sleep(Duration::from_secs(5));
            let Some(s) = s.upgrade() else { break };
            let busy = s.ctx.settings.read().prevent_sleep
                && s.list().iter().any(|t| matches!(t.snap.read().status.state, "downloading" | "metadata" | "checking"));
            awake.set(busy);
        }
        awake.set(false);
    });
}

#[allow(dead_code)]
fn _ip(_: IpAddr) {}
