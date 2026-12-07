//! Per-torrent actor: owns all torrent state and reacts to peer, disk, tracker and API events.
use crate::bencode::{self, BVal};
use crate::disk::{self, CheckJob, Storage};
use crate::engine::SessionCtx;
use crate::metainfo::{self, Info};
use crate::peer::{self, Msg, PeerArgs, PeerCmd, PeerCounters, TorrentShared};
use crate::picker::{BlockResult, PState, Picker, BLOCK};
use crate::tracker::{self, AnnounceReq, Event, TrackerStatus};
use crate::util::{canonical, hex, now_unix, parse_compact4, parse_compact6, sha1_of, Bitfield, Id20};
use base64::Engine as _;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use rand::seq::SliceRandom;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use crate::mse::Conn;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;

const UT_METADATA: u8 = 1;
const UT_PEX: u8 = 2;
const MAX_HALF_OPEN: usize = 32;
const MAX_KNOWN: usize = 6000;
const MAX_METADATA: usize = 16 << 20;

pub enum Ev {
    PeerConnected { id: u64, peer_id: Id20, reserved: [u8; 8], tx: mpsc::UnboundedSender<PeerCmd>, counters: Arc<PeerCounters>, encrypted: bool },
    PeerMsg { id: u64, msg: Msg },
    PeerClosed { id: u64, err: String },
    Peers { addrs: Vec<SocketAddr> },
    Incoming { conn: Conn, addr: SocketAddr, reserved: [u8; 8], peer_id: Id20 },
    PieceVerified { index: u32, ok: bool, err: Option<String> },
    CheckDone { gen: u64, have: Bitfield },
    Pause,
    Resume,
    Recheck,
    Reannounce,
    SetFilePrio(Vec<u8>),
    SetSequential(bool),
    AddTrackers(Vec<String>),
    Remove { delete_data: bool, done: oneshot::Sender<()> },
    Shutdown { done: oneshot::Sender<()> },
}

pub struct TorrentInit {
    pub info_hash: Id20,
    pub meta: Option<(Arc<Info>, Bytes)>,
    pub name: String,
    pub trackers: Vec<String>,
    pub save_path: PathBuf,
    pub paused: bool,
    pub have: Option<Vec<u8>>,
    pub file_prio: Vec<u8>,
    pub sequential: bool,
    pub added_at: u64,
    pub completed_at: u64,
    pub uploaded: u64,
    pub downloaded: u64,
    pub peers: Vec<SocketAddr>,
    pub comment: String,
}

#[derive(Serialize, Deserialize, Default)]
pub struct Resume {
    pub info_hash: String,
    pub name: String,
    pub save_path: String,
    pub paused: bool,
    pub have: Option<String>,
    pub file_prio: Vec<u8>,
    pub sequential: bool,
    pub added_at: u64,
    pub completed_at: u64,
    pub uploaded: u64,
    pub downloaded: u64,
    pub trackers: Vec<String>,
    #[serde(default)]
    pub comment: String,
    /// False when written while the torrent was still downloading: after a crash the
    /// have-set may be stale, so the data is re-verified on the next start.
    #[serde(default = "yes")]
    pub clean: bool,
}

fn yes() -> bool {
    true
}

#[derive(Serialize, Clone, Default)]
pub struct Status {
    pub hash: String,
    pub name: String,
    pub state: &'static str,
    pub error: Option<String>,
    pub paused: bool,
    pub progress: f64,
    pub check_progress: f64,
    pub size: u64,
    pub wanted: u64,
    pub done: u64,
    pub left: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub down_rate: u64,
    pub up_rate: u64,
    pub peers: usize,
    pub seeds: usize,
    pub known_peers: usize,
    pub eta: Option<u64>,
    pub ratio: f64,
    pub added_at: u64,
    pub completed_at: u64,
    pub save_path: String,
    pub pieces: usize,
    pub pieces_have: usize,
    pub piece_length: u64,
    pub files: usize,
    pub sequential: bool,
    pub private: bool,
    pub has_metadata: bool,
    pub magnet: String,
    pub comment: String,
}

#[derive(Serialize, Clone)]
pub struct PeerInfo {
    pub addr: String,
    pub client: String,
    pub flags: String,
    pub progress: f64,
    pub down_rate: u64,
    pub up_rate: u64,
    pub downloaded: u64,
    pub uploaded: u64,
}

#[derive(Default)]
pub struct Snapshot {
    pub status: Status,
    pub peers: Vec<PeerInfo>,
    pub trackers: Vec<TrackerStatus>,
    pub have: Vec<u8>,
    pub info: Option<Arc<Info>>,
    pub file_prio: Vec<u8>,
}

pub struct TorrentHandle {
    pub info_hash: Id20,
    pub tx: mpsc::Sender<Ev>,
    pub snap: Arc<RwLock<Snapshot>>,
}

struct Peer {
    addr: SocketAddr,
    incoming: bool,
    peer_id: Id20,
    tx: mpsc::UnboundedSender<PeerCmd>,
    counters: Arc<PeerCounters>,
    fast: bool,
    bf: Option<Bitfield>,
    have_count: usize,
    raw_bf: Option<Bytes>,
    early_haves: Vec<u32>,
    have_all: bool,
    peer_choking: bool,
    peer_interested: bool,
    am_choking: bool,
    am_interested: bool,
    inflight: VecDeque<(u32, u32)>,
    last_block: Instant,
    snubbed: bool,
    last_down: u64,
    last_up: u64,
    down_rate: f64,
    up_rate: f64,
    ut_metadata: u8,
    ut_pex: u8,
    reqq: usize,
    client: String,
    listen_port: u16,
    pex_sent: HashSet<SocketAddr>,
    pex_at: Instant,
    connected_at: Instant,
    closing: bool,
    encrypted: bool,
}

impl Peer {
    fn send(&self, m: Msg) {
        let _ = self.tx.send(PeerCmd::Send(m));
    }
    /// How many block requests to keep in flight: ~3s of this peer's throughput
    /// (~1s when downloading in order, so the read-ahead window stays tight).
    fn target(&self, sequential: bool) -> usize {
        if self.snubbed {
            return 1;
        }
        if sequential {
            return ((self.down_rate / BLOCK as f64) as usize).clamp(4, self.reqq.clamp(4, 200));
        }
        ((self.down_rate * 3.0 / BLOCK as f64) as usize).clamp(12, self.reqq.clamp(12, 600))
    }
    fn pex_addr(&self) -> Option<SocketAddr> {
        if !self.incoming {
            Some(self.addr)
        } else if self.listen_port != 0 {
            Some(SocketAddr::new(self.addr.ip(), self.listen_port))
        } else {
            None
        }
    }
}

struct Known {
    seed: bool,
    fails: u8,
    next_try: Instant,
    connected: bool,
}

#[derive(Default)]
struct MetaFetch {
    size: usize,
    pieces: Vec<Option<Bytes>>,
    req: Vec<Option<Instant>>,
}

struct Torrent {
    ctx: Arc<SessionCtx>,
    ih: Id20,
    rx: mpsc::Receiver<Ev>,
    tx: mpsc::Sender<Ev>,
    shared: Arc<TorrentShared>,
    snap: Arc<RwLock<Snapshot>>,
    name: String,
    comment: String,
    save_path: PathBuf,
    trackers: Vec<String>,
    info: Option<Arc<Info>>,
    info_bytes: Option<Bytes>,
    storage: Option<Arc<Storage>>,
    picker: Option<Picker>,
    have: Bitfield,
    file_prio: Vec<u8>,
    sequential: bool,
    paused: bool,
    active: bool,
    error: Option<String>,
    checking: Option<Arc<CheckJob>>,
    check_gen: u64,
    peers: HashMap<u64, Peer>,
    connecting: HashMap<u64, (SocketAddr, bool)>,
    next_id: u64,
    known: HashMap<SocketAddr, Known>,
    banned: HashSet<IpAddr>,
    strikes: HashMap<IpAddr, u8>,
    tracker_tasks: Vec<JoinHandle<()>>,
    tracker_status: Arc<Mutex<Vec<TrackerStatus>>>,
    completed_notify: Arc<Notify>,
    reannounce_notify: Arc<Notify>,
    meta: MetaFetch,
    added_at: u64,
    completed_at: u64,
    last_down: u64,
    last_up: u64,
    down_rate: f64,
    up_rate: f64,
    tick_n: u64,
    dirty: bool,
    last_dht: Option<Instant>,
    optimistic: Option<u64>,
    init_have: Option<Vec<u8>>,
}

pub fn spawn(ctx: Arc<SessionCtx>, init: TorrentInit) -> TorrentHandle {
    let (tx, rx) = mpsc::channel(8192);
    let snap = Arc::new(RwLock::new(Snapshot::default()));
    let shared = Arc::new(TorrentShared {
        have: RwLock::new(Bitfield::new(0)),
        storage: RwLock::new(None),
        info: RwLock::new(None),
        downloaded: AtomicU64::new(init.downloaded),
        uploaded: AtomicU64::new(init.uploaded),
        left: AtomicU64::new(u64::MAX >> 1),
    });
    let now = Instant::now();
    let mut t = Torrent {
        ctx,
        ih: init.info_hash,
        rx,
        tx: tx.clone(),
        shared,
        snap: snap.clone(),
        name: init.name,
        comment: init.comment,
        save_path: init.save_path,
        trackers: init.trackers,
        info: None,
        info_bytes: None,
        storage: None,
        picker: None,
        have: Bitfield::new(0),
        file_prio: init.file_prio,
        sequential: init.sequential,
        paused: init.paused,
        active: false,
        error: None,
        checking: None,
        check_gen: 0,
        peers: HashMap::new(),
        connecting: HashMap::new(),
        next_id: 1,
        known: HashMap::new(),
        banned: HashSet::new(),
        strikes: HashMap::new(),
        tracker_tasks: Vec::new(),
        tracker_status: Arc::new(Mutex::new(Vec::new())),
        completed_notify: Arc::new(Notify::new()),
        reannounce_notify: Arc::new(Notify::new()),
        meta: MetaFetch::default(),
        added_at: init.added_at,
        completed_at: init.completed_at,
        last_down: init.downloaded,
        last_up: init.uploaded,
        down_rate: 0.0,
        up_rate: 0.0,
        tick_n: 0,
        dirty: true,
        last_dht: None,
        optimistic: None,
        init_have: init.have,
    };
    for a in init.peers {
        t.known.insert(a, Known { seed: false, fails: 0, next_try: now, connected: false });
    }
    if let Some((info, raw)) = init.meta {
        t.info = Some(info);
        t.info_bytes = Some(raw);
    }
    t.publish();
    tokio::spawn(t.run());
    TorrentHandle { info_hash: init.info_hash, tx, snap }
}

fn piece_prios(info: &Info, file_prio: &[u8]) -> Vec<u8> {
    let mut p = vec![0u8; info.num_pieces()];
    for (f, &pr) in info.files.iter().zip(file_prio) {
        if f.length == 0 || pr == 0 {
            continue;
        }
        let a = (f.offset / info.piece_length) as usize;
        let b = ((f.offset + f.length - 1) / info.piece_length) as usize;
        for x in &mut p[a..=b] {
            *x = (*x).max(pr);
        }
    }
    p
}

fn client_name(id: &Id20) -> String {
    if id[0] == b'-' && id[7] == b'-' {
        let code = std::str::from_utf8(&id[1..3]).unwrap_or("");
        let name = match code {
            "qB" => "qBittorrent",
            "TR" => "Transmission",
            "UT" => "µTorrent",
            "UM" => "µTorrent Mac",
            "LT" => "libtorrent",
            "lt" => "rTorrent",
            "DE" => "Deluge",
            "AZ" => "Vuze",
            "BI" => "BiglyBT",
            "BC" => "bitcruncher",
            "BT" => "BitTorrent",
            "FD" => "Free Download Manager",
            "TX" => "Tixati",
            "WW" => "WebTorrent",
            "RQ" => "rqbit",
            "KT" => "KTorrent",
            "AR" => "aria2",
            "A2" => "aria2",
            "FL" => "Flud",
            "XL" => "Xunlei",
            "SD" => "Thunder",
            "BE" => "BitTorrent SDK",
            _ => "",
        };
        let ver: String = id[3..7].iter().map(|c| (*c as char).to_string()).collect::<Vec<_>>().join(".");
        if name.is_empty() {
            return format!("{code} {ver}");
        }
        return format!("{name} {ver}");
    }
    if id.starts_with(b"M") && id[2] == b'-' {
        return "BitTorrent Mainline".into();
    }
    "Unknown".into()
}

impl Torrent {
    async fn run(mut self) {
        self.init();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                ev = self.rx.recv() => {
                    let Some(ev) = ev else { break };
                    if self.on_ev(ev) {
                        return;
                    }
                    for _ in 0..512 {
                        match self.rx.try_recv() {
                            Ok(ev) => {
                                if self.on_ev(ev) {
                                    return;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                _ = tick.tick() => self.tick(),
            }
        }
    }

    fn init(&mut self) {
        if let Some(info) = self.info.clone() {
            self.setup_storage(&info);
            let resumed = self.init_have.take().and_then(|b| Bitfield::from_bytes(&b, info.num_pieces()));
            match resumed {
                Some(h) => self.set_have(h),
                None if self.storage.as_ref().unwrap().any_exists() => self.start_check(),
                None => self.set_have(Bitfield::new(info.num_pieces())),
            }
        }
        if !self.paused {
            self.activate();
        }
        self.publish();
    }

    fn setup_storage(&mut self, info: &Arc<Info>) {
        if self.file_prio.len() != info.files.len() {
            self.file_prio = vec![1; info.files.len()];
        }
        let st = Arc::new(Storage::new(self.save_path.clone(), info));
        *self.shared.storage.write() = Some(st.clone());
        *self.shared.info.write() = Some(info.clone());
        self.storage = Some(st);
        self.name = info.name.clone();
    }

    /// Install a verified have-set and (re)build the picker.
    fn set_have(&mut self, have: Bitfield) {
        let info = self.info.clone().unwrap();
        let mut picker = Picker::new(&info, &have, piece_prios(&info, &self.file_prio));
        picker.sequential = self.sequential;
        for p in self.peers.values() {
            if let Some(bf) = &p.bf {
                picker.add_peer(bf);
            }
        }
        self.shared.left.store(picker.left_bytes(), Ordering::Relaxed);
        *self.shared.have.write() = have.clone();
        self.have = have;
        self.picker = Some(picker);
        self.dirty = true;
    }

    fn is_complete(&self) -> bool {
        self.picker.as_ref().is_some_and(|p| p.remaining() == 0)
    }

    fn can_connect(&self) -> bool {
        self.active && self.checking.is_none() && self.error.is_none()
    }

    fn activate(&mut self) {
        if self.active {
            return;
        }
        self.active = true;
        self.error = None;
        self.last_dht = None;
        self.start_trackers();
    }

    fn deactivate(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        self.close_all_peers();
        self.stop_trackers(true);
    }

    fn close_all_peers(&mut self) {
        for p in self.peers.values_mut() {
            p.closing = true;
            let _ = p.tx.send(PeerCmd::Close);
        }
    }

    fn close_peer(&mut self, id: u64) {
        if let Some(p) = self.peers.get_mut(&id) {
            p.closing = true;
            let _ = p.tx.send(PeerCmd::Close);
        }
    }

    // ---------------------------------------------------------------- trackers

    fn start_trackers(&mut self) {
        self.stop_trackers(false);
        let mut st = self.tracker_status.lock();
        st.clear();
        for (i, url) in self.trackers.iter().enumerate() {
            st.push(TrackerStatus { url: url.clone(), status: "updating".into(), ..Default::default() });
            self.tracker_tasks.push(tokio::spawn(tracker_loop(
                i,
                url.clone(),
                self.ctx.clone(),
                self.shared.clone(),
                self.ih,
                self.tx.clone(),
                self.tracker_status.clone(),
                self.completed_notify.clone(),
                self.reannounce_notify.clone(),
            )));
        }
    }

    fn stop_trackers(&mut self, announce_stopped: bool) {
        for t in self.tracker_tasks.drain(..) {
            t.abort();
        }
        let mut st = self.tracker_status.lock();
        for s in st.iter_mut() {
            if announce_stopped && s.status == "working" {
                let (url, ctx, req) = (s.url.clone(), self.ctx.clone(), self.announce_req(Event::Stopped));
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(Duration::from_secs(4), tracker::announce(&url, &req, &ctx.http)).await;
                });
            }
            s.status = "stopped".into();
            s.next_announce = 0;
        }
    }

    fn announce_req(&self, event: Event) -> AnnounceReq {
        announce_req(&self.ctx, &self.shared, self.ih, event)
    }

    // ---------------------------------------------------------------- events

    fn on_ev(&mut self, ev: Ev) -> bool {
        match ev {
            Ev::PeerMsg { id, msg } => self.on_msg(id, msg),
            Ev::PeerConnected { id, peer_id, reserved, tx, counters, encrypted } => self.on_connected(id, peer_id, reserved, tx, counters, encrypted),
            Ev::PeerClosed { id, err } => self.on_closed(id, &err),
            Ev::Peers { addrs } => self.add_candidates(addrs),
            Ev::Incoming { conn, addr, reserved, peer_id } => {
                let max = self.ctx.settings.read().max_peers_per_torrent;
                if self.can_connect() && self.peers.len() + self.connecting.len() < max + 8 && !self.banned.contains(&addr.ip()) {
                    self.spawn_peer(addr, Some((conn, reserved, peer_id)));
                }
            }
            Ev::PieceVerified { index, ok, err } => self.on_verified(index, ok, err),
            Ev::CheckDone { gen, have } => {
                if gen == self.check_gen {
                    self.checking = None;
                    self.set_have(have);
                    if self.is_complete() && self.completed_at == 0 {
                        self.completed_at = now_unix();
                    }
                    self.save_resume();
                    self.publish();
                }
            }
            Ev::Pause => {
                self.paused = true;
                self.deactivate();
                self.save_resume();
                self.publish();
            }
            Ev::Resume => {
                self.paused = false;
                self.error = None;
                self.activate();
                self.save_resume();
                self.publish();
            }
            Ev::Recheck => {
                if self.info.is_some() {
                    self.start_check();
                    self.publish();
                }
            }
            Ev::Reannounce => {
                self.reannounce_notify.notify_waiters();
                self.last_dht = None;
            }
            Ev::SetFilePrio(p) => {
                if let Some(info) = self.info.clone() {
                    if p.len() == info.files.len() {
                        self.file_prio = p.iter().map(|x| (*x).min(2)).collect();
                        if let Some(picker) = self.picker.as_mut() {
                            let was_complete = picker.remaining() == 0;
                            picker.set_priorities(piece_prios(&info, &self.file_prio));
                            self.shared.left.store(picker.left_bytes(), Ordering::Relaxed);
                            if was_complete && picker.remaining() > 0 {
                                self.completed_at = 0;
                            }
                            let ids: Vec<u64> = self.peers.keys().copied().collect();
                            for id in ids {
                                self.update_interest(id);
                            }
                            if !was_complete && self.is_complete() {
                                self.on_complete();
                            }
                        }
                        self.save_resume();
                        self.publish();
                    }
                }
            }
            Ev::SetSequential(s) => {
                self.sequential = s;
                if let Some(p) = self.picker.as_mut() {
                    p.sequential = s;
                }
                self.save_resume();
                self.publish();
            }
            Ev::AddTrackers(list) => {
                let mut changed = false;
                for t in list {
                    if !self.trackers.contains(&t) {
                        self.trackers.push(t);
                        changed = true;
                    }
                }
                if changed {
                    if self.active {
                        self.start_trackers();
                    }
                    self.save_resume();
                }
            }
            Ev::Remove { delete_data, done } => {
                self.deactivate();
                if let Some(j) = &self.checking {
                    j.cancel.store(true, Ordering::Relaxed);
                }
                let base = self.ctx.data_dir.join("torrents").join(hex(&self.ih));
                let _ = std::fs::remove_file(base.with_extension("json"));
                let _ = std::fs::remove_file(base.with_extension("torrent"));
                if let Some(st) = self.storage.take() {
                    if delete_data {
                        let _ = tokio::task::spawn_blocking(move || st.delete_files());
                    } else {
                        st.close_all();
                    }
                }
                let _ = done.send(());
                return true;
            }
            Ev::Shutdown { done } => {
                self.deactivate();
                self.save_resume();
                let _ = done.send(());
                return true;
            }
        }
        false
    }

    fn add_candidates(&mut self, addrs: Vec<SocketAddr>) {
        let now = Instant::now();
        for a in addrs {
            let a = canonical(a);
            if a.port() == 0 || a.ip().is_unspecified() || a.ip().is_multicast() || self.banned.contains(&a.ip()) {
                continue;
            }
            if self.known.len() >= MAX_KNOWN {
                break;
            }
            self.known.entry(a).or_insert(Known { seed: false, fails: 0, next_try: now, connected: false });
        }
    }

    fn spawn_peer(&mut self, addr: SocketAddr, incoming: Option<(Conn, [u8; 8], Id20)>) {
        let id = self.next_id;
        self.next_id += 1;
        self.connecting.insert(id, (addr, incoming.is_some()));
        self.ctx.conns.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(peer::run(PeerArgs {
            id,
            addr,
            info_hash: self.ih,
            our_id: self.ctx.peer_id,
            ev: self.tx.clone(),
            shared: self.shared.clone(),
            dl: self.ctx.dl.clone(),
            ul: self.ctx.ul.clone(),
            incoming,
            encryption: self.ctx.settings.read().encryption,
        }));
    }

    fn connect_more(&mut self) {
        if !self.can_connect() {
            return;
        }
        let (max, global) = {
            let s = self.ctx.settings.read();
            (s.max_peers_per_torrent, s.max_connections)
        };
        // Seeds only need a modest outgoing set; leechers come to us.
        let complete = self.is_complete();
        let max = if complete { max / 2 } else { max };
        let have = self.peers.len() + self.connecting.len();
        let outgoing = self.connecting.values().filter(|c| !c.1).count();
        let mut want = max.saturating_sub(have).min(MAX_HALF_OPEN.saturating_sub(outgoing));
        want = want.min(global.saturating_sub(self.ctx.conns.load(Ordering::Relaxed)));
        if want == 0 {
            return;
        }
        let now = Instant::now();
        let connecting: HashSet<SocketAddr> = self.connecting.values().map(|c| c.0).collect();
        let mut cands: Vec<(u8, SocketAddr)> = self
            .known
            .iter()
            .filter(|(a, k)| !k.connected && k.next_try <= now && !(complete && k.seed) && !connecting.contains(a))
            .map(|(a, k)| (k.fails, *a))
            .collect();
        if cands.len() > want {
            cands.select_nth_unstable_by_key(want - 1, |c| c.0);
            cands.truncate(want);
        }
        for (_, addr) in cands {
            if let Some(k) = self.known.get_mut(&addr) {
                k.next_try = now + Duration::from_secs(60);
            }
            self.spawn_peer(addr, None);
        }
    }

    fn on_connected(&mut self, id: u64, peer_id: Id20, reserved: [u8; 8], tx: mpsc::UnboundedSender<PeerCmd>, counters: Arc<PeerCounters>, encrypted: bool) {
        let Some((addr, incoming)) = self.connecting.remove(&id) else {
            let _ = tx.send(PeerCmd::Close);
            return;
        };
        let now = Instant::now();
        let dup = self.peers.values().any(|p| p.peer_id == peer_id && !p.closing);
        let n = self.info.as_ref().map(|i| i.num_pieces());
        let mut p = Peer {
            addr,
            incoming,
            peer_id,
            tx,
            counters,
            fast: reserved[7] & 0x04 != 0,
            bf: n.map(Bitfield::new),
            have_count: 0,
            raw_bf: None,
            early_haves: Vec::new(),
            have_all: false,
            peer_choking: true,
            peer_interested: false,
            am_choking: true,
            am_interested: false,
            inflight: VecDeque::new(),
            last_block: now,
            snubbed: false,
            last_down: 0,
            last_up: 0,
            down_rate: 0.0,
            up_rate: 0.0,
            ut_metadata: 0,
            ut_pex: 0,
            reqq: 250,
            client: client_name(&peer_id),
            listen_port: 0,
            pex_sent: HashSet::new(),
            pex_at: now + Duration::from_secs(rand::thread_rng().gen_range(5..20)),
            connected_at: now,
            closing: false,
            encrypted,
        };
        if dup || !self.can_connect() {
            p.closing = true;
            let _ = p.tx.send(PeerCmd::Close);
            self.peers.insert(id, p);
            return;
        }
        if !incoming {
            if let Some(k) = self.known.get_mut(&addr) {
                k.connected = true;
                k.fails = 0;
            }
        }
        // Bitfield first (spec), then the extension handshake.
        if n.is_some() {
            let count = self.have.count();
            if p.fast && count == self.have.len() {
                p.send(Msg::HaveAll);
            } else if p.fast && count == 0 {
                p.send(Msg::HaveNone);
            } else if count > 0 {
                p.send(Msg::Bitfield(Bytes::copy_from_slice(self.have.bytes())));
            }
        } else if p.fast {
            p.send(Msg::HaveNone);
        }
        if reserved[5] & 0x10 != 0 {
            p.send(Msg::Extended { id: 0, payload: self.ext_handshake(addr) });
        }
        if reserved[7] & 0x01 != 0 && self.ctx.dht.read().is_some() && !self.is_private() {
            p.send(Msg::Port(self.ctx.listen_port.load(Ordering::Relaxed)));
        }
        self.peers.insert(id, p);
    }

    fn is_private(&self) -> bool {
        self.info.as_ref().is_some_and(|i| i.private)
    }

    fn ext_handshake(&self, peer: SocketAddr) -> Bytes {
        let mut m = BVal::dict([("ut_metadata", BVal::Int(UT_METADATA as i64))]);
        if !self.is_private() {
            m.insert("ut_pex", BVal::Int(UT_PEX as i64));
        }
        let mut d = BVal::dict([
            ("m", m),
            ("v", BVal::s(concat!("bitcruncher ", env!("CARGO_PKG_VERSION")))),
            ("reqq", BVal::Int(600)),
            ("p", BVal::Int(self.ctx.listen_port.load(Ordering::Relaxed) as i64)),
        ]);
        if let Some(raw) = &self.info_bytes {
            d.insert("metadata_size", BVal::Int(raw.len() as i64));
        }
        match peer.ip() {
            IpAddr::V4(ip) => d.insert("yourip", BVal::b(&ip.octets())),
            IpAddr::V6(ip) => d.insert("yourip", BVal::b(&ip.octets())),
        }
        d.to_vec().into()
    }

    fn on_closed(&mut self, id: u64, err: &str) {
        self.ctx.conns.fetch_sub(1, Ordering::Relaxed);
        let now = Instant::now();
        if let Some((addr, incoming)) = self.connecting.remove(&id) {
            if !incoming {
                if let Some(k) = self.known.get_mut(&addr) {
                    k.fails = if err == "self" { 200 } else { k.fails.saturating_add(1) };
                    let backoff = if k.fails >= 200 { 86400 * 30 } else { (60u64 << k.fails.min(6)).min(3600) };
                    k.next_try = now + Duration::from_secs(backoff);
                    if k.fails >= 4 && k.fails < 200 && self.known.len() > 500 {
                        self.known.remove(&addr);
                    }
                }
            }
            return;
        }
        let Some(p) = self.peers.remove(&id) else { return };
        if let Some(picker) = self.picker.as_mut() {
            for (pi, b) in &p.inflight {
                picker.release(*pi, *b);
            }
            if let Some(bf) = &p.bf {
                picker.remove_peer(bf);
            }
        }
        if !p.incoming {
            if let Some(k) = self.known.get_mut(&p.addr) {
                k.connected = false;
                let useful = p.counters.down.load(Ordering::Relaxed) > 0;
                k.next_try = now + Duration::from_secs(if useful { 20 } else { 300 });
            }
        }
        if self.optimistic == Some(id) {
            self.optimistic = None;
        }
    }

    // ---------------------------------------------------------------- peer messages

    fn on_msg(&mut self, id: u64, msg: Msg) {
        let Some(p) = self.peers.get_mut(&id) else { return };
        if p.closing {
            return;
        }
        match msg {
            Msg::Piece { index, begin, data } => self.on_block(id, index, begin, data),
            Msg::Have(i) => {
                let Some(bf) = p.bf.as_mut() else {
                    if p.early_haves.len() < 1 << 20 {
                        p.early_haves.push(i);
                    }
                    return;
                };
                let i = i as usize;
                if i >= bf.len() {
                    return self.close_peer(id);
                }
                if !bf.get(i) {
                    bf.set(i);
                    p.have_count += 1;
                    if let Some(picker) = self.picker.as_mut() {
                        picker.inc(i);
                        if !p.am_interested && picker.wants(i) {
                            p.am_interested = true;
                            p.send(Msg::Interested);
                        }
                        if !p.peer_choking && p.inflight.is_empty() {
                            self.fill_requests(id);
                        }
                    }
                }
            }
            Msg::Bitfield(raw) => match self.info.as_ref().map(|i| i.num_pieces()) {
                Some(n) => match Bitfield::from_bytes(&raw, n) {
                    Some(bf) => self.set_peer_bitfield(id, bf),
                    None => self.close_peer(id),
                },
                None => p.raw_bf = Some(raw),
            },
            Msg::HaveAll => match self.info.as_ref().map(|i| i.num_pieces()) {
                Some(n) => self.set_peer_bitfield(id, Bitfield::full(n)),
                None => p.have_all = true,
            },
            Msg::HaveNone => {}
            Msg::Choke => {
                p.peer_choking = true;
                if let Some(picker) = self.picker.as_mut() {
                    for (pi, b) in p.inflight.drain(..) {
                        picker.release(pi, b);
                    }
                }
            }
            Msg::Unchoke => {
                p.peer_choking = false;
                self.fill_requests(id);
            }
            Msg::Interested => {
                p.peer_interested = true;
                let slots = self.ctx.settings.read().upload_slots.max(2);
                if p.am_choking && self.peers.values().filter(|p| !p.am_choking).count() < slots {
                    let p = self.peers.get_mut(&id).unwrap();
                    p.am_choking = false;
                    p.send(Msg::Unchoke);
                }
            }
            Msg::NotInterested => {
                p.peer_interested = false;
                if !p.am_choking {
                    p.am_choking = true;
                    p.send(Msg::Choke);
                }
            }
            Msg::Reject { index, begin, .. } => {
                let key = (index, begin / BLOCK);
                if let Some(pos) = p.inflight.iter().position(|x| *x == key) {
                    p.inflight.remove(pos);
                    if let Some(picker) = self.picker.as_mut() {
                        picker.release(key.0, key.1);
                    }
                }
            }
            Msg::Extended { id: ext, payload } => self.on_extended(id, ext, payload),
            Msg::Port(port) => {
                let ip = p.addr.ip();
                if port != 0 && !self.is_private() {
                    if let Some(dht) = self.ctx.dht.read().as_ref() {
                        dht.add_node(SocketAddr::new(ip, port));
                    }
                }
            }
            _ => {}
        }
    }

    fn set_peer_bitfield(&mut self, id: u64, bf: Bitfield) {
        let Some(p) = self.peers.get_mut(&id) else { return };
        if let Some(picker) = self.picker.as_mut() {
            if let Some(old) = &p.bf {
                picker.remove_peer(old);
            }
            picker.add_peer(&bf);
        }
        p.have_count = bf.count();
        let is_seed = bf.len() > 0 && p.have_count == bf.len();
        let (addr, incoming) = (p.addr, p.incoming);
        p.bf = Some(bf);
        if is_seed {
            if !incoming {
                if let Some(k) = self.known.get_mut(&addr) {
                    k.seed = true;
                }
            }
            if self.is_complete() {
                return self.close_peer(id); // two seeds have nothing to say to each other
            }
        }
        self.update_interest(id);
        self.fill_requests(id);
    }

    fn update_interest(&mut self, id: u64) {
        let (Some(picker), Some(p)) = (self.picker.as_ref(), self.peers.get_mut(&id)) else { return };
        let Some(bf) = &p.bf else { return };
        let want = if p.have_count == bf.len() { picker.remaining() > 0 } else { picker.wants_from(bf) };
        if want != p.am_interested {
            p.am_interested = want;
            p.send(if want { Msg::Interested } else { Msg::NotInterested });
        }
    }

    fn fill_requests(&mut self, id: u64) {
        let (Some(picker), Some(p)) = (self.picker.as_mut(), self.peers.get_mut(&id)) else { return };
        if p.peer_choking || !p.am_interested || p.closing {
            return;
        }
        let Some(bf) = &p.bf else { return };
        let target = p.target(picker.sequential);
        if p.inflight.len() * 4 > target * 3 {
            return;
        }
        let mut out = Vec::with_capacity(target);
        picker.pick(bf, &p.inflight, target - p.inflight.len(), &mut out);
        if out.is_empty() {
            if p.inflight.is_empty() && !picker.wants_from(bf) {
                p.am_interested = false;
                p.send(Msg::NotInterested);
            }
            return;
        }
        if p.inflight.is_empty() {
            p.last_block = Instant::now();
        }
        for (piece, block) in out {
            let (begin, length) = picker.block_range(piece, block);
            p.send(Msg::Request { index: piece, begin, length });
            p.inflight.push_back((piece, block));
        }
    }

    fn on_block(&mut self, id: u64, index: u32, begin: u32, data: Bytes) {
        let (Some(picker), Some(p)) = (self.picker.as_mut(), self.peers.get_mut(&id)) else { return };
        p.last_block = Instant::now();
        p.snubbed = false;
        let key = (index, begin / BLOCK);
        if p.inflight.front() == Some(&key) {
            p.inflight.pop_front();
        } else if let Some(pos) = p.inflight.iter().position(|x| *x == key) {
            p.inflight.remove(pos);
        }
        let res = picker.on_block(index, begin, &data, id);
        let dup = match res {
            BlockResult::Invalid | BlockResult::Duplicate => false,
            BlockResult::Accepted { dup } => dup,
            BlockResult::Complete { buf, dup } => {
                let info = self.info.clone().unwrap();
                let storage = self.storage.clone().unwrap();
                let tx = self.tx.clone();
                tokio::task::spawn_blocking(move || {
                    let ok = sha1_of(&buf) == info.piece_hash(index as usize);
                    let err = if ok { storage.write(index as u64 * info.piece_length, &buf).err().map(|e| e.to_string()) } else { None };
                    let _ = tx.blocking_send(Ev::PieceVerified { index, ok, err });
                });
                dup
            }
        };
        if dup {
            // Endgame: someone else was asked for the same block.
            let length = data.len() as u32;
            for (oid, o) in self.peers.iter_mut() {
                if *oid == id {
                    continue;
                }
                if let Some(pos) = o.inflight.iter().position(|x| *x == key) {
                    o.inflight.remove(pos);
                    o.send(Msg::Cancel { index, begin, length });
                }
            }
        }
        self.fill_requests(id);
    }

    fn on_verified(&mut self, index: u32, ok: bool, err: Option<String>) {
        let Some(picker) = self.picker.as_mut() else { return };
        if picker.state(index as usize) != PState::Verifying {
            return;
        }
        if let Some(e) = err {
            picker.mark_failed(index);
            log!("{}: disk error: {e}", self.name);
            self.error = Some(format!("Disk error: {e}"));
            self.deactivate();
            self.publish();
            return;
        }
        if !ok {
            let who = picker.mark_failed(index);
            log!("{}: piece {index} failed hash check", self.name);
            for id in &who {
                if let Some(p) = self.peers.get(id) {
                    let ip = p.addr.ip();
                    let s = self.strikes.entry(ip).or_insert(0);
                    *s += if who.len() == 1 { 2 } else { 1 };
                    if *s >= 4 {
                        self.banned.insert(ip);
                        self.close_peer(*id);
                    }
                }
            }
            return;
        }
        picker.mark_have(index);
        self.shared.left.store(picker.left_bytes(), Ordering::Relaxed);
        self.have.set(index as usize);
        self.shared.have.write().set(index as usize);
        self.dirty = true;
        for p in self.peers.values() {
            if !p.closing && p.bf.as_ref().is_some_and(|b| !b.get(index as usize)) {
                p.send(Msg::Have(index));
            }
        }
        if self.is_complete() {
            self.on_complete();
        }
    }

    fn on_complete(&mut self) {
        self.completed_at = now_unix();
        self.completed_notify.notify_waiters();
        log!("{}: download complete", self.name);
        if let Some(st) = self.storage.clone() {
            tokio::task::spawn_blocking(move || {
                st.create_empty_files();
                // Seeding only reads: give up write access so other programs can open the files.
                st.release_writers(Duration::ZERO);
            });
        }
        for p in self.peers.values_mut() {
            if p.am_interested {
                p.am_interested = false;
                p.send(Msg::NotInterested);
            }
        }
        if self.ctx.settings.read().notify_on_complete {
            crate::os::notify("Download complete", &self.name);
        }
        self.save_resume();
        self.publish();
    }

    // ---------------------------------------------------------------- extensions

    fn on_extended(&mut self, id: u64, ext: u8, payload: Bytes) {
        match ext {
            0 => {
                let Ok(v) = bencode::parse(&payload) else { return };
                let Some(p) = self.peers.get_mut(&id) else { return };
                if let Some(m) = v.get("m") {
                    p.ut_metadata = m.get_int("ut_metadata").unwrap_or(0).clamp(0, 255) as u8;
                    p.ut_pex = m.get_int("ut_pex").unwrap_or(0).clamp(0, 255) as u8;
                }
                if let Some(r) = v.get_int("reqq") {
                    p.reqq = r.clamp(1, 2000) as usize;
                }
                if let Some(c) = v.get_str("v") {
                    p.client = c.chars().filter(|c| !c.is_control()).take(40).collect();
                }
                if let Some(port) = v.get_int("p") {
                    p.listen_port = port.clamp(0, 65535) as u16;
                }
                if self.info.is_none() && p.ut_metadata != 0 {
                    let size = v.get_int("metadata_size").unwrap_or(0) as usize;
                    if size > 0 && size <= MAX_METADATA && self.meta.size == 0 {
                        let n = size.div_ceil(16384);
                        self.meta = MetaFetch { size, pieces: vec![None; n], req: vec![None; n] };
                    }
                    self.request_metadata();
                }
            }
            UT_METADATA => self.on_ut_metadata(id, payload),
            UT_PEX => {
                if self.is_private() || !self.ctx.settings.read().pex {
                    return;
                }
                let Ok(v) = bencode::parse(&payload) else { return };
                let mut addrs = Vec::new();
                if let Some(b) = v.get_bytes("added") {
                    addrs.extend(parse_compact4(b));
                }
                if let Some(b) = v.get_bytes("added6") {
                    addrs.extend(parse_compact6(b));
                }
                addrs.truncate(200);
                self.add_candidates(addrs);
            }
            _ => {}
        }
    }

    fn request_metadata(&mut self) {
        if self.info.is_some() || self.meta.size == 0 {
            return;
        }
        let peers: Vec<(&mpsc::UnboundedSender<PeerCmd>, u8)> =
            self.peers.values().filter(|p| p.ut_metadata != 0 && !p.closing).map(|p| (&p.tx, p.ut_metadata)).collect();
        if peers.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut rng = rand::thread_rng();
        for i in 0..self.meta.pieces.len() {
            if self.meta.pieces[i].is_some() || self.meta.req[i].is_some_and(|t| now.duration_since(t) < Duration::from_secs(6)) {
                continue;
            }
            let (tx, ext) = peers[rng.gen_range(0..peers.len())];
            let payload = BVal::dict([("msg_type", BVal::Int(0)), ("piece", BVal::Int(i as i64))]).to_vec();
            let _ = tx.send(PeerCmd::Send(Msg::Extended { id: ext, payload: payload.into() }));
            self.meta.req[i] = Some(now);
        }
    }

    fn on_ut_metadata(&mut self, id: u64, payload: Bytes) {
        let Ok((v, used)) = bencode::parse_prefix(&payload) else { return };
        let (Some(ty), Some(piece)) = (v.get_int("msg_type"), v.get_int("piece")) else { return };
        if piece < 0 {
            return;
        }
        let piece = piece as usize;
        match ty {
            0 => {
                let Some(p) = self.peers.get(&id) else { return };
                if p.ut_metadata == 0 {
                    return;
                }
                let start = piece * 16384;
                let payload = match &self.info_bytes {
                    Some(raw) if start < raw.len() => {
                        let end = (start + 16384).min(raw.len());
                        let mut out = BVal::dict([
                            ("msg_type", BVal::Int(1)),
                            ("piece", BVal::Int(piece as i64)),
                            ("total_size", BVal::Int(raw.len() as i64)),
                        ])
                        .to_vec();
                        out.extend_from_slice(&raw[start..end]);
                        out
                    }
                    _ => BVal::dict([("msg_type", BVal::Int(2)), ("piece", BVal::Int(piece as i64))]).to_vec(),
                };
                p.send(Msg::Extended { id: p.ut_metadata, payload: payload.into() });
            }
            1 => {
                if self.info.is_some() || piece >= self.meta.pieces.len() {
                    return;
                }
                let data = payload.slice(used..);
                let expect = (self.meta.size - piece * 16384).min(16384);
                if data.len() != expect {
                    return;
                }
                self.meta.pieces[piece] = Some(data);
                if self.meta.pieces.iter().all(|p| p.is_some()) {
                    let mut raw = Vec::with_capacity(self.meta.size);
                    for p in self.meta.pieces.drain(..) {
                        raw.extend_from_slice(&p.unwrap());
                    }
                    self.meta = MetaFetch::default();
                    if sha1_of(&raw) == self.ih {
                        match Info::parse(&raw) {
                            Ok(info) => self.on_metadata(Arc::new(info), raw.into()),
                            Err(e) => {
                                self.error = Some(format!("Invalid metadata: {e}"));
                                self.deactivate();
                            }
                        }
                    } else {
                        log!("{}: metadata hash mismatch, retrying", self.name);
                    }
                }
            }
            2 => {
                if let Some(r) = self.meta.req.get_mut(piece) {
                    *r = None;
                }
            }
            _ => {}
        }
    }

    fn on_metadata(&mut self, info: Arc<Info>, raw: Bytes) {
        log!("{}: got metadata ({} pieces, {} files)", info.name, info.num_pieces(), info.files.len());
        let dir = self.ctx.data_dir.join("torrents");
        let _ = std::fs::write(dir.join(format!("{}.torrent", hex(&self.ih))), metainfo::build_torrent(&raw, &self.trackers));
        self.info = Some(info.clone());
        self.info_bytes = Some(raw);
        self.setup_storage(&info);
        let n = info.num_pieces();
        let mut bad = Vec::new();
        for (id, p) in self.peers.iter_mut() {
            let mut bf = if p.have_all {
                Bitfield::full(n)
            } else if let Some(raw) = p.raw_bf.take() {
                match Bitfield::from_bytes(&raw, n) {
                    Some(b) => b,
                    None => {
                        bad.push(*id);
                        Bitfield::new(n)
                    }
                }
            } else {
                Bitfield::new(n)
            };
            for h in p.early_haves.drain(..) {
                bf.set(h as usize);
            }
            p.have_count = bf.count();
            p.bf = Some(bf);
        }
        for id in bad {
            self.close_peer(id);
        }
        if self.storage.as_ref().unwrap().any_exists() {
            self.start_check();
        } else {
            self.set_have(Bitfield::new(n));
            let ids: Vec<u64> = self.peers.keys().copied().collect();
            for id in ids {
                self.update_interest(id);
                self.fill_requests(id);
            }
        }
        self.save_resume();
        self.publish();
    }

    fn send_pex(&mut self) {
        if self.is_private() || !self.ctx.settings.read().pex {
            return;
        }
        let now = Instant::now();
        let all: Vec<(u64, SocketAddr)> = self.peers.iter().filter(|(_, p)| !p.closing).filter_map(|(id, p)| p.pex_addr().map(|a| (*id, a))).collect();
        for (id, p) in self.peers.iter_mut() {
            if p.ut_pex == 0 || p.closing || now < p.pex_at {
                continue;
            }
            p.pex_at = now + Duration::from_secs(60);
            let cur: HashSet<SocketAddr> = all.iter().filter(|(i, _)| i != id).map(|(_, a)| *a).take(100).collect();
            let added: Vec<SocketAddr> = cur.difference(&p.pex_sent).copied().take(50).collect();
            let dropped: Vec<SocketAddr> = p.pex_sent.difference(&cur).copied().take(50).collect();
            if added.is_empty() && dropped.is_empty() {
                continue;
            }
            let pack = |list: &[SocketAddr], v6: bool| {
                let mut out = Vec::new();
                for a in list {
                    match a.ip() {
                        IpAddr::V4(ip) if !v6 => {
                            out.extend_from_slice(&ip.octets());
                            out.extend_from_slice(&a.port().to_be_bytes());
                        }
                        IpAddr::V6(ip) if v6 => {
                            out.extend_from_slice(&ip.octets());
                            out.extend_from_slice(&a.port().to_be_bytes());
                        }
                        _ => {}
                    }
                }
                out
            };
            let a4 = pack(&added, false);
            let a6 = pack(&added, true);
            let msg = BVal::dict([
                ("added", BVal::Bytes(a4.clone())),
                ("added.f", BVal::Bytes(vec![0; a4.len() / 6])),
                ("added6", BVal::Bytes(a6.clone())),
                ("added6.f", BVal::Bytes(vec![0; a6.len() / 18])),
                ("dropped", BVal::Bytes(pack(&dropped, false))),
                ("dropped6", BVal::Bytes(pack(&dropped, true))),
            ]);
            p.send(Msg::Extended { id: p.ut_pex, payload: msg.to_vec().into() });
            for a in added {
                p.pex_sent.insert(a);
            }
            for a in dropped {
                p.pex_sent.remove(&a);
            }
        }
    }

    // ---------------------------------------------------------------- checking

    fn start_check(&mut self) {
        let (Some(info), Some(storage)) = (self.info.clone(), self.storage.clone()) else { return };
        self.close_all_peers();
        if let Some(j) = &self.checking {
            j.cancel.store(true, Ordering::Relaxed);
        }
        self.picker = None;
        self.check_gen += 1;
        let gen = self.check_gen;
        let job = Arc::new(CheckJob { cancel: AtomicBool::new(false), done: AtomicUsize::new(0) });
        self.checking = Some(job.clone());
        let tx = self.tx.clone();
        tokio::task::spawn_blocking(move || {
            storage.close_all();
            let have = disk::check_all(&storage, &info, &job);
            if !job.cancel.load(Ordering::Relaxed) {
                let _ = tx.blocking_send(Ev::CheckDone { gen, have });
            }
        });
    }

    // ---------------------------------------------------------------- periodic

    fn tick(&mut self) {
        self.tick_n += 1;
        let now = Instant::now();
        // A file that finished inside a still-downloading torrent stops receiving writes: drop
        // its write access so other programs can open it (see disk::Handle).
        if self.tick_n % 5 == 0 {
            if let Some(st) = self.storage.clone() {
                tokio::task::spawn_blocking(move || st.release_writers(Duration::from_secs(10)));
            }
        }
        // Rates (exponential moving average over ~4s).
        let (d, u) = (self.shared.downloaded.load(Ordering::Relaxed), self.shared.uploaded.load(Ordering::Relaxed));
        self.down_rate = self.down_rate * 0.6 + (d - self.last_down) as f64 * 0.4;
        self.up_rate = self.up_rate * 0.6 + (u - self.last_up) as f64 * 0.4;
        if d != self.last_down || u != self.last_up {
            self.dirty = true;
        }
        if d == self.last_down {
            self.down_rate *= 0.4;
        }
        if u == self.last_up {
            self.up_rate *= 0.4;
        }
        self.last_down = d;
        self.last_up = u;
        for p in self.peers.values_mut() {
            let (d, u) = (p.counters.down.load(Ordering::Relaxed), p.counters.up.load(Ordering::Relaxed));
            p.down_rate = p.down_rate * 0.6 + (d - p.last_down) as f64 * 0.4;
            p.up_rate = p.up_rate * 0.6 + (u - p.last_up) as f64 * 0.4;
            p.last_down = d;
            p.last_up = u;
        }

        if self.can_connect() {
            // Snubbed peers give their requests back.
            if let Some(picker) = self.picker.as_mut() {
                for p in self.peers.values_mut() {
                    if !p.inflight.is_empty() && now.duration_since(p.last_block) > Duration::from_secs(25) {
                        for (pi, b) in p.inflight.drain(..) {
                            picker.release(pi, b);
                        }
                        p.snubbed = true;
                    }
                }
            }
            self.request_metadata();
            let seq = self.sequential;
            let ids: Vec<u64> = self
                .peers
                .iter()
                .filter(|(_, p)| !p.peer_choking && p.am_interested && p.inflight.len() * 4 <= p.target(seq) * 3)
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                self.fill_requests(id);
            }
            if self.tick_n % 10 == 1 {
                self.choke_round();
            }
            self.send_pex();
            if self.tick_n % 20 == 0 {
                self.prune_peers(now);
            }
            self.connect_more();
            self.dht_lookup(now);

            let limit = self.ctx.settings.read().seed_ratio_limit;
            if limit > 0.0 && self.is_complete() {
                if let Some(info) = &self.info {
                    if u as f64 / info.total_length as f64 >= limit {
                        log!("{}: seed ratio reached, pausing", self.name);
                        self.paused = true;
                        self.deactivate();
                        self.save_resume();
                    }
                }
            }
        }
        if self.dirty && self.tick_n % 12 == 0 {
            self.save_resume();
        }
        self.publish();
    }

    fn dht_lookup(&mut self, now: Instant) {
        if self.is_private() || !self.ctx.settings.read().dht {
            return;
        }
        let Some(dht) = self.ctx.dht.read().clone() else { return };
        if dht.node_count() < 4 {
            return;
        }
        let every = if self.is_complete() {
            900
        } else if self.peers.len() < 10 {
            45
        } else if self.peers.len() < 40 {
            180
        } else {
            600
        };
        if self.last_dht.is_some_and(|t| now.duration_since(t) < Duration::from_secs(every)) {
            return;
        }
        self.last_dht = Some(now);
        let tx = self.tx.clone();
        let port = self.ctx.listen_port.load(Ordering::Relaxed);
        dht.get_peers(
            self.ih,
            Some(port),
            Box::new(move |addrs| {
                let _ = tx.try_send(Ev::Peers { addrs });
            }),
        );
    }

    fn prune_peers(&mut self, now: Instant) {
        let complete = self.is_complete();
        let max = self.ctx.settings.read().max_peers_per_torrent;
        let crowded = self.peers.len() * 10 >= max * 9;
        let mut close = Vec::new();
        for (id, p) in &self.peers {
            if p.closing {
                continue;
            }
            let age = now.duration_since(p.connected_at);
            let is_seed = p.bf.as_ref().is_some_and(|b| p.have_count == b.len() && b.len() > 0);
            if complete && is_seed {
                close.push(*id); // two seeds have nothing to say to each other
            } else if crowded && age > Duration::from_secs(90) && !p.am_interested && !p.peer_interested {
                close.push(*id);
            } else if crowded && p.snubbed && now.duration_since(p.last_block) > Duration::from_secs(120) {
                close.push(*id);
            }
        }
        for id in close {
            self.close_peer(id);
        }
    }

    fn choke_round(&mut self) {
        let slots = self.ctx.settings.read().upload_slots.max(2);
        let seeding = self.is_complete();
        let mut cands: Vec<(u64, f64)> = self
            .peers
            .iter()
            .filter(|(_, p)| p.peer_interested && !p.closing)
            .map(|(id, p)| (*id, if seeding { p.up_rate } else { p.down_rate }))
            .collect();
        cands.shuffle(&mut rand::thread_rng());
        cands.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        let mut unchoke: HashSet<u64> = cands.iter().take(slots - 1).map(|c| c.0).collect();
        // Optimistic unchoke rotates every 30s.
        let rotate = self.tick_n % 30 == 1 || self.optimistic.is_none_or(|o| !cands.iter().any(|c| c.0 == o));
        if rotate {
            let rest: Vec<u64> = cands.iter().skip(slots - 1).map(|c| c.0).collect();
            self.optimistic = rest.choose(&mut rand::thread_rng()).copied();
        }
        if let Some(o) = self.optimistic {
            unchoke.insert(o);
        }
        for (id, p) in self.peers.iter_mut() {
            let should = unchoke.contains(id);
            if should && p.am_choking {
                p.am_choking = false;
                p.send(Msg::Unchoke);
            } else if !should && !p.am_choking {
                p.am_choking = true;
                p.send(Msg::Choke);
            }
        }
    }

    // ---------------------------------------------------------------- persistence / status

    fn save_resume(&mut self) {
        self.dirty = false;
        let r = Resume {
            info_hash: hex(&self.ih),
            name: self.name.clone(),
            save_path: self.save_path.to_string_lossy().into_owned(),
            paused: self.paused,
            have: if self.picker.is_some() { Some(base64::engine::general_purpose::STANDARD.encode(self.have.bytes())) } else { None },
            file_prio: self.file_prio.clone(),
            sequential: self.sequential,
            added_at: self.added_at,
            completed_at: self.completed_at,
            uploaded: self.shared.uploaded.load(Ordering::Relaxed),
            downloaded: self.shared.downloaded.load(Ordering::Relaxed),
            trackers: self.trackers.clone(),
            comment: self.comment.clone(),
            clean: !self.active || self.is_complete(),
        };
        let dir = self.ctx.data_dir.join("torrents");
        let path = dir.join(format!("{}.json", hex(&self.ih)));
        let tmp = dir.join(format!("{}.json.tmp", hex(&self.ih)));
        if let Ok(j) = serde_json::to_vec(&r) {
            if std::fs::write(&tmp, j).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
        }
    }

    fn publish(&mut self) {
        let complete = self.is_complete();
        let state = if self.error.is_some() {
            "error"
        } else if self.checking.is_some() {
            "checking"
        } else if self.paused {
            if complete { "completed" } else { "paused" }
        } else if self.info.is_none() {
            "metadata"
        } else if complete {
            "seeding"
        } else {
            "downloading"
        };
        let (size, pieces, piece_length, files) =
            self.info.as_ref().map(|i| (i.total_length, i.num_pieces(), i.piece_length, i.files.len())).unwrap_or((0, 0, 0, 0));
        let (wanted, left) = self.picker.as_ref().map(|p| (p.wanted_bytes(), p.left_bytes())).unwrap_or((size, size));
        let downloaded = self.shared.downloaded.load(Ordering::Relaxed);
        let uploaded = self.shared.uploaded.load(Ordering::Relaxed);
        let pieces_have = self.have.count();
        let done = if pieces > 0 && pieces_have == pieces { size } else { pieces_have as u64 * piece_length };
        let check_progress = match (&self.checking, pieces) {
            (Some(j), n) if n > 0 => j.done.load(Ordering::Relaxed) as f64 / n as f64,
            _ => 0.0,
        };
        let status = Status {
            hash: hex(&self.ih),
            name: self.name.clone(),
            state,
            error: self.error.clone(),
            paused: self.paused,
            progress: if self.picker.is_none() { 0.0 } else if wanted == 0 { 1.0 } else { (wanted - left) as f64 / wanted as f64 },
            check_progress,
            size,
            wanted,
            done,
            left,
            downloaded,
            uploaded,
            down_rate: if self.down_rate < 64.0 { 0 } else { self.down_rate as u64 },
            up_rate: if self.up_rate < 64.0 { 0 } else { self.up_rate as u64 },
            peers: self.peers.values().filter(|p| !p.closing).count(),
            seeds: self.peers.values().filter(|p| !p.closing && p.bf.as_ref().is_some_and(|b| b.len() > 0 && p.have_count == b.len())).count(),
            known_peers: self.known.len(),
            eta: if !complete && self.down_rate > 512.0 && self.picker.is_some() { Some((left as f64 / self.down_rate) as u64) } else { None },
            ratio: if size > 0 { uploaded as f64 / size as f64 } else { 0.0 },
            added_at: self.added_at,
            completed_at: self.completed_at,
            save_path: self.save_path.to_string_lossy().into_owned(),
            pieces,
            pieces_have,
            piece_length,
            files,
            sequential: self.sequential,
            private: self.is_private(),
            has_metadata: self.info.is_some(),
            magnet: metainfo::magnet_uri(&self.ih, &self.name, &self.trackers),
            comment: self.comment.clone(),
        };
        let peers = self
            .peers
            .values()
            .filter(|p| !p.closing)
            .map(|p| {
                let mut flags = String::new();
                if p.am_interested {
                    flags.push(if p.peer_choking { 'd' } else { 'D' });
                }
                if p.peer_interested {
                    flags.push(if p.am_choking { 'u' } else { 'U' });
                }
                if p.incoming {
                    flags.push('I');
                }
                if p.snubbed {
                    flags.push('S');
                }
                if p.fast {
                    flags.push('F');
                }
                if p.encrypted {
                    flags.push('E');
                }
                PeerInfo {
                    addr: p.addr.to_string(),
                    client: p.client.clone(),
                    flags,
                    progress: p.bf.as_ref().filter(|b| b.len() > 0).map(|b| p.have_count as f64 / b.len() as f64).unwrap_or(0.0),
                    down_rate: p.down_rate as u64,
                    up_rate: p.up_rate as u64,
                    downloaded: p.counters.down.load(Ordering::Relaxed),
                    uploaded: p.counters.up.load(Ordering::Relaxed),
                }
            })
            .collect();
        let trackers = self.tracker_status.lock().clone();
        let mut s = self.snap.write();
        s.status = status;
        s.peers = peers;
        s.trackers = trackers;
        if s.have.len() != self.have.bytes().len() || self.tick_n % 2 == 0 {
            s.have = self.have.bytes().to_vec();
        }
        s.info = self.info.clone();
        s.file_prio = self.file_prio.clone();
    }
}

fn announce_req(ctx: &SessionCtx, shared: &TorrentShared, ih: Id20, event: Event) -> AnnounceReq {
    AnnounceReq {
        info_hash: ih,
        peer_id: ctx.peer_id,
        port: ctx.listen_port.load(Ordering::Relaxed),
        uploaded: shared.uploaded.load(Ordering::Relaxed),
        downloaded: shared.downloaded.load(Ordering::Relaxed),
        left: shared.left.load(Ordering::Relaxed),
        event,
        numwant: if event == Event::Stopped { 0 } else { 200 },
        key: ctx.key,
    }
}

#[allow(clippy::too_many_arguments)]
async fn tracker_loop(
    i: usize,
    url: String,
    ctx: Arc<SessionCtx>,
    shared: Arc<TorrentShared>,
    ih: Id20,
    tx: mpsc::Sender<Ev>,
    status: Arc<Mutex<Vec<TrackerStatus>>>,
    completed: Arc<Notify>,
    reannounce: Arc<Notify>,
) {
    let mut event = Event::Started;
    let mut fails = 0u32;
    let set = |f: &dyn Fn(&mut TrackerStatus)| {
        if let Some(s) = status.lock().get_mut(i) {
            f(s);
        }
    };
    loop {
        set(&|s| s.status = "updating".into());
        let req = announce_req(&ctx, &shared, ih, event);
        let wait = match tracker::announce(&url, &req, &ctx.http).await {
            Ok(r) => {
                fails = 0;
                event = Event::None;
                let wait = r.interval.clamp(60, 3600) as u64;
                set(&|s| {
                    s.status = "working".into();
                    s.message = String::new();
                    s.peers = r.peers.len();
                    s.seeders = r.seeders;
                    s.leechers = r.leechers;
                    s.next_announce = now_unix() + wait;
                });
                if !r.peers.is_empty() {
                    let _ = tx.send(Ev::Peers { addrs: r.peers }).await;
                }
                wait
            }
            Err(e) => {
                fails += 1;
                let wait = (30u64 << fails.min(6)).min(1800);
                let msg = e.to_string();
                set(&|s| {
                    s.status = "error".into();
                    s.message = msg.clone();
                    s.next_announce = now_unix() + wait;
                });
                wait
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(wait)) => {}
            _ = completed.notified() => event = Event::Completed,
            _ = reannounce.notified() => {}
        }
    }
}
