//! Mainline DHT (BEP 5): routing table, iterative lookups, announce, and query serving.
use crate::bencode::{self, BVal, Value};
use crate::util::{parse_compact4, sha1_of, Id20};
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

const K: usize = 8;
const ALPHA: usize = 8;
const BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
];

pub type PeerCb = Box<dyn Fn(Vec<SocketAddr>) + Send>;

enum Cmd {
    GetPeers { info_hash: Id20, announce_port: Option<u16>, cb: PeerCb },
    AddNode(SocketAddrV4),
    Bootstrap(Vec<SocketAddrV4>),
    Save,
}

#[derive(Clone)]
pub struct DhtHandle {
    tx: mpsc::UnboundedSender<Cmd>,
    pub nodes: Arc<AtomicUsize>,
}

impl DhtHandle {
    pub fn get_peers(&self, info_hash: Id20, announce_port: Option<u16>, cb: PeerCb) {
        let _ = self.tx.send(Cmd::GetPeers { info_hash, announce_port, cb });
    }
    pub fn add_node(&self, addr: SocketAddr) {
        if let SocketAddr::V4(a) = addr {
            let _ = self.tx.send(Cmd::AddNode(a));
        }
    }
    pub fn save(&self) {
        let _ = self.tx.send(Cmd::Save);
    }
    pub fn node_count(&self) -> usize {
        self.nodes.load(Ordering::Relaxed)
    }
}

struct Node {
    id: Id20,
    addr: SocketAddrV4,
    last_seen: Instant,
    fails: u8,
}

fn xor(a: &Id20, b: &Id20) -> Id20 {
    let mut o = [0u8; 20];
    for i in 0..20 {
        o[i] = a[i] ^ b[i];
    }
    o
}

fn bucket_of(own: &Id20, id: &Id20) -> Option<usize> {
    let d = xor(own, id);
    for (i, b) in d.iter().enumerate() {
        if *b != 0 {
            return Some(i * 8 + b.leading_zeros() as usize);
        }
    }
    None
}

struct Table {
    own: Id20,
    buckets: Vec<Vec<Node>>,
}

impl Table {
    fn seen(&mut self, id: Id20, addr: SocketAddrV4, verified: bool) {
        let Some(b) = bucket_of(&self.own, &id) else { return };
        let bucket = &mut self.buckets[b];
        if let Some(n) = bucket.iter_mut().find(|n| n.id == id) {
            if n.addr == addr && verified {
                n.last_seen = Instant::now();
                n.fails = 0;
            }
            return;
        }
        let node = Node { id, addr, last_seen: Instant::now(), fails: if verified { 0 } else { 1 } };
        if bucket.len() < K {
            bucket.push(node);
        } else if let Some(bad) = bucket.iter_mut().find(|n| n.fails >= 2) {
            *bad = node;
        }
    }
    fn failed(&mut self, id: &Id20) {
        if let Some(b) = bucket_of(&self.own, id) {
            if let Some(i) = self.buckets[b].iter().position(|n| n.id == *id) {
                self.buckets[b][i].fails += 1;
                if self.buckets[b][i].fails >= 4 {
                    self.buckets[b].swap_remove(i);
                }
            }
        }
    }
    fn closest(&self, target: &Id20, n: usize) -> Vec<(Id20, SocketAddrV4)> {
        let mut all: Vec<_> = self.buckets.iter().flatten().filter(|n| n.fails < 3).map(|n| (xor(&n.id, target), n.id, n.addr)).collect();
        all.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        all.into_iter().take(n).map(|(_, id, a)| (id, a)).collect()
    }
    fn count(&self) -> usize {
        self.buckets.iter().map(|b| b.len()).sum()
    }
}

struct LNode {
    dist: Id20,
    id: Id20,
    addr: SocketAddrV4,
    /// 0 new, 1 queried, 2 responded, 3 failed
    state: u8,
    token: Option<Vec<u8>>,
}

struct Lookup {
    target: Id20,
    nodes: Vec<LNode>,
    seen: HashSet<SocketAddrV4>,
    inflight: usize,
    queried: usize,
    cb: Option<PeerCb>,
    found: HashSet<SocketAddr>,
    announce_port: Option<u16>,
    get_peers: bool,
}

impl Lookup {
    fn add(&mut self, id: Id20, addr: SocketAddrV4) {
        if addr.port() == 0 || self.nodes.len() > 600 || !self.seen.insert(addr) {
            return;
        }
        let dist = xor(&id, &self.target);
        let pos = self.nodes.partition_point(|n| n.dist < dist);
        self.nodes.insert(pos, LNode { dist, id, addr, state: 0, token: None });
    }
}

enum TxKind {
    Ping,
    Lookup(u32),
    Ignore,
}

struct Txn {
    addr: SocketAddrV4,
    sent: Instant,
    kind: TxKind,
    node_id: Option<Id20>,
}

struct Dht {
    sock: Arc<UdpSocket>,
    table: Table,
    txns: HashMap<u16, Txn>,
    next_tid: u16,
    lookups: HashMap<u32, Lookup>,
    next_lookup: u32,
    store: HashMap<Id20, Vec<(SocketAddr, Instant)>>,
    secret: [u8; 8],
    path: PathBuf,
    count: Arc<AtomicUsize>,
    tx: mpsc::UnboundedSender<Cmd>,
}

pub async fn start(port: u16, data_dir: PathBuf) -> std::io::Result<DhtHandle> {
    let sock = Arc::new(UdpSocket::bind(("0.0.0.0", port)).await?);
    let (tx, rx) = mpsc::unbounded_channel();
    let count = Arc::new(AtomicUsize::new(0));
    let path = data_dir.join("dht.dat");
    let mut own: Id20 = rand::thread_rng().gen();
    let mut saved = Vec::new();
    if let Ok(d) = std::fs::read(&path) {
        if d.len() >= 20 && (d.len() - 20) % 26 == 0 {
            own.copy_from_slice(&d[..20]);
            for c in d[20..].chunks_exact(26) {
                let id: Id20 = c[..20].try_into().unwrap();
                if let Some(SocketAddr::V4(a)) = parse_compact4(&c[20..]).first() {
                    saved.push((id, *a));
                }
            }
        }
    }
    let mut dht = Dht {
        sock,
        table: Table { own, buckets: (0..160).map(|_| Vec::new()).collect() },
        txns: HashMap::new(),
        next_tid: rand::thread_rng().gen(),
        lookups: HashMap::new(),
        next_lookup: 0,
        store: HashMap::new(),
        secret: rand::thread_rng().gen(),
        path,
        count: count.clone(),
        tx: tx.clone(),
    };
    for (id, a) in saved {
        dht.table.seen(id, a, false);
    }
    tokio::spawn(dht.run(rx));
    Ok(DhtHandle { tx, nodes: count })
}

impl Dht {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Cmd>) {
        let mut buf = vec![0u8; 65536];
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        let mut n: u64 = 0;
        let sock = self.sock.clone();
        self.bootstrap();
        loop {
            tokio::select! {
                r = sock.recv_from(&mut buf) => {
                    if let Ok((len, SocketAddr::V4(from))) = r {
                        self.on_packet(&buf[..len], from);
                    }
                }
                c = rx.recv() => match c {
                    Some(Cmd::GetPeers { info_hash, announce_port, cb }) => {
                        self.start_lookup(info_hash, true, Some(cb), announce_port, Vec::new());
                    }
                    Some(Cmd::AddNode(a)) => self.query(a, None, "ping", BVal::dict([]), TxKind::Ping),
                    Some(Cmd::Bootstrap(addrs)) => {
                        let own = self.table.own;
                        self.start_lookup(own, false, None, None, addrs);
                    }
                    Some(Cmd::Save) => self.save(),
                    None => break,
                },
                _ = tick.tick() => {
                    n += 1;
                    self.expire();
                    let count = self.table.count();
                    self.count.store(count, Ordering::Relaxed);
                    if n % 20 == 0 && count < 16 {
                        self.bootstrap();
                    }
                    if n % 120 == 0 {
                        self.ping_stale();
                    }
                    if n % 600 == 0 {
                        // Keep the table fresh: look up ourselves and a random id.
                        let own = self.table.own;
                        self.start_lookup(own, false, None, None, Vec::new());
                        self.start_lookup(rand::thread_rng().gen(), false, None, None, Vec::new());
                        self.save();
                        let now = Instant::now();
                        self.store.retain(|_, v| {
                            v.retain(|(_, t)| now.duration_since(*t) < Duration::from_secs(1800));
                            !v.is_empty()
                        });
                    }
                }
            }
        }
    }

    fn bootstrap(&self) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let mut addrs = Vec::new();
            for h in BOOTSTRAP {
                if let Ok(Ok(it)) = tokio::time::timeout(Duration::from_secs(5), tokio::net::lookup_host(*h)).await {
                    addrs.extend(it.filter_map(|a| if let SocketAddr::V4(a) = a { Some(a) } else { None }));
                }
            }
            let _ = tx.send(Cmd::Bootstrap(addrs));
        });
    }

    fn save(&self) {
        let mut out = self.table.own.to_vec();
        for n in self.table.buckets.iter().flatten().filter(|n| n.fails == 0) {
            out.extend_from_slice(&n.id);
            out.extend_from_slice(&n.addr.ip().octets());
            out.extend_from_slice(&n.addr.port().to_be_bytes());
        }
        let _ = std::fs::write(&self.path, out);
    }

    fn send(&self, addr: SocketAddrV4, msg: &BVal) {
        let _ = self.sock.try_send_to(&msg.to_vec(), SocketAddr::V4(addr));
    }

    fn query(&mut self, addr: SocketAddrV4, node_id: Option<Id20>, q: &str, mut args: BVal, kind: TxKind) {
        let mut tid = self.next_tid;
        while self.txns.contains_key(&tid) {
            tid = tid.wrapping_add(1);
        }
        self.next_tid = tid.wrapping_add(1);
        args.insert("id", BVal::b(&self.table.own));
        let msg = BVal::dict([("t", BVal::b(&tid.to_be_bytes())), ("y", BVal::s("q")), ("q", BVal::s(q)), ("a", args)]);
        self.send(addr, &msg);
        self.txns.insert(tid, Txn { addr, sent: Instant::now(), kind, node_id });
    }

    fn start_lookup(&mut self, target: Id20, get_peers: bool, cb: Option<PeerCb>, announce_port: Option<u16>, extra: Vec<SocketAddrV4>) {
        if self.lookups.len() > 64 {
            return;
        }
        let mut l = Lookup {
            target,
            nodes: Vec::new(),
            seen: HashSet::new(),
            inflight: 0,
            queried: 0,
            cb,
            found: HashSet::new(),
            announce_port,
            get_peers,
        };
        for (id, a) in self.table.closest(&target, 24) {
            l.add(id, a);
        }
        // Bootstrap routers have unknown ids; treat them as maximally distant.
        let far: Id20 = std::array::from_fn(|i| !target[i]);
        for a in extra {
            l.add(far, a);
        }
        if l.nodes.is_empty() {
            return;
        }
        let id = self.next_lookup;
        self.next_lookup += 1;
        self.lookups.insert(id, l);
        self.advance(id);
    }

    fn advance(&mut self, lid: u32) {
        let mut to_query = Vec::new();
        let done;
        {
            let Some(l) = self.lookups.get_mut(&lid) else { return };
            let mut considered = 0;
            for n in l.nodes.iter_mut() {
                if n.state == 3 {
                    continue;
                }
                considered += 1;
                if considered > K * 2 {
                    break;
                }
                if n.state == 0 && l.inflight + to_query.len() < ALPHA && l.queried < 160 {
                    n.state = 1;
                    l.queried += 1;
                    to_query.push((n.id, n.addr));
                }
            }
            l.inflight += to_query.len();
            done = l.inflight == 0;
        }
        let (target, get_peers) = {
            let l = &self.lookups[&lid];
            (l.target, l.get_peers)
        };
        for (id, addr) in to_query {
            if get_peers {
                self.query(addr, Some(id), "get_peers", BVal::dict([("info_hash", BVal::b(&target))]), TxKind::Lookup(lid));
            } else {
                self.query(addr, Some(id), "find_node", BVal::dict([("target", BVal::b(&target))]), TxKind::Lookup(lid));
            }
        }
        if done {
            let l = self.lookups.remove(&lid).unwrap();
            if let Some(port) = l.announce_port {
                for n in l.nodes.iter().filter(|n| n.state == 2 && n.token.is_some()).take(K) {
                    let args = BVal::dict([
                        ("info_hash", BVal::b(&l.target)),
                        ("port", BVal::Int(port as i64)),
                        ("implied_port", BVal::Int(0)),
                        ("token", BVal::Bytes(n.token.clone().unwrap())),
                    ]);
                    self.query(n.addr, Some(n.id), "announce_peer", args, TxKind::Ignore);
                }
            }
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        let dead: Vec<u16> = self.txns.iter().filter(|(_, t)| now.duration_since(t.sent) > Duration::from_millis(2500)).map(|(k, _)| *k).collect();
        let mut touched = Vec::new();
        for tid in dead {
            let t = self.txns.remove(&tid).unwrap();
            if let Some(id) = t.node_id {
                self.table.failed(&id);
            }
            if let TxKind::Lookup(lid) = t.kind {
                if let Some(l) = self.lookups.get_mut(&lid) {
                    l.inflight = l.inflight.saturating_sub(1);
                    if let Some(n) = l.nodes.iter_mut().find(|n| n.addr == t.addr) {
                        n.state = 3;
                    }
                    touched.push(lid);
                }
            }
        }
        touched.dedup();
        for lid in touched {
            self.advance(lid);
        }
    }

    fn ping_stale(&mut self) {
        let now = Instant::now();
        let stale: Vec<_> = self
            .table
            .buckets
            .iter()
            .flatten()
            .filter(|n| now.duration_since(n.last_seen) > Duration::from_secs(600))
            .take(16)
            .map(|n| (n.id, n.addr))
            .collect();
        for (id, addr) in stale {
            self.query(addr, Some(id), "ping", BVal::dict([]), TxKind::Ping);
        }
    }

    fn token(&self, ip: &std::net::Ipv4Addr) -> Vec<u8> {
        let mut d = ip.octets().to_vec();
        d.extend_from_slice(&self.secret);
        sha1_of(&d)[..8].to_vec()
    }

    fn on_packet(&mut self, data: &[u8], from: SocketAddrV4) {
        let Ok(v) = bencode::parse(data) else { return };
        let Some(t) = v.get_bytes("t") else { return };
        match v.get_bytes("y") {
            Some(b"r") => self.on_response(&v, t, from),
            Some(b"q") => self.on_query(&v, t, from),
            Some(b"e") => {
                // Treat an error as a (useless) response so lookups move on.
                if let Ok(tid) = <[u8; 2]>::try_from(t).map(u16::from_be_bytes) {
                    if self.txns.get(&tid).is_some_and(|x| x.addr == from) {
                        let tx = self.txns.remove(&tid).unwrap();
                        if let TxKind::Lookup(lid) = tx.kind {
                            if let Some(l) = self.lookups.get_mut(&lid) {
                                l.inflight = l.inflight.saturating_sub(1);
                                if let Some(n) = l.nodes.iter_mut().find(|n| n.addr == from) {
                                    n.state = 3;
                                }
                            }
                            self.advance(lid);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn on_response(&mut self, v: &Value, t: &[u8], from: SocketAddrV4) {
        let Ok(tid) = <[u8; 2]>::try_from(t).map(u16::from_be_bytes) else { return };
        if !self.txns.get(&tid).is_some_and(|x| x.addr == from) {
            return;
        }
        let tx = self.txns.remove(&tid).unwrap();
        let Some(r) = v.get("r") else { return };
        let Some(id) = r.get_bytes("id").and_then(|b| Id20::try_from(b).ok()) else { return };
        self.table.seen(id, from, true);
        let TxKind::Lookup(lid) = tx.kind else { return };
        if let Some(l) = self.lookups.get_mut(&lid) {
            l.inflight = l.inflight.saturating_sub(1);
            if let Some(n) = l.nodes.iter_mut().find(|n| n.addr == from) {
                n.state = 2;
                n.token = r.get_bytes("token").map(|b| b.to_vec());
                if n.id != id {
                    // Bootstrap placeholder: fix up id; ordering only matters for announce.
                    n.id = id;
                }
            }
            if let Some(nodes) = r.get_bytes("nodes") {
                for c in nodes.chunks_exact(26) {
                    let nid: Id20 = c[..20].try_into().unwrap();
                    if let Some(SocketAddr::V4(a)) = parse_compact4(&c[20..]).first() {
                        if !a.ip().is_private() && !a.ip().is_loopback() && !a.ip().is_unspecified() {
                            l.add(nid, *a);
                        }
                    }
                }
            }
            if let Some(values) = r.get("values").and_then(|x| x.list()) {
                let mut fresh = Vec::new();
                for val in values {
                    if let Some(b) = val.bytes() {
                        for a in parse_compact4(b) {
                            if l.found.len() < 2000 && l.found.insert(a) {
                                fresh.push(a);
                            }
                        }
                    }
                }
                if !fresh.is_empty() {
                    if let Some(cb) = &l.cb {
                        cb(fresh);
                    }
                }
            }
        }
        self.advance(lid);
    }

    fn on_query(&mut self, v: &Value, t: &[u8], from: SocketAddrV4) {
        let (Some(q), Some(a)) = (v.get_bytes("q"), v.get("a")) else { return };
        let Some(id) = a.get_bytes("id").and_then(|b| Id20::try_from(b).ok()) else { return };
        if v.get_int("ro") != Some(1) {
            self.table.seen(id, from, false);
        }
        let mut r = BVal::dict([("id", BVal::b(&self.table.own))]);
        let nodes_for = |tbl: &Table, target: &Id20| {
            let mut out = Vec::with_capacity(K * 26);
            for (nid, addr) in tbl.closest(target, K) {
                out.extend_from_slice(&nid);
                out.extend_from_slice(&addr.ip().octets());
                out.extend_from_slice(&addr.port().to_be_bytes());
            }
            BVal::Bytes(out)
        };
        match q {
            b"ping" => {}
            b"find_node" => {
                let Some(target) = a.get_bytes("target").and_then(|b| Id20::try_from(b).ok()) else { return };
                r.insert("nodes", nodes_for(&self.table, &target));
            }
            b"get_peers" => {
                let Some(ih) = a.get_bytes("info_hash").and_then(|b| Id20::try_from(b).ok()) else { return };
                r.insert("token", BVal::Bytes(self.token(from.ip())));
                if let Some(peers) = self.store.get(&ih) {
                    let vals = peers
                        .iter()
                        .rev()
                        .take(50)
                        .filter_map(|(p, _)| match p {
                            SocketAddr::V4(p) => {
                                let mut b = p.ip().octets().to_vec();
                                b.extend_from_slice(&p.port().to_be_bytes());
                                Some(BVal::Bytes(b))
                            }
                            _ => None,
                        })
                        .collect();
                    r.insert("values", BVal::List(vals));
                }
                r.insert("nodes", nodes_for(&self.table, &ih));
            }
            b"announce_peer" => {
                let Some(ih) = a.get_bytes("info_hash").and_then(|b| Id20::try_from(b).ok()) else { return };
                if a.get_bytes("token") != Some(&self.token(from.ip())[..]) {
                    let e = BVal::dict([
                        ("t", BVal::b(t)),
                        ("y", BVal::s("e")),
                        ("e", BVal::List(vec![BVal::Int(203), BVal::s("bad token")])),
                    ]);
                    self.send(from, &e);
                    return;
                }
                let port = if a.get_int("implied_port").unwrap_or(0) != 0 {
                    from.port()
                } else {
                    a.get_int("port").unwrap_or(0) as u16
                };
                if port != 0 && self.store.len() < 5000 {
                    let list = self.store.entry(ih).or_default();
                    let addr = SocketAddr::new(IpAddr::V4(*from.ip()), port);
                    list.retain(|(p, _)| *p != addr);
                    if list.len() < 200 {
                        list.push((addr, Instant::now()));
                    }
                }
            }
            _ => {
                let e = BVal::dict([
                    ("t", BVal::b(t)),
                    ("y", BVal::s("e")),
                    ("e", BVal::List(vec![BVal::Int(204), BVal::s("method unknown")])),
                ]);
                self.send(from, &e);
                return;
            }
        }
        let msg = BVal::dict([("t", BVal::b(t)), ("y", BVal::s("r")), ("r", r)]);
        self.send(from, &msg);
    }
}
