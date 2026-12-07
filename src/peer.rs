//! Peer wire protocol (BEP 3, 6, 10) and the per-connection task.
use crate::disk::Storage;
use crate::metainfo::Info;
use crate::mse::{self, Conn, Rc4};
use crate::ratelimit::RateLimiter;
use crate::torrent::Ev;
use crate::util::{Bitfield, Id20};
use anyhow::{anyhow, bail, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Notify};
use tokio::time::timeout;

pub const PROTO: &[u8; 19] = b"BitTorrent protocol";
const MAX_MSG: usize = 8 << 20;
const MAX_REQ_LEN: u32 = 128 * 1024;
const MAX_QUEUED_REQS: usize = 1024;

#[derive(Debug, Clone)]
pub enum Msg {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Bytes),
    Request { index: u32, begin: u32, length: u32 },
    Piece { index: u32, begin: u32, data: Bytes },
    Cancel { index: u32, begin: u32, length: u32 },
    Port(u16),
    Suggest(u32),
    HaveAll,
    HaveNone,
    Reject { index: u32, begin: u32, length: u32 },
    AllowedFast(u32),
    Extended { id: u8, payload: Bytes },
}

impl Msg {
    pub fn encode(&self, o: &mut BytesMut) {
        let simple = |o: &mut BytesMut, id: u8| {
            o.put_u32(1);
            o.put_u8(id);
        };
        let triple = |o: &mut BytesMut, id: u8, a: u32, b: u32, c: u32| {
            o.put_u32(13);
            o.put_u8(id);
            o.put_u32(a);
            o.put_u32(b);
            o.put_u32(c);
        };
        match self {
            Msg::KeepAlive => o.put_u32(0),
            Msg::Choke => simple(o, 0),
            Msg::Unchoke => simple(o, 1),
            Msg::Interested => simple(o, 2),
            Msg::NotInterested => simple(o, 3),
            Msg::Have(i) => {
                o.put_u32(5);
                o.put_u8(4);
                o.put_u32(*i);
            }
            Msg::Bitfield(b) => {
                o.put_u32(1 + b.len() as u32);
                o.put_u8(5);
                o.put_slice(b);
            }
            Msg::Request { index, begin, length } => triple(o, 6, *index, *begin, *length),
            Msg::Piece { index, begin, data } => {
                o.put_u32(9 + data.len() as u32);
                o.put_u8(7);
                o.put_u32(*index);
                o.put_u32(*begin);
                o.put_slice(data);
            }
            Msg::Cancel { index, begin, length } => triple(o, 8, *index, *begin, *length),
            Msg::Port(p) => {
                o.put_u32(3);
                o.put_u8(9);
                o.put_u16(*p);
            }
            Msg::Suggest(i) => {
                o.put_u32(5);
                o.put_u8(0x0d);
                o.put_u32(*i);
            }
            Msg::HaveAll => simple(o, 0x0e),
            Msg::HaveNone => simple(o, 0x0f),
            Msg::Reject { index, begin, length } => triple(o, 0x10, *index, *begin, *length),
            Msg::AllowedFast(i) => {
                o.put_u32(5);
                o.put_u8(0x11);
                o.put_u32(*i);
            }
            Msg::Extended { id, payload } => {
                o.put_u32(2 + payload.len() as u32);
                o.put_u8(20);
                o.put_u8(*id);
                o.put_slice(payload);
            }
        }
    }

    pub fn decode(mut p: Bytes) -> Result<Msg> {
        if p.is_empty() {
            return Ok(Msg::KeepAlive);
        }
        let id = p.get_u8();
        let need = |p: &Bytes, n: usize| if p.len() == n { Ok(()) } else { Err(anyhow!("bad message length")) };
        Ok(match id {
            0 => Msg::Choke,
            1 => Msg::Unchoke,
            2 => Msg::Interested,
            3 => Msg::NotInterested,
            4 => {
                need(&p, 4)?;
                Msg::Have(p.get_u32())
            }
            5 => Msg::Bitfield(p),
            6 | 8 | 0x10 => {
                need(&p, 12)?;
                let (index, begin, length) = (p.get_u32(), p.get_u32(), p.get_u32());
                match id {
                    6 => Msg::Request { index, begin, length },
                    8 => Msg::Cancel { index, begin, length },
                    _ => Msg::Reject { index, begin, length },
                }
            }
            7 => {
                if p.len() < 8 {
                    bail!("bad piece message");
                }
                Msg::Piece { index: p.get_u32(), begin: p.get_u32(), data: p }
            }
            9 => {
                need(&p, 2)?;
                Msg::Port(p.get_u16())
            }
            0x0d => {
                need(&p, 4)?;
                Msg::Suggest(p.get_u32())
            }
            0x0e => Msg::HaveAll,
            0x0f => Msg::HaveNone,
            0x11 => {
                need(&p, 4)?;
                Msg::AllowedFast(p.get_u32())
            }
            20 => {
                if p.is_empty() {
                    bail!("bad extended message");
                }
                Msg::Extended { id: p.get_u8(), payload: p }
            }
            _ => Msg::KeepAlive, // unknown message types are ignored
        })
    }
}

pub fn handshake(info_hash: &Id20, peer_id: &Id20) -> [u8; 68] {
    let mut h = [0u8; 68];
    h[0] = 19;
    h[1..20].copy_from_slice(PROTO);
    h[25] = 0x10; // extension protocol
    h[27] = 0x04 | 0x01; // fast extension, DHT
    h[28..48].copy_from_slice(info_hash);
    h[48..68].copy_from_slice(peer_id);
    h
}

/// State shared between a torrent's actor and all of its peer tasks.
pub struct TorrentShared {
    pub have: RwLock<Bitfield>,
    pub storage: RwLock<Option<Arc<Storage>>>,
    pub info: RwLock<Option<Arc<Info>>>,
    pub downloaded: AtomicU64,
    pub uploaded: AtomicU64,
    pub left: AtomicU64,
}

#[derive(Default)]
pub struct PeerCounters {
    pub down: AtomicU64,
    pub up: AtomicU64,
}

pub enum PeerCmd {
    Send(Msg),
    Close,
}

pub struct PeerArgs {
    pub id: u64,
    pub addr: SocketAddr,
    pub info_hash: Id20,
    pub our_id: Id20,
    pub ev: mpsc::Sender<Ev>,
    pub shared: Arc<TorrentShared>,
    pub dl: Arc<RateLimiter>,
    pub ul: Arc<RateLimiter>,
    pub incoming: Option<(Conn, [u8; 8], Id20)>,
    /// 0 = plaintext only, 1 = plaintext with encrypted fallback, 2 = encrypted only
    pub encryption: u8,
}

struct Reqs {
    q: Mutex<VecDeque<(u32, u32, u32)>>,
    notify: Notify,
    choking: AtomicBool,
}

pub async fn run(a: PeerArgs) {
    let (id, ev) = (a.id, a.ev.clone());
    let err = match session(a).await {
        Ok(()) => "closed".to_string(),
        Err(e) => e.to_string(),
    };
    let _ = ev.send(Ev::PeerClosed { id, err }).await;
}

fn parse_handshake(buf: &[u8; 68], info_hash: &Id20) -> Result<([u8; 8], Id20)> {
    if buf[0] != 19 || &buf[1..20] != PROTO {
        bail!("not a BitTorrent peer");
    }
    if buf[28..48] != *info_hash {
        bail!("info-hash mismatch");
    }
    Ok((buf[20..28].try_into().unwrap(), buf[48..68].try_into().unwrap()))
}

async fn connect(addr: SocketAddr) -> Result<TcpStream> {
    Ok(timeout(Duration::from_secs(8), TcpStream::connect(addr)).await.map_err(|_| anyhow!("connect timeout"))??)
}

async fn dial_plain(a: &PeerArgs, hs: &[u8; 68]) -> Result<(Conn, [u8; 8], Id20)> {
    let mut s = connect(a.addr).await?;
    s.write_all(hs).await?;
    let mut buf = [0u8; 68];
    // Errors from here on mean "reachable, but did not speak plaintext BitTorrent".
    let r: Result<()> = async {
        timeout(Duration::from_secs(12), s.read_exact(&mut buf)).await.map_err(|_| anyhow!("handshake timeout"))??;
        Ok(())
    }
    .await;
    r.map_err(|e| anyhow!("handshake: {e}"))?;
    let (reserved, peer_id) = parse_handshake(&buf, &a.info_hash)?;
    Ok((Conn::plain(s), reserved, peer_id))
}

async fn dial_encrypted(a: &PeerArgs, hs: &[u8; 68], provide: u32) -> Result<(Conn, [u8; 8], Id20)> {
    let s = connect(a.addr).await?;
    let mut conn = mse::initiate(s, &a.info_hash, hs, provide).await?;
    let mut buf = [0u8; 68];
    timeout(Duration::from_secs(12), conn.read_exact(&mut buf)).await.map_err(|_| anyhow!("handshake timeout"))??;
    let (reserved, peer_id) = parse_handshake(&buf, &a.info_hash)?;
    Ok((conn, reserved, peer_id))
}

async fn session(mut a: PeerArgs) -> Result<()> {
    let hs = handshake(&a.info_hash, &a.our_id);
    let (conn, reserved, peer_id) = match a.incoming.take() {
        Some((mut c, r, pid)) => {
            c.write_all(&hs).await?;
            (c, r, pid)
        }
        None => match a.encryption {
            2 => dial_encrypted(&a, &hs, mse::CRYPTO_RC4).await?,
            0 => dial_plain(&a, &hs).await?,
            _ => match dial_plain(&a, &hs).await {
                Ok(x) => x,
                // The peer is there but dropped our plaintext handshake: it may require encryption.
                Err(e) if e.to_string().starts_with("handshake:") => dial_encrypted(&a, &hs, mse::CRYPTO_RC4 | mse::CRYPTO_PLAIN).await?,
                Err(e) => return Err(e),
            },
        },
    };
    if peer_id == a.our_id {
        bail!("self");
    }
    let encrypted = conn.encrypted();
    let Conn { stream, enc, dec, pre } = conn;
    let _ = stream.set_nodelay(true);
    let (rd, wr) = stream.into_split();
    let (tx, rx) = mpsc::unbounded_channel();
    let counters = Arc::new(PeerCounters::default());
    let reqs = Arc::new(Reqs { q: Mutex::new(VecDeque::new()), notify: Notify::new(), choking: AtomicBool::new(true) });
    let fast = reserved[7] & 0x04 != 0;
    a.ev
        .send(Ev::PeerConnected { id: a.id, peer_id, reserved, tx, counters: counters.clone(), encrypted })
        .await
        .map_err(|_| anyhow!("torrent stopped"))?;
    tokio::select! {
        r = read_loop(rd, dec, pre, a.id, &a.ev, &a.shared, &a.dl, &counters, &reqs) => r,
        r = write_loop(wr, enc, rx, &a.shared, &a.ul, &counters, &reqs, fast) => r,
    }
}

async fn fill(rd: &mut OwnedReadHalf, buf: &mut BytesMut, dec: &mut Option<Rc4>) -> Result<()> {
    let before = buf.len();
    if timeout(Duration::from_secs(180), rd.read_buf(buf)).await.map_err(|_| anyhow!("idle timeout"))?? == 0 {
        bail!("connection closed by peer");
    }
    if let Some(d) = dec {
        d.apply(&mut buf[before..]);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn read_loop(
    mut rd: OwnedReadHalf,
    mut dec: Option<Rc4>,
    pre: Vec<u8>,
    id: u64,
    ev: &mpsc::Sender<Ev>,
    shared: &TorrentShared,
    dl: &RateLimiter,
    counters: &PeerCounters,
    reqs: &Reqs,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(128 * 1024);
    buf.extend_from_slice(&pre);
    drop(pre);
    loop {
        while buf.len() < 4 {
            if buf.capacity() - buf.len() < 16 * 1024 {
                buf.reserve(128 * 1024);
            }
            fill(&mut rd, &mut buf, &mut dec).await?;
        }
        let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
        if len > MAX_MSG {
            bail!("oversized message");
        }
        if buf.len() < 4 + len {
            buf.reserve((4 + len - buf.len()).max(128 * 1024));
            while buf.len() < 4 + len {
                fill(&mut rd, &mut buf, &mut dec).await?;
            }
        }
        buf.advance(4);
        let msg = Msg::decode(buf.split_to(len).freeze())?;
        match msg {
            Msg::KeepAlive => {}
            Msg::Request { index, begin, length } => {
                if !reqs.choking.load(Ordering::Relaxed) {
                    let mut q = reqs.q.lock();
                    if q.len() < MAX_QUEUED_REQS {
                        q.push_back((index, begin, length));
                        drop(q);
                        reqs.notify.notify_one();
                    }
                }
            }
            Msg::Cancel { index, begin, length } => {
                let mut q = reqs.q.lock();
                if let Some(p) = q.iter().position(|r| *r == (index, begin, length)) {
                    q.remove(p);
                }
            }
            Msg::Piece { ref data, .. } => {
                let n = data.len();
                counters.down.fetch_add(n as u64, Ordering::Relaxed);
                shared.downloaded.fetch_add(n as u64, Ordering::Relaxed);
                ev.send(Ev::PeerMsg { id, msg }).await.map_err(|_| anyhow!("torrent stopped"))?;
                dl.acquire(n).await;
            }
            msg => ev.send(Ev::PeerMsg { id, msg }).await.map_err(|_| anyhow!("torrent stopped"))?,
        }
    }
}

fn valid_request(shared: &TorrentShared, index: u32, begin: u32, length: u32) -> Option<(Arc<Storage>, u64)> {
    let info = shared.info.read().clone()?;
    let i = index as usize;
    if i >= info.num_pieces() || length == 0 || length > MAX_REQ_LEN {
        return None;
    }
    if begin as u64 + length as u64 > info.piece_size(i) as u64 || !shared.have.read().get(i) {
        return None;
    }
    let st = shared.storage.read().clone()?;
    Some((st, i as u64 * info.piece_length + begin as u64))
}

async fn write_loop(
    mut wr: OwnedWriteHalf,
    mut enc: Option<Rc4>,
    mut rx: mpsc::UnboundedReceiver<PeerCmd>,
    shared: &TorrentShared,
    ul: &RateLimiter,
    counters: &PeerCounters,
    reqs: &Reqs,
    fast: bool,
) -> Result<()> {
    let mut out = BytesMut::with_capacity(64 * 1024);
    // Returns true when the connection should be closed.
    let apply = |cmd: PeerCmd, out: &mut BytesMut| -> bool {
        match cmd {
            PeerCmd::Send(m) => {
                match &m {
                    Msg::Choke => {
                        reqs.choking.store(true, Ordering::Relaxed);
                        let dropped: Vec<_> = reqs.q.lock().drain(..).collect();
                        m.encode(out);
                        if fast {
                            for (index, begin, length) in dropped {
                                Msg::Reject { index, begin, length }.encode(out);
                            }
                        }
                        return false;
                    }
                    Msg::Unchoke => reqs.choking.store(false, Ordering::Relaxed),
                    _ => {}
                }
                m.encode(out);
                false
            }
            PeerCmd::Close => true,
        }
    };
    loop {
        let mut close = false;
        while out.len() < 256 * 1024 {
            match rx.try_recv() {
                Ok(c) => {
                    if apply(c, &mut out) {
                        close = true;
                        break;
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(_) => {
                    close = true;
                    break;
                }
            }
        }
        let mut served = false;
        let mut batch: Vec<u8> = Vec::new();
        if !close && !reqs.choking.load(Ordering::Relaxed) {
            // Serve several requests per trip to the blocking pool: the thread hand-off,
            // not the disk, is what bounds upload throughput.
            let max = if ul.limited() { 2 } else { 32 };
            let next: Vec<(u32, u32, u32)> = {
                let mut q = reqs.q.lock();
                let n = q.len().min(max);
                q.drain(..n).collect()
            };
            if !next.is_empty() {
                served = true;
                let mut jobs = Vec::with_capacity(next.len());
                let mut storage = None;
                let mut total = 0usize;
                for (index, begin, length) in next {
                    match valid_request(shared, index, begin, length) {
                        Some((st, offset)) => {
                            storage = Some(st);
                            total += length as usize;
                            jobs.push((index, begin, length, offset));
                        }
                        None if fast => Msg::Reject { index, begin, length }.encode(&mut out),
                        None => {}
                    }
                }
                if let Some(st) = storage {
                    ul.acquire(total).await;
                    batch = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
                        // Build the wire messages in place: header, then the block read straight from disk.
                        let mut v = Vec::with_capacity(total + jobs.len() * 13);
                        for (index, begin, length, offset) in jobs {
                            v.extend_from_slice(&(9 + length).to_be_bytes());
                            v.push(7);
                            v.extend_from_slice(&index.to_be_bytes());
                            v.extend_from_slice(&begin.to_be_bytes());
                            let at = v.len();
                            v.resize(at + length as usize, 0);
                            st.read(offset, &mut v[at..])?;
                        }
                        Ok(v)
                    })
                    .await??;
                    counters.up.fetch_add(total as u64, Ordering::Relaxed);
                    shared.uploaded.fetch_add(total as u64, Ordering::Relaxed);
                }
            }
        }
        if !out.is_empty() {
            if let Some(e) = enc.as_mut() {
                e.apply(&mut out);
            }
            wr.write_all(&out).await?;
            out.clear();
        }
        if !batch.is_empty() {
            if let Some(e) = enc.as_mut() {
                e.apply(&mut batch);
            }
            wr.write_all(&batch).await?;
        }
        if close {
            let _ = wr.shutdown().await;
            return Ok(());
        }
        if served {
            continue;
        }
        tokio::select! {
            c = rx.recv() => match c {
                Some(c) => {
                    if apply(c, &mut out) {
                        if let Some(e) = enc.as_mut() {
                            e.apply(&mut out);
                        }
                        let _ = wr.write_all(&out).await;
                        return Ok(());
                    }
                }
                None => return Ok(()),
            },
            _ = reqs.notify.notified(), if !reqs.choking.load(Ordering::Relaxed) => {}
            _ = tokio::time::sleep(Duration::from_secs(90)) => Msg::KeepAlive.encode(&mut out),
        }
    }
}
