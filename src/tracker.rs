//! HTTP(S) (BEP 3/23/7) and UDP (BEP 15) tracker announces.
use crate::bencode;
use crate::util::{parse_compact4, parse_compact6, Id20};
use anyhow::{anyhow, bail, Result};
use rand::Rng;
use serde::Serialize;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Event {
    None,
    Completed,
    Started,
    Stopped,
}

pub struct AnnounceReq {
    pub info_hash: Id20,
    pub peer_id: Id20,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: Event,
    pub numwant: u32,
    pub key: u32,
}

#[derive(Debug, Default)]
pub struct AnnounceResp {
    pub interval: u32,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub peers: Vec<SocketAddr>,
}

#[derive(Clone, Serialize, Default)]
pub struct TrackerStatus {
    pub url: String,
    pub status: String,
    pub message: String,
    pub peers: usize,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub next_announce: u64,
}

pub async fn announce(url: &str, req: &AnnounceReq, http: &reqwest::Client) -> Result<AnnounceResp> {
    if url.starts_with("udp://") {
        timeout(Duration::from_secs(40), udp_announce(url, req)).await.map_err(|_| anyhow!("timed out"))?
    } else {
        timeout(Duration::from_secs(30), http_announce(url, req, http)).await.map_err(|_| anyhow!("timed out"))?
    }
}

fn enc(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 3);
    for &c in b {
        if c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'~') {
            s.push(c as char);
        } else {
            s.push_str(&format!("%{c:02X}"));
        }
    }
    s
}

async fn http_announce(url: &str, r: &AnnounceReq, http: &reqwest::Client) -> Result<AnnounceResp> {
    let mut u = format!(
        "{}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}&key={:08X}",
        url,
        if url.contains('?') { '&' } else { '?' },
        enc(&r.info_hash),
        enc(&r.peer_id),
        r.port,
        r.uploaded,
        r.downloaded,
        r.left,
        r.numwant,
        r.key
    );
    match r.event {
        Event::Started => u += "&event=started",
        Event::Stopped => u += "&event=stopped",
        Event::Completed => u += "&event=completed",
        Event::None => {}
    }
    let resp = http.get(&u).send().await.map_err(|e| anyhow!("{}", root_cause(&e)))?;
    let status = resp.status();
    let body = resp.bytes().await?;
    let v = match bencode::parse(&body) {
        Ok(v) => v,
        Err(_) if !status.is_success() => bail!("HTTP {}", status.as_u16()),
        Err(_) => bail!("invalid tracker response"),
    };
    if let Some(f) = v.get_str("failure reason") {
        bail!("{f}");
    }
    let mut out = AnnounceResp {
        interval: v.get_int("interval").unwrap_or(1800).clamp(0, 86400) as u32,
        seeders: v.get_int("complete").map(|x| x as u32),
        leechers: v.get_int("incomplete").map(|x| x as u32),
        peers: Vec::new(),
    };
    match v.get("peers") {
        Some(bencode::Value::Bytes(b)) => out.peers.extend(parse_compact4(b)),
        Some(bencode::Value::List(l)) => {
            for p in l {
                if let (Some(ip), Some(port)) = (p.get_str("ip"), p.get_int("port")) {
                    if let Ok(ip) = ip.parse::<std::net::IpAddr>() {
                        out.peers.push(SocketAddr::new(ip, port as u16));
                    }
                }
            }
        }
        _ => {}
    }
    if let Some(b) = v.get_bytes("peers6") {
        out.peers.extend(parse_compact6(b));
    }
    Ok(out)
}

fn root_cause(e: &reqwest::Error) -> String {
    let mut src: &dyn std::error::Error = e;
    while let Some(s) = src.source() {
        src = s;
    }
    src.to_string()
}

async fn udp_announce(url: &str, r: &AnnounceReq) -> Result<AnnounceResp> {
    let u = url::Url::parse(url)?;
    let host = u.host_str().ok_or_else(|| anyhow!("bad tracker url"))?;
    let port = u.port().ok_or_else(|| anyhow!("tracker url has no port"))?;
    let addr = tokio::net::lookup_host((host, port)).await.map_err(|_| anyhow!("host not found"))?.next().ok_or_else(|| anyhow!("host not found"))?;
    let sock = UdpSocket::bind(if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
    sock.connect(addr).await?;
    let mut buf = [0u8; 4096];

    for attempt in 0..2u32 {
        let wait = Duration::from_secs(8 * (attempt as u64 + 1));
        // connect
        let tid: u32 = rand::thread_rng().gen();
        let mut c = Vec::with_capacity(16);
        c.extend_from_slice(&0x0417_2710_1980u64.to_be_bytes());
        c.extend_from_slice(&0u32.to_be_bytes());
        c.extend_from_slice(&tid.to_be_bytes());
        sock.send(&c).await?;
        let n = match timeout(wait, sock.recv(&mut buf)).await {
            Ok(n) => n?,
            Err(_) => continue,
        };
        if n < 16 || buf[..4] != 0u32.to_be_bytes() || buf[4..8] != tid.to_be_bytes() {
            continue;
        }
        let conn_id = &buf[8..16].to_vec();
        // announce
        let tid: u32 = rand::thread_rng().gen();
        let mut a = Vec::with_capacity(98);
        a.extend_from_slice(conn_id);
        a.extend_from_slice(&1u32.to_be_bytes());
        a.extend_from_slice(&tid.to_be_bytes());
        a.extend_from_slice(&r.info_hash);
        a.extend_from_slice(&r.peer_id);
        a.extend_from_slice(&r.downloaded.to_be_bytes());
        a.extend_from_slice(&r.left.to_be_bytes());
        a.extend_from_slice(&r.uploaded.to_be_bytes());
        let ev: u32 = match r.event {
            Event::None => 0,
            Event::Completed => 1,
            Event::Started => 2,
            Event::Stopped => 3,
        };
        a.extend_from_slice(&ev.to_be_bytes());
        a.extend_from_slice(&0u32.to_be_bytes()); // ip
        a.extend_from_slice(&r.key.to_be_bytes());
        a.extend_from_slice(&(r.numwant as i32).to_be_bytes());
        a.extend_from_slice(&r.port.to_be_bytes());
        sock.send(&a).await?;
        let n = match timeout(wait, sock.recv(&mut buf)).await {
            Ok(n) => n?,
            Err(_) => continue,
        };
        if n < 8 || buf[4..8] != tid.to_be_bytes() {
            continue;
        }
        let action = u32::from_be_bytes(buf[..4].try_into().unwrap());
        if action == 3 {
            bail!("{}", String::from_utf8_lossy(&buf[8..n]));
        }
        if action != 1 || n < 20 {
            continue;
        }
        let be = |i: usize| u32::from_be_bytes(buf[i..i + 4].try_into().unwrap());
        return Ok(AnnounceResp {
            interval: be(8),
            leechers: Some(be(12)),
            seeders: Some(be(16)),
            peers: if addr.is_ipv4() { parse_compact4(&buf[20..n]) } else { parse_compact6(&buf[20..n]) },
        });
    }
    bail!("no response")
}
