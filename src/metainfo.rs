use crate::bencode::{self, BVal, Value};
use crate::util::{sha1_of, unbase32, unhex, Id20};
use anyhow::{anyhow, bail, Result};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct FileEntry {
    /// Path relative to the save directory (includes the torrent name for multi-file torrents).
    pub path: PathBuf,
    pub length: u64,
    pub offset: u64,
}

#[derive(Debug)]
pub struct Info {
    pub name: String,
    pub piece_length: u64,
    pub pieces: Vec<u8>,
    pub files: Vec<FileEntry>,
    pub total_length: u64,
    pub private: bool,
}

fn clean_component(raw: &[u8]) -> String {
    let s = String::from_utf8_lossy(raw);
    let s: String = s
        .chars()
        .map(|c| if c == '/' || c == '\\' || c == '\0' || c == ':' || c.is_control() { '_' } else { c })
        .collect();
    let s = s.trim().to_string();
    #[cfg(windows)]
    let s = windows_safe(s);
    if s.is_empty() || s == "." || s == ".." {
        "_".to_string()
    } else {
        s
    }
}

/// Windows rejects more names than other systems: a handful of extra characters, names that
/// end in a dot or space, and the legacy device names (CON, NUL, COM1, ...) with any extension.
#[cfg(windows)]
fn windows_safe(s: String) -> String {
    let mut s: String = s.chars().map(|c| if matches!(c, '<' | '>' | '"' | '|' | '?' | '*') { '_' } else { c }).collect();
    while s.ends_with('.') || s.ends_with(' ') {
        s.pop();
    }
    let stem = s.split('.').next().unwrap_or("").trim_end().to_ascii_uppercase();
    let reserved = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || (stem.len() == 4 && (stem.starts_with("COM") || stem.starts_with("LPT")) && stem.as_bytes()[3].is_ascii_digit() && stem.as_bytes()[3] != b'0');
    if reserved {
        s.insert(0, '_');
    }
    s
}

impl Info {
    pub fn parse(raw: &[u8]) -> Result<Info> {
        let v = bencode::parse(raw)?;
        let name_raw = v.get_bytes("name.utf-8").or_else(|| v.get_bytes("name")).ok_or_else(|| anyhow!("torrent has no name"))?;
        let name = clean_component(name_raw);
        let piece_length = v.get_int("piece length").ok_or_else(|| anyhow!("missing piece length"))?;
        if piece_length <= 0 || piece_length > 256 << 20 {
            bail!("invalid piece length");
        }
        let piece_length = piece_length as u64;
        let pieces = match v.get_bytes("pieces") {
            Some(p) => p,
            None if v.get("file tree").is_some() => bail!("BitTorrent v2-only torrents are not supported"),
            None => bail!("missing piece hashes"),
        };
        if pieces.len() % 20 != 0 {
            bail!("invalid piece hashes");
        }
        let mut files = Vec::new();
        let mut offset = 0u64;
        if let Some(list) = v.get("files").and_then(|f| f.list()) {
            for f in list {
                let length = f.get_int("length").filter(|l| *l >= 0).ok_or_else(|| anyhow!("bad file length"))? as u64;
                let comps = f.get("path.utf-8").or_else(|| f.get("path")).and_then(|p| p.list()).ok_or_else(|| anyhow!("bad file path"))?;
                if comps.is_empty() {
                    bail!("empty file path");
                }
                let mut path = PathBuf::from(&name);
                for c in comps {
                    path.push(clean_component(c.bytes().ok_or_else(|| anyhow!("bad file path"))?));
                }
                files.push(FileEntry { path, length, offset });
                offset = offset.checked_add(length).ok_or_else(|| anyhow!("size overflow"))?;
            }
        } else {
            let length = v.get_int("length").filter(|l| *l >= 0).ok_or_else(|| anyhow!("missing length"))? as u64;
            files.push(FileEntry { path: PathBuf::from(&name), length, offset: 0 });
            offset = length;
        }
        if offset == 0 {
            bail!("torrent is empty");
        }
        if (pieces.len() / 20) as u64 != offset.div_ceil(piece_length) {
            bail!("piece count does not match total size");
        }
        Ok(Info {
            name,
            piece_length,
            pieces: pieces.to_vec(),
            files,
            total_length: offset,
            private: v.get_int("private") == Some(1),
        })
    }
    pub fn num_pieces(&self) -> usize {
        self.pieces.len() / 20
    }
    pub fn piece_size(&self, i: usize) -> u32 {
        let start = i as u64 * self.piece_length;
        (self.total_length - start).min(self.piece_length) as u32
    }
    pub fn piece_hash(&self, i: usize) -> Id20 {
        self.pieces[i * 20..i * 20 + 20].try_into().unwrap()
    }
}

pub struct Metainfo {
    pub info_hash: Id20,
    pub info: Info,
    pub info_bytes: Vec<u8>,
    pub trackers: Vec<String>,
    pub comment: String,
}

fn valid_tracker(u: &str) -> bool {
    u.starts_with("http://") || u.starts_with("https://") || u.starts_with("udp://")
}

pub fn parse_torrent(buf: &[u8]) -> Result<Metainfo> {
    let v = bencode::parse(buf).map_err(|e| anyhow!("not a valid .torrent file ({e})"))?;
    let raw = v.raw("info").ok_or_else(|| anyhow!("not a valid .torrent file (no info dictionary)"))?;
    let info = Info::parse(raw)?;
    let mut trackers = Vec::new();
    let mut push = |s: String| {
        if valid_tracker(&s) && !trackers.contains(&s) {
            trackers.push(s);
        }
    };
    if let Some(a) = v.get_str("announce") {
        push(a);
    }
    if let Some(tiers) = v.get("announce-list").and_then(|l| l.list()) {
        for tier in tiers {
            for t in tier.list().unwrap_or(&[]) {
                if let Some(s) = t.str() {
                    push(s);
                }
            }
        }
    }
    Ok(Metainfo {
        info_hash: sha1_of(raw),
        info,
        info_bytes: raw.to_vec(),
        trackers,
        comment: v.get_str("comment").unwrap_or_default(),
    })
}

/// Build a .torrent file from raw info bytes (used to persist magnet-fetched metadata).
pub fn build_torrent(info_bytes: &[u8], trackers: &[String]) -> Vec<u8> {
    let mut d = BVal::dict([("info", BVal::Raw(info_bytes.to_vec()))]);
    if let Some(t) = trackers.first() {
        d.insert("announce", BVal::s(t));
        d.insert("announce-list", BVal::List(trackers.iter().map(|t| BVal::List(vec![BVal::s(t)])).collect()));
    }
    d.to_vec()
}

#[derive(Debug, Clone)]
pub struct Magnet {
    pub info_hash: Id20,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<SocketAddr>,
}

pub fn parse_magnet(uri: &str) -> Result<Magnet> {
    let uri = uri.trim();
    // Bare info-hash is accepted as a convenience.
    if uri.len() == 40 && unhex(uri).is_some() {
        return parse_magnet(&format!("magnet:?xt=urn:btih:{uri}"));
    }
    let u = url::Url::parse(uri).map_err(|_| anyhow!("not a valid magnet link"))?;
    if u.scheme() != "magnet" {
        bail!("not a magnet link");
    }
    let (mut ih, mut name, mut trackers, mut peers, mut v2) = (None, None, Vec::new(), Vec::new(), false);
    for (k, v) in u.query_pairs() {
        match &*k {
            "xt" => {
                if let Some(h) = v.strip_prefix("urn:btih:") {
                    let b = if h.len() == 40 { unhex(h) } else if h.len() == 32 { unbase32(h) } else { None };
                    if let Some(b) = b.filter(|b| b.len() == 20) {
                        ih = Some(<Id20>::try_from(&b[..]).unwrap());
                    }
                } else if v.starts_with("urn:btmh:") {
                    v2 = true;
                }
            }
            "dn" => name = Some(v.into_owned()),
            "tr" => {
                let t = v.into_owned();
                if valid_tracker(&t) && !trackers.contains(&t) {
                    trackers.push(t);
                }
            }
            "x.pe" => {
                if let Ok(a) = v.parse() {
                    peers.push(a);
                }
            }
            _ => {}
        }
    }
    let info_hash = ih.ok_or_else(|| {
        if v2 {
            anyhow!("BitTorrent v2-only magnet links are not supported")
        } else {
            anyhow!("magnet link has no valid info-hash")
        }
    })?;
    Ok(Magnet { info_hash, name, trackers, peers })
}

pub fn magnet_uri(ih: &Id20, name: &str, trackers: &[String]) -> String {
    use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
    let mut s = format!("magnet:?xt=urn:btih:{}", crate::util::hex(ih));
    if !name.is_empty() {
        s += &format!("&dn={}", utf8_percent_encode(name, NON_ALPHANUMERIC));
    }
    for t in trackers.iter().take(8) {
        s += &format!("&tr={}", utf8_percent_encode(t, NON_ALPHANUMERIC));
    }
    s
}

#[allow(dead_code)]
fn _assert(_: Value) {}
