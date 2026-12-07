use sha1::{Digest, Sha1};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Id20 = [u8; 20];

pub fn sha1_of(data: &[u8]) -> Id20 {
    let mut h = Sha1::new();
    h.update(data);
    h.finalize().into()
}

pub fn hex(b: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.as_bytes();
    if s.len() % 2 != 0 {
        return None;
    }
    let v = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    s.chunks(2).map(|p| Some(v(p[0])? << 4 | v(p[1])?)).collect()
}

pub fn unbase32(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 5 / 8);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a',
            b'2'..=b'7' => c - b'2' + 26,
            _ => return None,
        };
        acc = (acc << 5) | v as u32;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

pub fn now_unix() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

#[macro_export]
macro_rules! log {
    ($($a:tt)*) => {
        eprintln!("[{}] {}", $crate::util::now_unix() % 100000, format!($($a)*))
    };
}

#[derive(Clone, Debug, Default)]
pub struct Bitfield {
    bytes: Vec<u8>,
    len: usize,
}

impl Bitfield {
    pub fn new(len: usize) -> Self {
        Self { bytes: vec![0; len.div_ceil(8)], len }
    }
    pub fn full(len: usize) -> Self {
        let mut b = Self { bytes: vec![0xff; len.div_ceil(8)], len };
        b.mask();
        b
    }
    fn mask(&mut self) {
        let spare = self.bytes.len() * 8 - self.len;
        if spare > 0 {
            if let Some(l) = self.bytes.last_mut() {
                *l &= 0xffu8 << spare;
            }
        }
    }
    /// Lenient about spare bits (some clients set them); strict about byte length.
    pub fn from_bytes(bytes: &[u8], len: usize) -> Option<Self> {
        if bytes.len() != len.div_ceil(8) {
            return None;
        }
        let mut b = Self { bytes: bytes.to_vec(), len };
        b.mask();
        Some(b)
    }
    pub fn len(&self) -> usize {
        self.len
    }
    #[inline]
    pub fn get(&self, i: usize) -> bool {
        i < self.len && self.bytes[i >> 3] & (0x80 >> (i & 7)) != 0
    }
    #[inline]
    pub fn set(&mut self, i: usize) {
        if i < self.len {
            self.bytes[i >> 3] |= 0x80 >> (i & 7);
        }
    }
    pub fn count(&self) -> usize {
        self.bytes.iter().map(|b| b.count_ones() as usize).sum()
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Compact peer encodings (BEP 23 / BEP 7).
pub fn parse_compact4(b: &[u8]) -> Vec<std::net::SocketAddr> {
    b.chunks_exact(6)
        .map(|c| {
            std::net::SocketAddr::from(([c[0], c[1], c[2], c[3]], u16::from_be_bytes([c[4], c[5]])))
        })
        .filter(|a| a.port() != 0)
        .collect()
}

pub fn parse_compact6(b: &[u8]) -> Vec<std::net::SocketAddr> {
    b.chunks_exact(18)
        .map(|c| {
            let mut ip = [0u8; 16];
            ip.copy_from_slice(&c[..16]);
            std::net::SocketAddr::from((ip, u16::from_be_bytes([c[16], c[17]])))
        })
        .filter(|a| a.port() != 0)
        .collect()
}

pub fn canonical(a: std::net::SocketAddr) -> std::net::SocketAddr {
    std::net::SocketAddr::new(a.ip().to_canonical(), a.port())
}
