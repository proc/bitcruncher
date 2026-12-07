//! Message Stream Encryption / Protocol Encryption (the de-facto standard obfuscation
//! handshake: Diffie-Hellman key exchange followed by RC4, or plaintext after an
//! encrypted handshake).
use crate::util::{sha1_of, Id20};
use anyhow::{anyhow, bail, Result};
use num_bigint::BigUint;
use rand::{Rng, RngCore};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const P_HEX: &[u8] = b"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
const VC: [u8; 8] = [0; 8];
pub const CRYPTO_PLAIN: u32 = 1;
pub const CRYPTO_RC4: u32 = 2;
const STEP: Duration = Duration::from_secs(10);

pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    pub fn new(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (i, x) in s.iter_mut().enumerate() {
            *x = i as u8;
        }
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut r = Rc4 { s, i: 0, j: 0 };
        // The first kilobyte of keystream is discarded (RC4-drop1024).
        let mut junk = [0u8; 1024];
        r.apply(&mut junk);
        r
    }
    #[inline]
    pub fn apply(&mut self, data: &mut [u8]) {
        let (mut i, mut j) = (self.i, self.j);
        let s = &mut self.s;
        for b in data {
            i = i.wrapping_add(1);
            let si = s[i as usize];
            j = j.wrapping_add(si);
            let sj = s[j as usize];
            s[i as usize] = sj;
            s[j as usize] = si;
            *b ^= s[si.wrapping_add(sj) as usize];
        }
        self.i = i;
        self.j = j;
    }
}

/// A peer connection after the optional encryption handshake.
pub struct Conn {
    pub stream: TcpStream,
    pub enc: Option<Rc4>,
    pub dec: Option<Rc4>,
    /// Already-decrypted bytes that were read past the handshake.
    pub pre: Vec<u8>,
}

impl Conn {
    pub fn plain(stream: TcpStream) -> Conn {
        Conn { stream, enc: None, dec: None, pre: Vec::new() }
    }
    pub fn encrypted(&self) -> bool {
        self.enc.is_some()
    }
    pub async fn read_exact(&mut self, out: &mut [u8]) -> std::io::Result<()> {
        let n = self.pre.len().min(out.len());
        out[..n].copy_from_slice(&self.pre[..n]);
        self.pre.drain(..n);
        if n < out.len() {
            self.stream.read_exact(&mut out[n..]).await?;
            if let Some(d) = self.dec.as_mut() {
                d.apply(&mut out[n..]);
            }
        }
        Ok(())
    }
    pub async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match self.enc.as_mut() {
            Some(e) => {
                let mut v = data.to_vec();
                e.apply(&mut v);
                self.stream.write_all(&v).await
            }
            None => self.stream.write_all(data).await,
        }
    }
}

fn prime() -> BigUint {
    BigUint::parse_bytes(P_HEX, 16).unwrap()
}

fn be96(n: &BigUint) -> [u8; 96] {
    let b = n.to_bytes_be();
    let mut out = [0u8; 96];
    out[96 - b.len()..].copy_from_slice(&b);
    out
}

fn keypair() -> (BigUint, [u8; 96]) {
    let mut x = [0u8; 20];
    rand::thread_rng().fill_bytes(&mut x);
    let x = BigUint::from_bytes_be(&x);
    let y = BigUint::from(2u32).modpow(&x, &prime());
    (x, be96(&y))
}

fn secret(their_pub: &[u8], x: &BigUint) -> Result<[u8; 96]> {
    let y = BigUint::from_bytes_be(their_pub);
    if y <= BigUint::from(1u32) || y >= prime() - 1u32 {
        bail!("bad DH key");
    }
    Ok(be96(&y.modpow(x, &prime())))
}

fn hash(parts: &[&[u8]]) -> Id20 {
    sha1_of(&parts.concat())
}

fn pad() -> Vec<u8> {
    let mut rng = rand::thread_rng();
    let mut p = vec![0u8; rng.gen_range(0..256)];
    rng.fill_bytes(&mut p);
    p
}

struct Reader<'a> {
    s: &'a mut TcpStream,
    buf: Vec<u8>,
}

impl Reader<'_> {
    async fn more(&mut self) -> Result<()> {
        let mut tmp = [0u8; 1024];
        let n = timeout(STEP, self.s.read(&mut tmp)).await.map_err(|_| anyhow!("encryption handshake timeout"))??;
        if n == 0 {
            bail!("closed during encryption handshake");
        }
        self.buf.extend_from_slice(&tmp[..n]);
        Ok(())
    }
    async fn take(&mut self, n: usize) -> Result<Vec<u8>> {
        while self.buf.len() < n {
            self.more().await?;
        }
        Ok(self.buf.drain(..n).collect())
    }
    /// Consume input up to and including `pat`, which must end within `limit` bytes.
    async fn sync(&mut self, pat: &[u8], limit: usize) -> Result<()> {
        loop {
            if let Some(p) = self.buf.windows(pat.len()).position(|w| w == pat) {
                self.buf.drain(..p + pat.len());
                return Ok(());
            }
            if self.buf.len() >= limit {
                bail!("encryption handshake sync failed");
            }
            self.more().await?;
        }
    }
}

/// Outgoing handshake. `ia` (our BitTorrent handshake) rides along as the initial payload.
pub async fn initiate(mut stream: TcpStream, skey: &Id20, ia: &[u8], provide: u32) -> Result<Conn> {
    let (x, ya) = keypair();
    let mut first = ya.to_vec();
    first.extend_from_slice(&pad());
    stream.write_all(&first).await?;
    let mut r = Reader { s: &mut stream, buf: Vec::new() };
    let yb = r.take(96).await?;
    let s = secret(&yb, &x)?;
    let mut enc = Rc4::new(&hash(&[b"keyA", &s, skey]));
    let mut dec = Rc4::new(&hash(&[b"keyB", &s, skey]));

    let mut msg = hash(&[b"req1", &s]).to_vec();
    let (h2, h3) = (hash(&[b"req2", skey]), hash(&[b"req3", &s]));
    msg.extend((0..20).map(|i| h2[i] ^ h3[i]));
    let mut body = VC.to_vec();
    body.extend_from_slice(&provide.to_be_bytes());
    body.extend_from_slice(&0u16.to_be_bytes()); // PadC
    body.extend_from_slice(&(ia.len() as u16).to_be_bytes());
    body.extend_from_slice(ia);
    enc.apply(&mut body);
    msg.extend_from_slice(&body);
    r.s.write_all(&msg).await?;

    // The peer answers with ENCRYPT(VC, ...) after up to 512 bytes of padding.
    let mut vc = VC;
    dec.apply(&mut vc);
    r.sync(&vc, 512 + 8 + 96).await?;
    let mut head = r.take(6).await?;
    dec.apply(&mut head);
    let select = u32::from_be_bytes(head[..4].try_into().unwrap());
    let pad_len = u16::from_be_bytes([head[4], head[5]]) as usize;
    if pad_len > 512 {
        bail!("bad encryption padding");
    }
    let mut padd = r.take(pad_len).await?;
    dec.apply(&mut padd);
    let mut pre = std::mem::take(&mut r.buf);
    if select == CRYPTO_RC4 && provide & CRYPTO_RC4 != 0 {
        dec.apply(&mut pre);
        Ok(Conn { stream, enc: Some(enc), dec: Some(dec), pre })
    } else if select == CRYPTO_PLAIN && provide & CRYPTO_PLAIN != 0 {
        Ok(Conn { stream, enc: None, dec: None, pre })
    } else {
        bail!("peer selected an unsupported encryption method")
    }
}

/// Incoming handshake. `first` holds the bytes already read from the socket.
/// `find` maps HASH('req2', info_hash) to a known torrent's info-hash.
pub async fn accept(mut stream: TcpStream, first: &[u8], find: impl Fn(&Id20) -> Option<Id20>, allow_plain: bool) -> Result<(Conn, Id20)> {
    let mut r = Reader { s: &mut stream, buf: first.to_vec() };
    let ya = r.take(96).await?;
    let (x, yb) = keypair();
    let s = secret(&ya, &x)?;
    let mut reply = yb.to_vec();
    reply.extend_from_slice(&pad());
    r.s.write_all(&reply).await?;

    r.sync(&hash(&[b"req1", &s]), 512 + 20).await?;
    let obf = r.take(20).await?;
    let h3 = hash(&[b"req3", &s]);
    let want: Id20 = std::array::from_fn(|i| obf[i] ^ h3[i]);
    let skey = find(&want).ok_or_else(|| anyhow!("unknown torrent"))?;
    let mut dec = Rc4::new(&hash(&[b"keyA", &s, &skey]));
    let mut enc = Rc4::new(&hash(&[b"keyB", &s, &skey]));

    let mut head = r.take(14).await?;
    dec.apply(&mut head);
    if head[..8] != VC {
        bail!("bad encryption handshake");
    }
    let provide = u32::from_be_bytes(head[8..12].try_into().unwrap());
    let pad_len = u16::from_be_bytes([head[12], head[13]]) as usize;
    if pad_len > 512 {
        bail!("bad encryption padding");
    }
    let mut rest = r.take(pad_len + 2).await?;
    dec.apply(&mut rest);
    let ia_len = u16::from_be_bytes([rest[pad_len], rest[pad_len + 1]]) as usize;
    let mut ia = r.take(ia_len).await?;
    dec.apply(&mut ia);

    let select = if provide & CRYPTO_RC4 != 0 {
        CRYPTO_RC4
    } else if provide & CRYPTO_PLAIN != 0 && allow_plain {
        CRYPTO_PLAIN
    } else {
        bail!("no common encryption method");
    };
    let mut out = VC.to_vec();
    out.extend_from_slice(&select.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    enc.apply(&mut out);
    r.s.write_all(&out).await?;

    let mut tail = std::mem::take(&mut r.buf);
    let conn = if select == CRYPTO_RC4 {
        dec.apply(&mut tail);
        ia.extend_from_slice(&tail);
        Conn { stream, enc: Some(enc), dec: Some(dec), pre: ia }
    } else {
        ia.extend_from_slice(&tail);
        Conn { stream, enc: None, dec: None, pre: ia }
    };
    Ok((conn, skey))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rc4_roundtrip_and_known_vector() {
        // RFC 6229-style sanity check without the drop: plain RC4("Key") on "Plaintext".
        let mut s = [0u8; 256];
        for (i, x) in s.iter_mut().enumerate() {
            *x = i as u8;
        }
        let key = b"Key";
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut r = Rc4 { s, i: 0, j: 0 };
        let mut data = *b"Plaintext";
        r.apply(&mut data);
        assert_eq!(crate::util::hex(&data), "bbf316e8d940af0ad3");

        let (mut a, mut b) = (Rc4::new(b"k1"), Rc4::new(b"k1"));
        let mut msg = b"hello world".to_vec();
        a.apply(&mut msg);
        b.apply(&mut msg);
        assert_eq!(msg, b"hello world");
    }

    #[test]
    fn dh_agrees() {
        let (xa, ya) = keypair();
        let (xb, yb) = keypair();
        assert_eq!(secret(&yb, &xa).unwrap(), secret(&ya, &xb).unwrap());
    }
}
