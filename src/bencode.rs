//! Zero-copy bencode parser (keeps raw spans so the info-hash can be computed
//! over the exact bytes) and a small owned encoder.
use anyhow::{anyhow, bail, Result};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum Value<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    /// (key, value, raw encoded value)
    Dict(Vec<(&'a [u8], Value<'a>, &'a [u8])>),
}

impl<'a> Value<'a> {
    pub fn get(&self, key: &str) -> Option<&Value<'a>> {
        match self {
            Value::Dict(d) => d.iter().find(|(k, _, _)| *k == key.as_bytes()).map(|(_, v, _)| v),
            _ => None,
        }
    }
    pub fn raw(&self, key: &str) -> Option<&'a [u8]> {
        match self {
            Value::Dict(d) => d.iter().find(|(k, _, _)| *k == key.as_bytes()).map(|(_, _, r)| *r),
            _ => None,
        }
    }
    pub fn int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
    pub fn bytes(&self) -> Option<&'a [u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }
    pub fn str(&self) -> Option<String> {
        self.bytes().map(|b| String::from_utf8_lossy(b).into_owned())
    }
    pub fn list(&self) -> Option<&[Value<'a>]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }
    pub fn get_int(&self, key: &str) -> Option<i64> {
        self.get(key).and_then(|v| v.int())
    }
    pub fn get_bytes(&self, key: &str) -> Option<&'a [u8]> {
        self.get(key).and_then(|v| v.bytes())
    }
    pub fn get_str(&self, key: &str) -> Option<String> {
        self.get(key).and_then(|v| v.str())
    }
}

struct P<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> P<'a> {
    fn value(&mut self, depth: u32) -> Result<Value<'a>> {
        if depth > 48 {
            bail!("bencode nested too deep");
        }
        match self.b.get(self.i).copied() {
            Some(b'i') => {
                self.i += 1;
                let end = self.find(b'e')?;
                let s = std::str::from_utf8(&self.b[self.i..end])?;
                let n: i64 = s.parse().map_err(|_| anyhow!("bad bencode int"))?;
                self.i = end + 1;
                Ok(Value::Int(n))
            }
            Some(b'l') => {
                self.i += 1;
                let mut v = Vec::new();
                while self.peek()? != b'e' {
                    v.push(self.value(depth + 1)?);
                }
                self.i += 1;
                Ok(Value::List(v))
            }
            Some(b'd') => {
                self.i += 1;
                let mut v = Vec::new();
                while self.peek()? != b'e' {
                    let k = self.bstr()?;
                    let start = self.i;
                    let val = self.value(depth + 1)?;
                    v.push((k, val, &self.b[start..self.i]));
                }
                self.i += 1;
                Ok(Value::Dict(v))
            }
            Some(b'0'..=b'9') => Ok(Value::Bytes(self.bstr()?)),
            _ => bail!("bad bencode at offset {}", self.i),
        }
    }
    fn peek(&self) -> Result<u8> {
        self.b.get(self.i).copied().ok_or_else(|| anyhow!("truncated bencode"))
    }
    fn find(&self, c: u8) -> Result<usize> {
        self.b[self.i..]
            .iter()
            .take(24)
            .position(|&x| x == c)
            .map(|p| p + self.i)
            .ok_or_else(|| anyhow!("truncated bencode"))
    }
    fn bstr(&mut self) -> Result<&'a [u8]> {
        let colon = self.find(b':')?;
        let n: usize = std::str::from_utf8(&self.b[self.i..colon])?
            .parse()
            .map_err(|_| anyhow!("bad bencode string length"))?;
        let start = colon + 1;
        let end = start.checked_add(n).filter(|&e| e <= self.b.len()).ok_or_else(|| anyhow!("truncated bencode string"))?;
        self.i = end;
        Ok(&self.b[start..end])
    }
}

/// Parse one value from the start of `buf`; returns the value and bytes consumed.
pub fn parse_prefix(buf: &[u8]) -> Result<(Value<'_>, usize)> {
    let mut p = P { b: buf, i: 0 };
    let v = p.value(0)?;
    Ok((v, p.i))
}

pub fn parse(buf: &[u8]) -> Result<Value<'_>> {
    Ok(parse_prefix(buf)?.0)
}

#[derive(Debug, Clone)]
pub enum BVal {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<BVal>),
    Dict(BTreeMap<Vec<u8>, BVal>),
    /// Pre-encoded bencode spliced in verbatim.
    Raw(Vec<u8>),
}

impl BVal {
    pub fn s(s: &str) -> BVal {
        BVal::Bytes(s.as_bytes().to_vec())
    }
    pub fn b(b: &[u8]) -> BVal {
        BVal::Bytes(b.to_vec())
    }
    pub fn dict<const N: usize>(items: [(&str, BVal); N]) -> BVal {
        BVal::Dict(items.into_iter().map(|(k, v)| (k.as_bytes().to_vec(), v)).collect())
    }
    pub fn insert(&mut self, k: &str, v: BVal) {
        if let BVal::Dict(d) = self {
            d.insert(k.as_bytes().to_vec(), v);
        }
    }
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            BVal::Int(i) => {
                out.push(b'i');
                out.extend_from_slice(i.to_string().as_bytes());
                out.push(b'e');
            }
            BVal::Bytes(b) => {
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(b);
            }
            BVal::List(l) => {
                out.push(b'l');
                for v in l {
                    v.encode(out);
                }
                out.push(b'e');
            }
            BVal::Dict(d) => {
                out.push(b'd');
                for (k, v) in d {
                    out.extend_from_slice(k.len().to_string().as_bytes());
                    out.push(b':');
                    out.extend_from_slice(k);
                    v.encode(out);
                }
                out.push(b'e');
            }
            BVal::Raw(r) => out.extend_from_slice(r),
        }
    }
    pub fn to_vec(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.encode(&mut v);
        v
    }
}
