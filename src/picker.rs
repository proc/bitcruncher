//! Piece picker: rarest-first (sampled), sequential mode, priorities, endgame.
use crate::metainfo::Info;
use crate::util::Bitfield;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use std::collections::{HashMap, VecDeque};

pub const BLOCK: u32 = 16384;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PState {
    Missing,
    Partial,
    Verifying,
    Have,
}

struct Partial {
    buf: Vec<u8>,
    /// 0 = missing, 1 = requested, 2 = received
    state: Vec<u8>,
    reqs: Vec<u8>,
    received: u32,
    unrequested: u32,
    contributors: Vec<u64>,
}

pub enum BlockResult {
    Invalid,
    Duplicate,
    Accepted { dup: bool },
    Complete { buf: Vec<u8>, dup: bool },
}

pub struct Picker {
    n: usize,
    piece_length: u64,
    total: u64,
    avail: Vec<u16>,
    prio: Vec<u8>,
    state: Vec<PState>,
    cand: Vec<u32>,
    pos: Vec<u32>,
    partials: HashMap<u32, Partial>,
    verifying: HashMap<u32, Vec<u64>>,
    pub sequential: bool,
    cursor: usize,
    remaining: usize,
    high: usize,
    left_bytes: u64,
    wanted_bytes: u64,
    rng: SmallRng,
}

const NOPOS: u32 = u32::MAX;

impl Picker {
    pub fn new(info: &Info, have: &Bitfield, prio: Vec<u8>) -> Self {
        let n = info.num_pieces();
        let mut p = Picker {
            n,
            piece_length: info.piece_length,
            total: info.total_length,
            avail: vec![0; n],
            prio: vec![1; n],
            state: (0..n).map(|i| if have.get(i) { PState::Have } else { PState::Missing }).collect(),
            cand: Vec::new(),
            pos: vec![NOPOS; n],
            partials: HashMap::new(),
            verifying: HashMap::new(),
            sequential: false,
            cursor: 0,
            remaining: 0,
            high: 0,
            left_bytes: 0,
            wanted_bytes: 0,
            rng: SmallRng::from_entropy(),
        };
        p.set_priorities(prio);
        p
    }

    pub fn piece_size(&self, i: usize) -> u32 {
        (self.total - i as u64 * self.piece_length).min(self.piece_length) as u32
    }
    fn nblocks(&self, i: usize) -> usize {
        self.piece_size(i).div_ceil(BLOCK) as usize
    }
    pub fn block_range(&self, piece: u32, block: u32) -> (u32, u32) {
        let begin = block * BLOCK;
        (begin, (self.piece_size(piece as usize) - begin).min(BLOCK))
    }

    /// Per-piece priorities: 0 skip, 1 normal, 2 high.
    pub fn set_priorities(&mut self, prio: Vec<u8>) {
        debug_assert_eq!(prio.len(), self.n);
        self.prio = prio;
        self.cand.clear();
        self.pos.iter_mut().for_each(|p| *p = NOPOS);
        self.remaining = 0;
        self.high = 0;
        self.left_bytes = 0;
        self.wanted_bytes = 0;
        for i in 0..self.n {
            if self.prio[i] == 0 {
                continue;
            }
            let sz = self.piece_size(i) as u64;
            self.wanted_bytes += sz;
            if self.state[i] != PState::Have {
                self.remaining += 1;
                self.left_bytes += sz;
            }
            if self.state[i] == PState::Missing {
                self.add_cand(i);
            }
        }
    }

    fn add_cand(&mut self, i: usize) {
        if self.pos[i] == NOPOS {
            self.pos[i] = self.cand.len() as u32;
            self.cand.push(i as u32);
            if self.prio[i] >= 2 {
                self.high += 1;
            }
        }
    }
    fn remove_cand(&mut self, i: usize) {
        let p = self.pos[i];
        if p == NOPOS {
            return;
        }
        let last = *self.cand.last().unwrap();
        self.cand.swap_remove(p as usize);
        if last as usize != i {
            self.pos[last as usize] = p;
        }
        self.pos[i] = NOPOS;
        if self.prio[i] >= 2 {
            self.high -= 1;
        }
    }

    pub fn remaining(&self) -> usize {
        self.remaining
    }
    pub fn left_bytes(&self) -> u64 {
        self.left_bytes
    }
    pub fn wanted_bytes(&self) -> u64 {
        self.wanted_bytes
    }
    pub fn state(&self, i: usize) -> PState {
        self.state[i]
    }
    #[allow(dead_code)]
    pub fn avail(&self) -> &[u16] {
        &self.avail
    }

    pub fn inc(&mut self, i: usize) {
        self.avail[i] = self.avail[i].saturating_add(1);
    }
    pub fn add_peer(&mut self, bf: &Bitfield) {
        for i in 0..self.n {
            if bf.get(i) {
                self.avail[i] = self.avail[i].saturating_add(1);
            }
        }
    }
    pub fn remove_peer(&mut self, bf: &Bitfield) {
        for i in 0..self.n {
            if bf.get(i) {
                self.avail[i] = self.avail[i].saturating_sub(1);
            }
        }
    }

    pub fn wants(&self, i: usize) -> bool {
        self.prio[i] > 0 && matches!(self.state[i], PState::Missing | PState::Partial)
    }
    pub fn wants_from(&self, bf: &Bitfield) -> bool {
        self.remaining > 0 && (0..self.n).any(|i| bf.get(i) && self.wants(i))
    }

    fn pick_new(&mut self, bf: &Bitfield) -> Option<usize> {
        let len = self.cand.len();
        if len == 0 {
            return None;
        }
        if self.high > 0 {
            let best = self.cand.iter().map(|&c| c as usize).filter(|&c| self.prio[c] >= 2 && bf.get(c)).min_by_key(|&c| {
                if self.sequential { c } else { self.avail[c] as usize }
            });
            if best.is_some() {
                return best;
            }
        }
        if self.sequential {
            while self.cursor < self.n && self.state[self.cursor] == PState::Have {
                self.cursor += 1;
            }
            return (self.cursor..self.n).find(|&i| self.pos[i] != NOPOS && bf.get(i));
        }
        let mut best: Option<usize> = None;
        for _ in 0..len.min(24) {
            let c = self.cand[self.rng.gen_range(0..len)] as usize;
            if bf.get(c) && best.is_none_or(|b| self.avail[c] < self.avail[b]) {
                best = Some(c);
            }
        }
        if best.is_none() {
            let start = self.rng.gen_range(0..len);
            let mut found = 0;
            for k in 0..len {
                let c = self.cand[(start + k) % len] as usize;
                if bf.get(c) {
                    if best.is_none_or(|b| self.avail[c] < self.avail[b]) {
                        best = Some(c);
                    }
                    found += 1;
                    if found >= 16 {
                        break;
                    }
                }
            }
        }
        best
    }

    /// Choose up to `n` blocks to request from a peer with bitfield `bf`.
    pub fn pick(&mut self, bf: &Bitfield, inflight: &VecDeque<(u32, u32)>, n: usize, out: &mut Vec<(u32, u32)>) {
        let mut need = n;
        // 1. Finish pieces that are already in progress (lowest index first when sequential).
        if self.sequential {
            let mut order: Vec<u32> = self.partials.iter().filter(|(_, p)| p.unrequested > 0).map(|(k, _)| *k).collect();
            order.sort_unstable();
            for pi in &order {
                if need == 0 {
                    break;
                }
                if !bf.get(*pi as usize) {
                    continue;
                }
                let part = self.partials.get_mut(pi).unwrap();
                for b in 0..part.state.len() {
                    if part.state[b] == 0 {
                        part.state[b] = 1;
                        part.reqs[b] = 1;
                        part.unrequested -= 1;
                        out.push((*pi, b as u32));
                        need -= 1;
                        if need == 0 {
                            break;
                        }
                    }
                }
            }
        }
        for (&pi, part) in self.partials.iter_mut() {
            if need == 0 || self.sequential {
                break;
            }
            if part.unrequested == 0 || !bf.get(pi as usize) {
                continue;
            }
            for b in 0..part.state.len() {
                if part.state[b] == 0 {
                    part.state[b] = 1;
                    part.reqs[b] = 1;
                    part.unrequested -= 1;
                    out.push((pi, b as u32));
                    need -= 1;
                    if need == 0 {
                        break;
                    }
                }
            }
        }
        // 2. Start new pieces.
        while need > 0 {
            let Some(pi) = self.pick_new(bf) else { break };
            self.remove_cand(pi);
            self.state[pi] = PState::Partial;
            let nb = self.nblocks(pi);
            let mut part = self.new_partial(pi);
            let take = nb.min(need);
            for b in 0..take {
                part.state[b] = 1;
                part.reqs[b] = 1;
                out.push((pi as u32, b as u32));
            }
            part.unrequested -= take as u32;
            need -= take;
            self.partials.insert(pi as u32, part);
        }
        // 3. Endgame: every remaining block is already requested somewhere; double up.
        // Keep it to a couple of blocks per peer so little is wasted.
        if need > 0 && self.cand.is_empty() && inflight.len() + (n - need) < 2 {
            need = 2 - (inflight.len() + (n - need));
            for (&pi, part) in self.partials.iter_mut() {
                if !bf.get(pi as usize) {
                    continue;
                }
                for b in 0..part.state.len() {
                    let key = (pi, b as u32);
                    if part.state[b] == 1 && part.reqs[b] < 2 && !inflight.contains(&key) && !out.contains(&key) {
                        part.reqs[b] += 1;
                        out.push((pi, b as u32));
                        need -= 1;
                        if need == 0 {
                            return;
                        }
                    }
                }
            }
        }
    }

    fn new_partial(&self, pi: usize) -> Partial {
        let nb = self.nblocks(pi);
        Partial {
            buf: vec![0u8; self.piece_size(pi) as usize],
            state: vec![0; nb],
            reqs: vec![0; nb],
            received: 0,
            unrequested: nb as u32,
            contributors: Vec::new(),
        }
    }

    pub fn on_block(&mut self, piece: u32, begin: u32, data: &[u8], from: u64) -> BlockResult {
        let pi = piece as usize;
        if pi >= self.n || begin % BLOCK != 0 {
            return BlockResult::Invalid;
        }
        let b = (begin / BLOCK) as usize;
        if b >= self.nblocks(pi) || self.block_range(piece, b as u32).1 as usize != data.len() {
            return BlockResult::Invalid;
        }
        match self.state[pi] {
            PState::Have | PState::Verifying => return BlockResult::Duplicate,
            PState::Missing => {
                self.remove_cand(pi);
                self.state[pi] = PState::Partial;
                let part = self.new_partial(pi);
                self.partials.insert(piece, part);
            }
            PState::Partial => {}
        }
        let part = self.partials.get_mut(&piece).unwrap();
        if part.state[b] == 2 {
            return BlockResult::Duplicate;
        }
        let dup = part.reqs[b] > 1;
        if part.state[b] == 0 {
            part.unrequested -= 1;
        }
        part.state[b] = 2;
        part.reqs[b] = 0;
        part.buf[begin as usize..begin as usize + data.len()].copy_from_slice(data);
        part.received += 1;
        if !part.contributors.contains(&from) {
            part.contributors.push(from);
        }
        if part.received as usize == part.state.len() {
            let part = self.partials.remove(&piece).unwrap();
            self.state[pi] = PState::Verifying;
            self.verifying.insert(piece, part.contributors);
            BlockResult::Complete { buf: part.buf, dup }
        } else {
            BlockResult::Accepted { dup }
        }
    }

    /// A request for this block was dropped (choke, disconnect, reject, timeout).
    pub fn release(&mut self, piece: u32, block: u32) {
        let Some(part) = self.partials.get_mut(&piece) else { return };
        let b = block as usize;
        if b < part.state.len() && part.state[b] == 1 {
            part.reqs[b] = part.reqs[b].saturating_sub(1);
            if part.reqs[b] == 0 {
                part.state[b] = 0;
                part.unrequested += 1;
            }
        }
        if part.received == 0 && part.unrequested as usize == part.state.len() {
            self.partials.remove(&piece);
            self.state[piece as usize] = PState::Missing;
            if self.prio[piece as usize] > 0 {
                self.add_cand(piece as usize);
            }
        }
    }

    pub fn mark_have(&mut self, piece: u32) {
        let pi = piece as usize;
        self.verifying.remove(&piece);
        if self.state[pi] != PState::Have {
            self.state[pi] = PState::Have;
            if self.prio[pi] > 0 {
                self.remaining -= 1;
                self.left_bytes -= self.piece_size(pi) as u64;
            }
        }
    }

    /// Hash check failed: make the piece downloadable again; returns who sent data for it.
    pub fn mark_failed(&mut self, piece: u32) -> Vec<u64> {
        let pi = piece as usize;
        self.state[pi] = PState::Missing;
        if self.prio[pi] > 0 {
            self.add_cand(pi);
        }
        self.verifying.remove(&piece).unwrap_or_default()
    }

    #[allow(dead_code)]
    pub fn partial_count(&self) -> usize {
        self.partials.len()
    }
}
