//! Static FM-index over a set of documents, laid out in fixed-size pages.
//!
//! The indexed text is `\0 doc0 \0 doc1 \0 ... docN \0`. Documents never contain
//! `\0`, so "starts with x" is the substring `\0x` and "ends with x" is `x\0`.
//! Nothing here knows about Postgres: pages come from a [`Store`].

use crate::fold::Fold;
use libsais::{SuffixArrayConstruction, bwt::Bwt, typestate::OwnedBuffer};
use std::rc::Rc;

/// Usable bytes per page: 127 cache-line blocks, leaving room for a page header.
pub const PAGE_BYTES: usize = 8128;
const BLOCK: usize = 64;
const BLOCKS_PER_PAGE: u64 = (PAGE_BYTES / BLOCK) as u64;
/// Each block is a running count of ones (u64) followed by this many bits.
const BITS: u64 = 448;
/// One in this many text positions stores its document number.
pub const SAMPLE_RATE: usize = 8;
const MAGIC: u64 = 0x464d_4944_5830_3032;
/// The suffix sorter uses 32-bit positions.
pub const MAX_TEXT: usize = i32::MAX as usize - 2;

pub type Page = [u8; PAGE_BYTES];

/// Random access to the pages of one segment, numbered from 0.
pub trait Store {
    fn page(&mut self, no: u32) -> &Page;
}

impl Store for Vec<Page> {
    fn page(&mut self, no: u32) -> &Page {
        &self[no as usize]
    }
}

fn get_u64(p: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(p[at..at + 8].try_into().unwrap())
}

/// Bit vector under construction, already in on-disk block form.
struct Bits(Vec<[u64; 8]>);

impl Bits {
    fn new(n: usize) -> Self {
        Bits(vec![[0; 8]; n / BITS as usize + 1])
    }
    fn set(&mut self, i: usize) {
        let r = i % BITS as usize;
        self.0[i / BITS as usize][1 + r / 64] |= 1 << (r % 64);
    }
    fn finish(&mut self) {
        let mut ones = 0;
        for b in &mut self.0 {
            b[0] = ones;
            ones += b[1..].iter().map(|w| w.count_ones() as u64).sum::<u64>();
        }
    }
    fn emit(&self, sink: &mut impl FnMut(&Page)) {
        for chunk in self.0.chunks(BLOCKS_PER_PAGE as usize) {
            let mut p = [0u8; PAGE_BYTES];
            for (dst, w) in p.as_chunks_mut::<8>().0.iter_mut().zip(chunk.iter().flatten()) {
                dst.copy_from_slice(&w.to_le_bytes());
            }
            sink(&p);
        }
    }
}

fn bit_pages(n: u64) -> u32 {
    (n / BITS + 1).div_ceil(BLOCKS_PER_PAGE) as u32
}

/// Accumulates documents for one segment.
#[derive(Default)]
pub struct Builder {
    text: Vec<u8>,
    starts: Vec<u32>,
}

impl Builder {
    pub fn text_len(&self) -> usize {
        self.text.len()
    }
    pub fn docs(&self) -> usize {
        self.starts.len()
    }
    /// Documents must not contain NUL; returns false (and adds nothing) if the
    /// segment is full.
    pub fn push(&mut self, doc: &[u8]) -> bool {
        if self.text.len() + doc.len() + 2 > MAX_TEXT {
            return false;
        }
        debug_assert!(!doc.contains(&0));
        self.starts.push(self.text.len() as u32);
        self.text.push(0);
        self.text.extend_from_slice(doc);
        true
    }

    /// Builds the index. Uses about 5 bytes of memory per byte of text.
    pub fn finish(mut self) -> Result<Image, &'static str> {
        self.text.push(0);
        let t = &self.text;
        let len = t.len();
        let n = len + 1; // plus the end-of-text sentinel, symbol 0

        let mut seen = [false; 256];
        t.iter().for_each(|&c| seen[c as usize] = true);
        let mut code = [u16::MAX; 256];
        let mut sigma = 1u16;
        for c in 0..256 {
            if seen[c] {
                code[c] = sigma;
                sigma += 1;
            }
        }
        if sigma > 256 {
            return Err("text uses every possible byte value");
        }
        let levels = (16 - (sigma - 1).leading_zeros()) as usize;

        let sorted = SuffixArrayConstruction::for_text(t).in_owned_buffer32().single_threaded().run();
        let sa = sorted.map_err(|_| "suffix sorting failed")?.into_vec();
        let width = match self.starts.len() {
            0..=0x100 => 1usize,
            0x101..=0x1_0000 => 2,
            0x1_0001..=0x100_0000 => 3,
            _ => 4,
        };
        let mut bwt = vec![0u8; n];
        let mut counts = [0u64; 257];
        let mut mark = Bits::new(n);
        let mut samples: Vec<u8> = Vec::with_capacity((len / SAMPLE_RATE + self.starts.len()) * width);
        for i in 0..n {
            let p = if i == 0 { len } else { sa[i - 1] as usize };
            let c = if p == 0 { 0 } else { code[t[p - 1] as usize] };
            bwt[i] = c as u8;
            counts[c as usize + 1] += 1;
            // Document starts are always sampled, so a walk never leaves its row.
            if p < len && (p % SAMPLE_RATE == 0 || t[p] == 0) {
                mark.set(i);
                let doc = self.starts.partition_point(|&s| s as usize <= p).saturating_sub(1);
                samples.extend_from_slice(&(doc as u32).to_le_bytes()[..width]);
            }
        }
        drop(sa);
        let docs = self.starts.len() as u64;
        drop(self);
        mark.finish();
        for c in 0..256 {
            counts[c + 1] += counts[c];
        }

        // Wavelet matrix, most significant bit first.
        let mut wm = Vec::with_capacity(levels);
        let mut zeros = [0u64; 8];
        let mut next = vec![0u8; n];
        #[allow(clippy::needless_range_loop)] // `l` is the wavelet level
        for l in 0..levels {
            let shift = levels - 1 - l;
            let mut bits = Bits::new(n);
            let z = bwt.iter().filter(|&&c| c >> shift & 1 == 0).count();
            let (mut a, mut b) = (0, z);
            for (i, &c) in bwt.iter().enumerate() {
                let to = if c >> shift & 1 == 1 {
                    bits.set(i);
                    &mut b
                } else {
                    &mut a
                };
                next[*to] = c;
                *to += 1;
            }
            bits.finish();
            wm.push(bits);
            zeros[l] = z as u64;
            std::mem::swap(&mut bwt, &mut next);
        }
        // `bwt` is now grouped by symbol; adj maps a position there to F order.
        let mut adj = [0i64; 256];
        let mut first = [u64::MAX; 256];
        for (i, &c) in bwt.iter().enumerate() {
            if first[c as usize] == u64::MAX {
                first[c as usize] = i as u64;
            }
        }
        for c in 0..sigma as usize {
            // Every symbol occurs: 0 once, the rest because they were seen.
            adj[c] = counts[c] as i64 - first[c] as i64;
        }

        let mut head: Vec<u8> = Vec::with_capacity(PAGE_BYTES);
        for v in [MAGIC, n as u64, docs, sigma as u64, levels as u64, width as u64, (samples.len() / width) as u64] {
            head.extend(v.to_le_bytes());
        }
        zeros.iter().for_each(|v| head.extend(v.to_le_bytes()));
        adj.iter().for_each(|v| head.extend(v.to_le_bytes()));
        counts.iter().for_each(|v| head.extend(v.to_le_bytes()));
        code.iter().for_each(|v| head.extend(v.to_le_bytes()));
        head.resize(PAGE_BYTES, 0);
        wm.push(mark);
        Ok(Image { n: n as u64, head, bits: wm, samples, width })
    }
}

/// A finished segment, ready to be written out.
pub struct Image {
    n: u64,
    head: Vec<u8>,
    bits: Vec<Bits>,
    samples: Vec<u8>,
    width: usize,
}

impl Image {
    pub fn pages(&self) -> u32 {
        let per_page = PAGE_BYTES / self.width * self.width;
        1 + bit_pages(self.n) * self.bits.len() as u32 + self.samples.len().div_ceil(per_page) as u32
    }

    /// Passes every page, in order, to `sink`.
    pub fn emit(&self, mut sink: impl FnMut(&Page)) {
        sink(self.head.as_slice().try_into().unwrap());
        self.bits.iter().for_each(|b| b.emit(&mut sink));
        for chunk in self.samples.chunks(PAGE_BYTES / self.width * self.width) {
            let mut p = [0u8; PAGE_BYTES];
            p[..chunk.len()].copy_from_slice(chunk);
            sink(&p);
        }
    }
}

/// Read side of one segment.
pub struct Segment {
    n: u64,
    docs: u64,
    levels: usize,
    width: usize,
    zeros: [u64; 8],
    adj: [i64; 256],
    /// Occurrences of all smaller symbols.
    counts: [u64; 257],
    code: [u16; 256],
    bit_pages: u32,
    pages: u32,
}

/// Half-open range of suffix ranks whose suffixes start with a pattern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub lo: u64,
    pub hi: u64,
}

/// Rows found by a [`Like`] run.
#[derive(Clone, Copy, Debug)]
pub struct Match {
    pub range: Range,
    /// The rows still have to be checked.
    pub loose: bool,
}

/// Limit on the spellings (`abc`, `Abc`, `aBc`, ...) followed at once.
const MAX_SPELLINGS: usize = 512;

impl Range {
    pub fn count(&self) -> u64 {
        self.hi - self.lo
    }
}

impl Segment {
    pub fn open(store: &mut impl Store) -> Result<Self, &'static str> {
        let p = store.page(0);
        let f = |i: usize| get_u64(p, i * 8);
        if f(0) != MAGIC {
            return Err("bad segment header");
        }
        let (n, levels, width) = (f(1), f(4) as usize, f(5) as usize);
        if levels > 8 || !(1..=4).contains(&width) {
            return Err("bad segment header");
        }
        let bit_pages = bit_pages(n);
        let sample_pages = f(6).div_ceil((PAGE_BYTES / width) as u64) as u32;
        Ok(Segment {
            n,
            docs: f(2),
            levels,
            width,
            zeros: std::array::from_fn(|i| f(7 + i)),
            adj: std::array::from_fn(|i| f(15 + i) as i64),
            counts: std::array::from_fn(|i| f(15 + 256 + i)),
            code: std::array::from_fn(|i| {
                let at = (15 + 256 + 257) * 8 + i * 2;
                u16::from_le_bytes([p[at], p[at + 1]])
            }),
            bit_pages,
            pages: 1 + bit_pages * (levels as u32 + 1) + sample_pages,
        })
    }

    pub fn docs(&self) -> u64 {
        self.docs
    }
    /// Text bytes, including one separator per document.
    pub fn text_len(&self) -> u64 {
        self.n - 1
    }
    #[cfg(test)]
    pub fn levels(&self) -> usize {
        self.levels
    }
    /// Pages written by [`Builder::finish`].
    pub fn pages(&self) -> u32 {
        self.pages
    }

    /// Ones before position `i` of bit vector `vec`, and the bit at `i`.
    #[inline]
    fn rank(&self, store: &mut impl Store, vec: usize, i: u64) -> (u64, bool) {
        let (block, r) = (i / BITS, (i % BITS) as usize);
        let page = store.page(1 + vec as u32 * self.bit_pages + (block / BLOCKS_PER_PAGE) as u32);
        let at = (block % BLOCKS_PER_PAGE) as usize * BLOCK;
        let b: &[u8; BLOCK] = page[at..at + BLOCK].try_into().unwrap();
        let word = |k: usize| u64::from_le_bytes(b[k * 8..k * 8 + 8].try_into().unwrap());
        let k = 1 + r / 64;
        let mut ones = word(0);
        for j in 1..k {
            ones += word(j).count_ones() as u64;
        }
        let w = word(k);
        (ones + (w & ((1 << (r % 64)) - 1)).count_ones() as u64, w >> (r % 64) & 1 == 1)
    }

    #[cfg(test)]
    /// Finds every occurrence of `pattern` (which may contain `\0` row edges).
    pub fn search(&self, store: &mut impl Store, pattern: &[u8]) -> Range {
        self.extend(store, Range { lo: 0, hi: self.n }, pattern)
    }

    /// Finds one run of a pattern.
    pub fn find(&self, store: &mut impl Store, run: &[u8], fold: Option<&Fold>) -> Vec<Match> {
        let Some(fold) = fold else {
            let (mut range, mut rest) = (Range { lo: 0, hi: self.n }, run);
            while !rest.is_empty() && range.count() > 0 {
                // With so few candidates, checking them beats narrowing further.
                if range.count() <= 2 && rest.len() > 32 {
                    return vec![Match { range, loose: true }];
                }
                let (before, last) = rest.split_at(rest.len().saturating_sub(8));
                range = self.extend(store, range, last);
                rest = before;
            }
            return Vec::from_iter((range.count() > 0).then_some(Match { range, loose: false }));
        };
        // Follow all spellings that occur in the text. Most die out quickly.
        let mut found = vec![Match { range: Range { lo: 0, hi: self.n }, loose: false }];
        for c in std::str::from_utf8(run).expect("folded runs are UTF-8").chars().rev() {
            let mut next = Vec::new();
            let mut utf8 = [0; 4];
            for m in &found {
                let mut try_one = |bytes: &[u8], loose| {
                    let range = self.extend(store, m.range, bytes);
                    if range.count() > 0 {
                        next.push(Match { range, loose: m.loose || loose });
                    }
                };
                try_one(c.encode_utf8(&mut utf8).as_bytes(), !c.is_ascii());
                fold.variants(c).iter().for_each(|v| try_one(&v.bytes, v.loose));
            }
            if next.len() > MAX_SPELLINGS {
                // Settle for the part of the run seen so far.
                found.iter_mut().for_each(|m| m.loose = true);
                return found;
            }
            found = next;
        }
        found
    }

    /// Narrows the matches of `x` to those of `pattern` followed by `x`.
    fn extend(&self, store: &mut impl Store, range: Range, pattern: &[u8]) -> Range {
        let Range { mut lo, mut hi } = range;
        for &ch in pattern.iter().rev() {
            let c = self.code[ch as usize];
            if c == u16::MAX || lo >= hi {
                return Range { lo: 0, hi: 0 };
            }
            for l in 0..self.levels {
                let (a, _) = self.rank(store, l, lo);
                let (b, _) = self.rank(store, l, hi);
                if c >> (self.levels - 1 - l) & 1 == 1 {
                    (lo, hi) = (self.zeros[l] + a, self.zeros[l] + b);
                } else {
                    (lo, hi) = (lo - a, hi - b);
                }
            }
            lo = (lo as i64 + self.adj[c as usize]) as u64;
            hi = (hi as i64 + self.adj[c as usize]) as u64;
            if lo >= hi {
                return Range { lo: 0, hi: 0 };
            }
        }
        Range { lo, hi }
    }

    /// Reconstructs the documents, in order, each preceded by `\0`.
    pub fn extract(&self, store: &mut impl Store) -> Result<Vec<u8>, &'static str> {
        const BAD: &str = "segment does not decode";
        let n = self.n as usize;
        // Undo the wavelet matrix from the bottom, where symbols are grouped.
        let mut cur = vec![0u8; n];
        for c in 0..256 {
            let count = (self.counts[c + 1] - self.counts[c]) as usize;
            if count > 0 {
                let first = (self.counts[c] as i64 - self.adj[c]) as usize;
                cur.get_mut(first..first + count).ok_or(BAD)?.fill(c as u8);
            }
        }
        let mut up = vec![0u8; n];
        for l in (0..self.levels).rev() {
            let (mut a, mut b) = (0, self.zeros[l] as usize);
            for (block, out) in up.chunks_mut(BITS as usize).enumerate() {
                let block = block as u64;
                let page = store.page(1 + l as u32 * self.bit_pages + (block / BLOCKS_PER_PAGE) as u32);
                let at = (block % BLOCKS_PER_PAGE) as usize * BLOCK + 8;
                for (k, dst) in out.chunks_mut(64).enumerate() {
                    let mut w = get_u64(page, at + k * 8);
                    for d in dst {
                        let from = if w & 1 == 1 { &mut b } else { &mut a };
                        *d = *cur.get(*from).ok_or(BAD)?;
                        *from += 1;
                        w >>= 1;
                    }
                }
            }
            std::mem::swap(&mut cur, &mut up);
        }
        // Drop the sentinel and invert the plain BWT.
        let mut byte = [0u8; 256];
        (0..256).filter(|&b| self.code[b] < 256).for_each(|b| byte[self.code[b] as usize] = b as u8);
        let primary = cur.iter().position(|&c| c == 0).ok_or(BAD)?;
        cur.remove(primary);
        cur.iter_mut().for_each(|c| *c = byte[*c as usize]);
        drop(up);
        // SAFETY: the pages hold the BWT that `finish` computed.
        let bwt = unsafe { Bwt::<u8, OwnedBuffer>::from_parts(cur, primary) };
        let text = bwt.unbwt().with_owned_temporary_array_buffer32().single_threaded().run();
        let mut text = text.map_err(|_| BAD)?.into_vec();
        if text.pop() != Some(0) || text.iter().filter(|&&c| c == 0).count() as u64 != self.docs {
            return Err(BAD);
        }
        Ok(text)
    }

    /// Document containing the suffix of rank `i`, or `None` if the segment is
    /// corrupt.
    pub fn locate(&self, store: &mut impl Store, mut i: u64) -> Option<u32> {
        for _ in 0..=SAMPLE_RATE {
            let (r, sampled) = self.rank(store, self.levels, i);
            if sampled {
                let per_page = (PAGE_BYTES / self.width) as u64;
                let first = 1 + self.bit_pages * (self.levels as u32 + 1);
                let page = store.page(first + (r / per_page) as u32);
                let at = (r % per_page) as usize * self.width;
                let mut v = [0u8; 4];
                v[..self.width].copy_from_slice(&page[at..at + self.width]);
                return Some(u32::from_le_bytes(v));
            }
            let mut c = 0usize;
            for l in 0..self.levels {
                let (ones, bit) = self.rank(store, l, i);
                c = c << 1 | bit as usize;
                i = if bit { self.zeros[l] + ones } else { i - ones };
            }
            i = (i as i64 + self.adj[c]) as u64;
        }
        None
    }
}

/// A parsed LIKE or ILIKE pattern.
#[derive(Clone, Debug)]
pub struct Like {
    /// Literal runs, with `\0` attached where a run touches a row edge.
    pub runs: Vec<Vec<u8>>,
    /// True if a row matches exactly when it contains the single run.
    pub exact: bool,
    /// Set for ILIKE. The runs are then in lower case.
    pub fold: Option<Rc<Fold>>,
}

impl Like {
    /// Matches one whole value, as `=` does.
    pub fn whole(value: &[u8]) -> Self {
        Like { runs: vec![[&[0], value, &[0]].concat()], exact: true, fold: None }
    }

    /// Whether `text` contains every run. Same meaning as an index lookup.
    pub fn may_match(&self, text: &[u8]) -> bool {
        let folded = self.fold.as_ref().map(|f| f.apply(text));
        let text = folded.as_deref().unwrap_or(text);
        self.runs.iter().all(|run| {
            let (left, r) = match run.strip_prefix(&[0]) {
                Some(r) => (true, r),
                None => (false, &run[..]),
            };
            match (left, r.strip_suffix(&[0])) {
                (true, Some(r)) => text == r,
                (true, None) => text.starts_with(r),
                (false, Some(r)) => text.ends_with(r),
                (false, None) => memchr::memmem::find(text, r).is_some(),
            }
        })
    }
}

/// Splits a LIKE pattern (backslash escapes) into runs that must all occur.
/// `None` if the pattern is malformed (it ends in a lone backslash).
/// For ILIKE, pass the lower case pattern and the folding table.
pub fn parse_like(pattern: &[u8], fold: Option<Rc<Fold>>) -> Option<Like> {
    let mut runs = Vec::new();
    let mut run = vec![0u8]; // the pattern starts at the row's left edge
    let mut gaps = false; // something in the pattern is not covered by the runs
    let mut at = 0;
    while at < pattern.len() {
        match pattern[at] {
            wildcard @ (b'%' | b'_') => {
                runs.push(std::mem::take(&mut run));
                gaps |= wildcard == b'_';
                at += 1;
                continue;
            }
            b'\\' => at += 1,
            _ => {}
        }
        let first = *pattern.get(at)?;
        let Some(fold) = &fold else {
            run.push(first);
            at += 1;
            continue;
        };
        let end = pattern.len().min(at + fold.char_len(first));
        match fold.searchable(&pattern[at..end]) {
            Some(c) => run.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes()),
            None => {
                runs.push(std::mem::take(&mut run));
                gaps = true;
            }
        }
        at = end;
    }
    run.push(0);
    runs.push(run);
    // A bare row edge says nothing: every row has both.
    runs.retain(|r| !r.is_empty() && r != &[0]);
    let exact = runs.len() == 1 && !gaps;
    Some(Like { runs, exact, fold })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    fn like(s: &[u8], p: &[u8]) -> bool {
        match p {
            [] => s.is_empty(),
            [b'%', rest @ ..] => (0..=s.len()).any(|i| like(&s[i..], rest)),
            [b'_', rest @ ..] => !s.is_empty() && like(&s[1..], rest),
            [b'\\', c, rest @ ..] | [c, rest @ ..] => s.first() == Some(c) && like(&s[1..], rest),
        }
    }

    fn build(docs: &[Vec<u8>]) -> Vec<Page> {
        let mut b = Builder::default();
        docs.iter().for_each(|d| assert!(b.push(d)));
        let image = b.finish().unwrap();
        let mut pages = Vec::new();
        image.emit(|p| pages.push(*p));
        assert_eq!(pages.len(), image.pages() as usize);
        pages
    }

    fn joined(docs: &[Vec<u8>]) -> Vec<u8> {
        docs.iter().flat_map(|d| std::iter::once(0).chain(d.iter().copied())).collect()
    }

    fn rows(seg: &Segment, st: &mut Vec<Page>, run: &[u8]) -> Vec<u32> {
        let r = seg.search(st, run);
        let mut v: Vec<u32> = (r.lo..r.hi).map(|i| seg.locate(st, i).unwrap()).collect();
        v.sort();
        v.dedup();
        v
    }

    #[test]
    fn matches_brute_force() {
        let mut rng = Rng(88172645463325252);
        for round in 0..300 {
            // Small alphabets and lengths maximise collisions and edge cases.
            let sigma = [1, 2, 3, 4, 7, 15, 16, 40][round % 8];
            let docs: Vec<Vec<u8>> =
                (0..rng.next(60)).map(|_| (0..rng.next(30)).map(|_| b'0' + rng.next(sigma) as u8).collect()).collect();
            let mut st = build(&docs);
            let seg = Segment::open(&mut st).unwrap();
            assert_eq!((seg.docs() as usize, seg.pages() as usize), (docs.len(), st.len()));
            assert_eq!(seg.extract(&mut st).unwrap(), joined(&docs));
            for _ in 0..60 {
                let mut pat: Vec<u8> = (0..rng.next(6)).map(|_| b'0' + rng.next(sigma + 1) as u8).collect();
                for _ in 0..rng.next(4) {
                    let at = rng.next(pat.len() + 1);
                    pat.insert(at, b"%%_"[rng.next(3)]);
                }
                let want: Vec<u32> = (0..docs.len() as u32).filter(|&i| like(&docs[i as usize], &pat)).collect();
                let q = parse_like(&pat, None).unwrap();
                for (i, d) in docs.iter().enumerate() {
                    let hit = want.contains(&(i as u32));
                    assert!(
                        q.may_match(d) == hit || (!q.exact && !hit),
                        "pending match {:?}",
                        String::from_utf8_lossy(&pat)
                    );
                }
                for run in &q.runs {
                    let got = rows(&seg, &mut st, run);
                    if q.exact {
                        assert_eq!(got, want, "pattern {:?}", String::from_utf8_lossy(&pat));
                    } else {
                        assert!(
                            want.iter().all(|w| got.contains(w)),
                            "missing rows: {:?}",
                            String::from_utf8_lossy(&pat)
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn many_pages_and_wide_alphabet() {
        let mut rng = Rng(42);
        // 70,000 docs forces 3-byte document numbers; 254 symbols forces 8 levels.
        let docs: Vec<Vec<u8>> =
            (0..70_000).map(|_| (0..rng.next(20)).map(|_| 1 + rng.next(254) as u8).collect()).collect();
        let mut st = build(&docs);
        let seg = Segment::open(&mut st).unwrap();
        assert_eq!((seg.pages() as usize, seg.levels()), (st.len(), 8));
        assert!(seg.extract(&mut st).unwrap() == joined(&docs));
        for _ in 0..300 {
            let d = &docs[rng.next(docs.len())];
            if d.len() < 2 {
                continue;
            }
            let at = rng.next(d.len() - 1);
            let x = &d[at..at + 2];
            let want: Vec<u32> =
                (0..docs.len() as u32).filter(|&i| docs[i as usize].windows(2).any(|w| w == x)).collect();
            assert_eq!(rows(&seg, &mut st, x), want);
        }
    }

    #[test]
    fn like_parsing() {
        let p = |s: &str| {
            let like = parse_like(s.as_bytes(), None)?;
            Some((like.runs.into_iter().map(|r| String::from_utf8(r).unwrap()).collect::<Vec<_>>(), like.exact))
        };
        let one = |s: &str| Some((vec![s.to_string()], true));
        assert_eq!(p("%abc%"), one("abc"));
        assert_eq!(p("abc%"), one("\0abc"));
        assert_eq!(p("%abc"), one("abc\0"));
        assert_eq!(p("abc"), one("\0abc\0"));
        assert_eq!(p(""), one("\0\0"));
        assert_eq!(p(r"%50\%\_off\\%"), one(r"50%_off\"));
        assert_eq!(p("a%z"), Some((vec!["\0a".into(), "z\0".into()], false)));
        assert_eq!(p("%abc_"), Some((vec!["abc".into()], false)));
        assert_eq!((p("%"), p("___")), (Some((vec![], false)), Some((vec![], false))));
        assert_eq!(p(r"%abc\"), None);
    }

    #[test]
    fn ilike_matches_brute_force() {
        let fold = Rc::new(crate::fold::tests::fold(&[('A', "a"), ('B', "b"), ('É', "é"), ('İ', "i\u{307}")]));
        let alphabet: Vec<char> = "aAbBéÉiİ".chars().collect();
        let mut rng = Rng(5);
        for _ in 0..200 {
            let docs: Vec<Vec<u8>> = (0..rng.next(40))
                .map(|_| (0..rng.next(20)).map(|_| alphabet[rng.next(8)]).collect::<String>().into_bytes())
                .collect();
            let mut st = build(&docs);
            let seg = Segment::open(&mut st).unwrap();
            for _ in 0..30 {
                let word: String = (0..1 + rng.next(4)).map(|_| ['a', 'b', 'é', 'i'][rng.next(4)]).collect();
                let like = parse_like(format!("%{word}%").as_bytes(), Some(fold.clone())).unwrap();
                let mut found = Vec::new();
                for m in seg.find(&mut st, &like.runs[0], Some(&fold)) {
                    found.extend((m.range.lo..m.range.hi).map(|i| (seg.locate(&mut st, i).unwrap(), m.loose)));
                }
                for (i, d) in docs.iter().enumerate() {
                    let folded = String::from_utf8(d.clone()).unwrap().to_lowercase();
                    let hits = || found.iter().filter(|(doc, _)| *doc == i as u32);
                    assert!(!folded.contains(&word) || hits().count() > 0, "missed {word} in {folded}");
                    assert!(folded.contains(&word) || hits().all(|(_, loose)| *loose), "false {word} in {folded}");
                    assert!(!folded.contains(&word) || like.may_match(d));
                }
            }
        }
    }

    #[test]
    fn rejects_garbage() {
        assert!(Segment::open(&mut vec![[7u8; PAGE_BYTES]]).is_err());
    }
}
