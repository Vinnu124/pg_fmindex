//! The metapage: the single source of truth for what the index contains.
//!
//! Every structural change is one atomic, WAL-logged metapage update, made
//! after the pages it refers to are in place. A scan copies the metapage once
//! and sees a consistent index; a crash at any point leaves the old state.

use crate::fm::{PAGE_BYTES, Page};
use crate::storage::*;
use pgrx::{pg_sys, prelude::*};

const MAGIC: u32 = 0x464d_4958;
const VERSION: u32 = 3;
/// Segments listed in the metapage itself.
const MAX_RECENT: usize = 300;
const SEGMENT_BYTES: usize = 20;
const SEGMENTS_PER_PAGE: usize = PAGE_BYTES / SEGMENT_BYTES;
const MAX_FREE: usize = 120;
/// Pages set aside at a time for the pending list.
const RESERVE: u32 = 64;

/// A run of consecutive blocks.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub struct Extent {
    pub start: u32,
    pub len: u32,
}

/// An immutable FM-index and its TIDs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SegmentRef {
    pub start: u32,
    pub pages: u32,
    pub docs: u32,
    pub text: u32,
    /// Documents cleared by VACUUM.
    pub dead: u32,
}

/// Rows not yet in a segment, as a byte stream over a chain of pages.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub struct Pending {
    pub head: u32,
    pub tail: u32,
    pub tail_used: u32,
    pub docs: u32,
    pub bytes: u64,
}

/// Blocks no longer in use, but perhaps still being read by transactions that
/// began before `xid`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Free {
    extent: Extent,
    xid: u64,
}

#[derive(Clone, Default, Debug, PartialEq)]
pub struct Meta {
    /// The newest segments. See [`Meta::segments`] for all of them.
    recent: Vec<SegmentRef>,
    /// Blocks listing the older segments, once there are too many for this
    /// page. Never modified: a changed list goes to new blocks.
    older: Extent,
    older_count: u32,
    free: Vec<Free>,
    /// Receives new rows.
    pub active: Pending,
    /// Being turned into a segment. Never grows.
    pub sealed: Pending,
    /// Blocks for the next pending pages.
    reserve: Extent,
    /// Blocks of an unfinished segment and an unfinished list of segments. Only
    /// the merge lock holder uses them, so anything found here when taking that
    /// lock was abandoned.
    pub building: [Extent; 2],
    /// Counts reuses of freed blocks, so scans on a standby can detect them.
    pub reuses: u64,
}

struct Writer<'a>(&'a mut [u8]);
impl Writer<'_> {
    fn u32(&mut self, v: u32) {
        let (a, b) = std::mem::take(&mut self.0).split_at_mut(4);
        a.copy_from_slice(&v.to_le_bytes());
        self.0 = b;
    }
    fn u64(&mut self, v: u64) {
        self.u32(v as u32);
        self.u32((v >> 32) as u32);
    }
    fn extent(&mut self, e: Extent) {
        self.u32(e.start);
        self.u32(e.len);
    }
    fn segment(&mut self, s: &SegmentRef) {
        [s.start, s.pages, s.docs, s.text, s.dead].into_iter().for_each(|v| self.u32(v));
    }
}

struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn u32(&mut self) -> u32 {
        let (a, b) = self.0.split_at(4);
        self.0 = b;
        u32::from_le_bytes(a.try_into().unwrap())
    }
    fn u64(&mut self) -> u64 {
        self.u32() as u64 | (self.u32() as u64) << 32
    }
    fn extent(&mut self) -> Extent {
        Extent { start: self.u32(), len: self.u32() }
    }
    fn segment(&mut self) -> SegmentRef {
        SegmentRef { start: self.u32(), pages: self.u32(), docs: self.u32(), text: self.u32(), dead: self.u32() }
    }
}

const _: () = assert!(128 + MAX_RECENT * SEGMENT_BYTES + MAX_FREE * 16 <= PAGE_BYTES);

/// Blocks needed to list `segments` outside the metapage; 0 if they fit in it.
pub fn list_pages(segments: &[SegmentRef]) -> u32 {
    if segments.len() <= MAX_RECENT { 0 } else { segments.len().div_ceil(SEGMENTS_PER_PAGE) as u32 }
}

/// Passes the pages of such a list to `sink`.
pub fn emit_list(segments: &[SegmentRef], mut sink: impl FnMut(&Page)) {
    for chunk in segments.chunks(SEGMENTS_PER_PAGE) {
        let mut page = [0u8; PAGE_BYTES];
        let mut w = Writer(&mut page);
        chunk.iter().for_each(|s| w.segment(s));
        sink(&page);
    }
}

impl Meta {
    pub fn encode(&self) -> Page {
        let mut page = [0u8; PAGE_BYTES];
        let mut w = Writer(&mut page);
        for v in [MAGIC, VERSION, self.recent.len() as u32, self.free.len() as u32] {
            w.u32(v);
        }
        w.u64(self.reuses);
        for e in [self.reserve, self.building[0], self.building[1], self.older] {
            w.extent(e);
        }
        w.u32(self.older_count);
        for p in [self.active, self.sealed] {
            [p.head, p.tail, p.tail_used, p.docs].into_iter().for_each(|v| w.u32(v));
            w.u64(p.bytes);
        }
        for s in &self.recent {
            w.segment(s);
        }
        for f in &self.free {
            w.extent(f.extent);
            w.u64(f.xid);
        }
        page
    }

    fn decode(page: &Page) -> Self {
        let mut r = Reader(page);
        let (magic, version, recent, free) = (r.u32(), r.u32(), r.u32() as usize, r.u32() as usize);
        if magic == MAGIC && version != VERSION {
            corrupt("index was built by an incompatible version");
        }
        if magic != MAGIC || recent > MAX_RECENT || free > MAX_FREE {
            corrupt("bad metapage");
        }
        let reuses = r.u64();
        let (reserve, building, older) = (r.extent(), [r.extent(), r.extent()], r.extent());
        let older_count = r.u32();
        if older_count as usize > older.len as usize * SEGMENTS_PER_PAGE {
            corrupt("bad metapage");
        }
        let mut pending =
            || Pending { head: r.u32(), tail: r.u32(), tail_used: r.u32(), docs: r.u32(), bytes: r.u64() };
        let (active, sealed) = (pending(), pending());
        let recent = (0..recent).map(|_| r.segment()).collect();
        let free = (0..free).map(|_| Free { extent: r.extent(), xid: r.u64() }).collect();
        Meta { recent, older, older_count, free, active, sealed, reserve, building, reuses }
    }

    /// Reads a consistent copy.
    pub unsafe fn read(index: pg_sys::Relation) -> Self {
        let page = unsafe { read_shared(index, 0) };
        Self::decode(&page)
    }

    /// All segments, oldest first.
    pub unsafe fn segments(&self, index: pg_sys::Relation) -> Vec<SegmentRef> {
        let mut all = Vec::with_capacity(self.segment_count());
        for i in 0..self.older_count.div_ceil(SEGMENTS_PER_PAGE as u32) {
            let page = unsafe { read_shared(index, self.older.start + i) };
            let mut r = Reader(&page[..]);
            let left = self.older_count as usize - all.len();
            all.extend((0..left.min(SEGMENTS_PER_PAGE)).map(|_| r.segment()));
        }
        if self.older_count > 0 {
            unsafe { self.check_conflict(index) };
        }
        all.extend_from_slice(&self.recent);
        all
    }

    pub fn segment_count(&self) -> usize {
        self.older_count as usize + self.recent.len()
    }

    /// On a primary, blocks a scan may be reading are never reused. A standby
    /// replays the reuse without knowing about the scan, which has to notice.
    pub unsafe fn check_conflict(&self, index: pg_sys::Relation) {
        if unsafe { pg_sys::RecoveryInProgress() && Meta::read(index).reuses != self.reuses } {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE,
                "canceling statement due to conflict with recovery",
                "The fmindex changed during the scan. Retry the query."
            );
        }
    }

    /// Whether `segments` can be stored by changing the metapage alone, given
    /// the current list.
    pub fn extends_older(&self, current: &[SegmentRef], segments: &[SegmentRef]) -> bool {
        let n = self.older_count as usize;
        n > 0 && segments.len() <= n + MAX_RECENT && segments.get(..n) == Some(&current[..n])
    }

    /// Lists `segments`, keeping the older ones where they are.
    pub fn set_recent(&mut self, segments: &[SegmentRef]) {
        self.recent = segments[self.older_count as usize..].to_vec();
    }

    /// Lists `segments` using `list`, the [`list_pages`] blocks that
    /// [`emit_list`] was written to. Returns the blocks of the previous list.
    pub fn set_segments(&mut self, segments: &[SegmentRef], list: Extent) -> Extent {
        let outside = if list.len > 0 { segments.len() } else { 0 };
        self.older_count = outside as u32;
        self.recent = segments[outside..].to_vec();
        std::mem::replace(&mut self.older, list)
    }

    /// Marks blocks reusable once no running transaction can be reading them.
    pub fn release(&mut self, extents: impl IntoIterator<Item = Extent>) {
        let xid = unsafe { pg_sys::ReadNextFullTransactionId() }.value;
        self.push_free(extents, xid);
    }

    /// Marks blocks that no scan has ever been able to see as reusable now.
    pub fn release_unseen(&mut self, extent: Extent) {
        self.push_free([extent], 0);
    }

    fn push_free(&mut self, extents: impl IntoIterator<Item = Extent>, xid: u64) {
        self.free.extend(extents.into_iter().filter(|e| e.len > 0).map(|extent| Free { extent, xid }));
        self.tidy();
        if self.free.len() > MAX_FREE {
            self.join_free(|_, _| true);
        }
        // Out of room: forget the smallest. REINDEX recovers such blocks.
        while self.free.len() > MAX_FREE {
            let smallest = (0..self.free.len()).min_by_key(|&i| self.free[i].extent.len).unwrap();
            self.free.remove(smallest);
        }
    }

    /// Joins neighbouring free runs. Runs still waiting for old transactions are
    /// kept apart: joined to a newer one, they would have to wait longer.
    fn tidy(&mut self) {
        for f in &mut self.free {
            let xid = pg_sys::FullTransactionId { value: f.xid };
            if f.xid != 0 && unsafe { pg_sys::GlobalVisCheckRemovableFullXid(std::ptr::null_mut(), xid) } {
                f.xid = 0;
            }
        }
        self.free.sort_by_key(|f| f.extent.start);
        self.join_free(|a, b| a == b);
    }

    fn join_free(&mut self, may_join: impl Fn(u64, u64) -> bool) {
        self.free.dedup_by(|b, a| {
            let join = a.extent.start + a.extent.len == b.extent.start && may_join(a.xid, b.xid);
            if join {
                a.extent.len += b.extent.len;
                a.xid = a.xid.max(b.xid);
            }
            join
        });
    }

    /// All blocks accounted for, except the metapage, segments and pending pages.
    pub fn extents(&self) -> Vec<Extent> {
        let free = self.free.iter().map(|f| f.extent);
        free.chain([self.reserve, self.older]).chain(self.building).collect()
    }

    pub fn free_pages(&self) -> u32 {
        self.free.iter().map(|f| f.extent.len).sum::<u32>() + self.reserve.len
    }

    /// Finds `len` consecutive blocks. The caller must record them in the
    /// metapage before writing to them, so a standby sees `reuses` change first.
    unsafe fn allocate(&mut self, index: pg_sys::Relation, len: u32) -> Extent {
        self.tidy();
        let usable = |f: &Free| f.xid == 0 && f.extent.len >= len;
        // Best fit, to keep large runs for large segments.
        let best = (0..self.free.len()).filter(|&i| usable(&self.free[i])).min_by_key(|&i| self.free[i].extent.len);
        match best {
            Some(i) => {
                self.reuses += 1;
                let e = &mut self.free[i].extent;
                let got = Extent { start: e.start, len };
                e.start += len;
                e.len -= len;
                if e.len == 0 {
                    self.free.remove(i);
                }
                got
            }
            None => Extent { start: unsafe { extend(index, len) }, len },
        }
    }
}

/// Exclusive access to the metapage. Holds a buffer lock: keep it short.
pub struct MetaLock {
    index: pg_sys::Relation,
    page: Locked,
    pub meta: Meta,
}

impl MetaLock {
    pub unsafe fn take(index: pg_sys::Relation) -> Self {
        unsafe {
            let page = Locked::exclusive(index, 0);
            let meta = Meta::decode(page.contents());
            MetaLock { index, page, meta }
        }
    }

    /// Writes the metapage, plus optionally one other page, atomically.
    pub unsafe fn commit_with(&self, other: Option<(&Locked, &mut dyn FnMut(&mut Page))>) {
        let encoded = self.meta.encode();
        let mut write_meta = |p: &mut Page| p.copy_from_slice(&encoded);
        unsafe {
            match other {
                Some((page, edit)) => {
                    log_change(self.index, &mut [(&self.page, &mut write_meta), (page, &mut |p: &mut Page| edit(p))])
                }
                None => log_change(self.index, &mut [(&self.page, &mut write_meta)]),
            }
        }
    }

    pub unsafe fn commit(&self) {
        unsafe { self.commit_with(None) }
    }

    /// Allocates blocks for a new segment (`slot` 0) or list of segments (1) and
    /// records them as being built.
    pub unsafe fn start_building(&mut self, slot: usize, len: u32) -> Extent {
        unsafe {
            self.meta.building[slot] = self.meta.allocate(self.index, len);
            self.commit();
        }
        self.meta.building[slot]
    }

    /// Consecutive blocks for `n` pending pages. They stay reserved until the
    /// next commit, so nothing leaks if the caller fails before that.
    pub unsafe fn pending_blocks(&mut self, n: u32) -> std::ops::Range<u32> {
        if self.meta.reserve.len < n {
            let rest = std::mem::take(&mut self.meta.reserve);
            self.meta.release_unseen(rest);
            unsafe {
                self.meta.reserve = self.meta.allocate(self.index, n.max(RESERVE));
                self.commit();
            }
        }
        let start = self.meta.reserve.start;
        self.meta.reserve.start += n;
        self.meta.reserve.len -= n;
        start..start + n
    }
}
