//! Turning pending rows into segments, merging segments, and VACUUM.

use crate::fm::Builder;
use crate::meta::{Extent, Meta, MetaLock, Pending, SegmentRef, emit_list, list_pages};
use crate::pending::Contents;
use crate::storage::*;
use pgrx::{pg_sys, prelude::*};
use std::ffi::c_void;

/// Peak merge or build memory per byte of text.
pub const BUILD_BYTES_PER_CHAR: usize = 6;
/// Merge once this many segments of similar size exist.
const FANOUT: usize = 4;
/// Segments an insert tolerates before it merges by itself. Normally VACUUM
/// merges well before this.
const INSERT_MERGES_AT: usize = 64;

/// Serialises everything that replaces segments: flush, merge and VACUUM.
/// Scans and inserts never wait for it.
pub struct MergeLock(pg_sys::Relation);

impl MergeLock {
    pub unsafe fn wait(index: pg_sys::Relation) -> Self {
        unsafe { pg_sys::LockPage(index, 0, pg_sys::ExclusiveLock as i32) };
        unsafe { Self::acquired(index) }
    }
    pub unsafe fn try_take(index: pg_sys::Relation) -> Option<Self> {
        unsafe { pg_sys::ConditionalLockPage(index, 0, pg_sys::ExclusiveLock as i32).then(|| Self::acquired(index)) }
    }
    unsafe fn acquired(index: pg_sys::Relation) -> Self {
        unsafe {
            if Meta::read(index).building.iter().any(|b| b.len > 0) {
                // Left by a crash or an error. No scan ever saw these blocks.
                let mut lock = MetaLock::take(index);
                let abandoned = std::mem::take(&mut lock.meta.building);
                abandoned.into_iter().for_each(|b| lock.meta.release_unseen(b));
                lock.commit();
            }
        }
        MergeLock(index)
    }

    /// Moves pending rows into a segment. Inserts can continue meanwhile.
    pub unsafe fn flush(&self) {
        // A second round picks up rows behind an interrupted earlier flush.
        while unsafe { self.flush_one() } {}
    }

    unsafe fn flush_one(&self) -> bool {
        let index = self.0;
        unsafe {
            let (sealed, more) = {
                let mut lock = MetaLock::take(index);
                let resumed = lock.meta.sealed.docs > 0;
                if !resumed {
                    if lock.meta.active.docs == 0 {
                        return false;
                    }
                    lock.meta.sealed = std::mem::take(&mut lock.meta.active);
                    lock.commit();
                }
                (lock.meta.sealed, resumed)
            };
            let contents = Contents::read(index, &sealed);
            let mut rows = Rows::default();
            for (tid, text) in contents.rows() {
                rows.push(tid, text);
            }
            let new = self.write(rows);
            let mut segments = Meta::read(index).segments(index);
            segments.extend(new);
            self.install(&segments, |meta| {
                meta.sealed = Pending::default();
                meta.release(contents.extents());
            });
            more
        }
    }

    /// Writes a segment that the metapage does not list yet.
    unsafe fn write(&self, rows: Rows) -> Option<SegmentRef> {
        if rows.tids.is_empty() {
            return None;
        }
        let text = rows.builder.text_len() as u32;
        let docs = rows.tids.len();
        let image = rows.builder.finish().unwrap_or_else(|e| error!("fmindex: {e}"));
        let pages = image.pages() + tid_pages(docs);
        let Extent { start, .. } = unsafe { MetaLock::take(self.0).start_building(0, pages) };
        let mut block = start;
        emit_segment(&image, &rows.tids, |p| {
            pgrx::check_for_interrupts();
            unsafe { write_page(self.0, block, p) };
            block += 1;
        });
        assert_eq!(block, start + pages);
        Some(SegmentRef { start, pages, docs: docs as u32, text, dead: 0 })
    }

    /// Replaces the list of segments, together with another change to the
    /// metapage. Only the merge lock holder changes the list.
    unsafe fn install(&self, segments: &[SegmentRef], change: impl FnOnce(&mut Meta)) {
        let index = self.0;
        unsafe {
            let before = Meta::read(index);
            let list = if before.extends_older(&before.segments(index), segments) {
                None
            } else if list_pages(segments) == 0 {
                Some(Extent::default())
            } else {
                let list = MetaLock::take(index).start_building(1, list_pages(segments));
                let mut block = list.start;
                emit_list(segments, |p| {
                    write_page(index, block, p);
                    block += 1;
                });
                Some(list)
            };
            let mut lock = MetaLock::take(index);
            match list {
                None => lock.meta.set_recent(segments),
                Some(list) => {
                    let old = lock.meta.set_segments(segments, list);
                    lock.meta.release([old]);
                }
            }
            lock.meta.building = Default::default();
            change(&mut lock.meta);
            lock.commit();
        }
    }

    /// Merges similar-sized segments until none are left to merge.
    pub unsafe fn merge(&self) {
        while let Some(group) = choose(&unsafe { Meta::read(self.0).segments(self.0) }, memory_limit()) {
            unsafe { self.merge_group(&group) };
        }
    }

    unsafe fn merge_group(&self, group: &[SegmentRef]) {
        let index = self.0;
        unsafe {
            let mut rows = Rows::default();
            for seg in group.iter().filter(|s| s.dead < s.docs) {
                read_segment(index, seg, |tid, text| rows.push(tid, text));
            }
            let new = self.write(rows);
            let mut segments = Meta::read(index).segments(index);
            segments.retain(|s| group.iter().all(|g| g.start != s.start));
            segments.extend(new);
            self.install(&segments, |meta| {
                meta.release(group.iter().map(|g| Extent { start: g.start, len: g.pages }));
            });
        }
    }
}

impl Drop for MergeLock {
    fn drop(&mut self) {
        // On error, transaction abort releases it.
        if !std::thread::panicking() {
            unsafe { pg_sys::UnlockPage(self.0, 0, pg_sys::ExclusiveLock as i32) };
        }
    }
}

/// Passes every row of a segment that VACUUM has not cleared to `each`.
unsafe fn read_segment(index: pg_sys::Relation, seg: &SegmentRef, mut each: impl FnMut([u8; TID_BYTES], &[u8])) {
    pgrx::check_for_interrupts();
    let mut pages = unsafe { Pages::new(index) };
    let open = OpenSegment::open(&mut pages, seg);
    let text = open.fm.extract(&mut open.store(&mut pages)).unwrap_or_else(|e| corrupt(e));
    // Every document starts with \0 and contains no other.
    let mut docs = text.split(|&c| c == 0).skip(1);
    for (i, block) in open.tid_blocks().enumerate() {
        let tids = unsafe { read_shared(index, block) };
        for e in tids[..open.tids_on(i as u32) * TID_BYTES].chunks_exact(TID_BYTES) {
            let doc = docs.next().unwrap_or_else(|| corrupt("fewer rows than TIDs"));
            if decode_tid(e).is_some() {
                each(e.try_into().unwrap(), doc);
            }
        }
    }
}

/// Errors if the index is damaged. Returns the number of unaccounted blocks.
pub unsafe fn check(index: pg_sys::Relation) -> u32 {
    unsafe {
        // Keeps segments and the sealed list as they are; inserts may go on.
        let _lock = pg_sys::RecoveryInProgress().eq(&false).then(|| MergeLock::wait(index));
        let meta = Meta::read(index);
        let mut used = meta.extents();
        used.push(Extent { start: 0, len: 1 });
        for list in [&meta.sealed, &meta.active] {
            let contents = Contents::read(index, list);
            if contents.rows().count() != list.docs as usize {
                corrupt("wrong number of pending rows");
            }
            used.extend(contents.extents());
        }
        for seg in &meta.segments(index) {
            used.push(Extent { start: seg.start, len: seg.pages });
            let mut live = 0;
            read_segment(index, seg, |_, _| live += 1);
            // An interrupted VACUUM clears rows without counting them.
            if live + seg.dead > seg.docs {
                corrupt("wrong number of rows in a segment");
            }
        }
        let blocks = pg_sys::RelationGetNumberOfBlocksInFork(index, pg_sys::ForkNumber::MAIN_FORKNUM);
        used.retain(|e| e.len > 0);
        used.sort_by_key(|e| e.start);
        if used.windows(2).any(|w| w[0].start + w[0].len > w[1].start) {
            corrupt("blocks used twice");
        }
        if used.last().is_some_and(|e| e.start + e.len > blocks) {
            corrupt("file too short");
        }
        blocks.saturating_sub(used.iter().map(|e| e.len).sum())
    }
}

#[derive(Default)]
struct Rows {
    builder: Builder,
    tids: Vec<[u8; TID_BYTES]>,
}

impl Rows {
    fn push(&mut self, tid: [u8; TID_BYTES], text: &[u8]) {
        if !self.builder.push(text) {
            error!("fmindex: segment too large");
        }
        self.tids.push(tid);
    }
}

/// Text bytes that maintenance_work_mem allows in one segment.
pub fn memory_limit() -> u64 {
    let budget = unsafe { pg_sys::maintenance_work_mem } as usize * 1024;
    (budget / BUILD_BYTES_PER_CHAR).min(crate::fm::MAX_TEXT) as u64
}

/// Picks segments to rewrite together: one with many dead rows, or enough of
/// similar size. Each row is then rewritten O(log(index size)) times.
///
/// A segment built with more memory than `limit` allows now is still rewritten
/// once half of it is dead. That takes about as much memory as building it did,
/// but otherwise its deleted text would stay forever.
fn choose(segments: &[SegmentRef], limit: u64) -> Option<Vec<SegmentRef>> {
    let live = |s: &SegmentRef| s.text as u64 * (s.docs - s.dead) as u64 / s.docs.max(1) as u64;
    let too_dead = |s: &&SegmentRef| s.dead as u64 * if s.text as u64 <= limit { 3 } else { 2 } > s.docs as u64;
    if let Some(s) = segments.iter().find(too_dead) {
        return Some(vec![*s]);
    }
    let level = |s: &SegmentRef| (live(s) >> 20).max(1).ilog(FANOUT as u64);
    let mut by_size = segments.to_vec();
    by_size.sort_by_key(live);
    by_size.chunk_by(|a, b| level(a) == level(b)).filter(|g| g.len() >= FANOUT).find_map(|group| {
        let mut total = 0;
        let fits = |s: &&SegmentRef| {
            total += s.text as u64;
            total <= limit
        };
        let chosen: Vec<_> = group.iter().take_while(fits).copied().collect();
        (chosen.len() >= FANOUT).then_some(chosen)
    })
}

/// Called after an insert that filled the pending list. If someone else is
/// already flushing or merging, lets the list grow, unless it is `far_over`.
pub unsafe fn after_insert(index: pg_sys::Relation, far_over: bool) {
    unsafe {
        let lock = if far_over { Some(MergeLock::wait(index)) } else { MergeLock::try_take(index) };
        if let Some(lock) = lock {
            lock.flush();
            if Meta::read(index).segment_count() >= INSERT_MERGES_AT {
                lock.merge();
            }
        }
    }
}

unsafe fn vacuum_delay_point() {
    #[cfg(any(feature = "pg16", feature = "pg17"))]
    unsafe {
        pg_sys::vacuum_delay_point()
    };
    #[cfg(not(any(feature = "pg16", feature = "pg17")))]
    unsafe {
        pg_sys::vacuum_delay_point(false)
    };
}

#[pg_guard]
pub unsafe extern "C-unwind" fn ambulkdelete(
    info: *mut pg_sys::IndexVacuumInfo,
    stats: *mut pg_sys::IndexBulkDeleteResult,
    callback: pg_sys::IndexBulkDeleteCallback,
    state: *mut c_void,
) -> *mut pg_sys::IndexBulkDeleteResult {
    unsafe {
        let index = (*info).index;
        let stats = if stats.is_null() { PgBox::<pg_sys::IndexBulkDeleteResult>::alloc0().into_pg() } else { stats };
        let callback = callback.expect("bulk delete callback");
        let is_dead = |mut tid| pg_sys::ffi::pg_guard_ffi_boundary(|| callback(&mut tid, state));

        // The lock stops a merge from copying a TID just before it is cleared.
        // Rows added after the flush are too new to be in VACUUM's dead list.
        let lock = MergeLock::wait(index);
        lock.flush();
        (*stats).num_index_tuples = 0.0;
        let mut pages = Pages::new(index);
        let mut segments = Meta::read(index).segments(index);
        let mut changed = false;
        for seg in &mut segments {
            let open = OpenSegment::open(&mut pages, seg);
            let mut cleared = 0;
            for (i, block) in open.tid_blocks().enumerate() {
                vacuum_delay_point();
                let page = Locked::exclusive(index, block);
                let mut dead = Vec::new();
                for (k, e) in page.contents()[..open.tids_on(i as u32) * TID_BYTES].chunks_exact(TID_BYTES).enumerate()
                {
                    match decode_tid(e) {
                        Some(tid) if is_dead(tid) => dead.push(k),
                        Some(_) => (*stats).num_index_tuples += 1.0,
                        None => cleared += 1,
                    }
                }
                if !dead.is_empty() {
                    let mut clear = |p: &mut crate::fm::Page| {
                        dead.iter().for_each(|k| p[k * TID_BYTES..(k + 1) * TID_BYTES].fill(0));
                    };
                    log_change(index, &mut [(&page, &mut clear)]);
                    (*stats).tuples_removed += dead.len() as f64;
                    cleared += dead.len() as u32;
                }
            }
            changed |= cleared != seg.dead;
            seg.dead = cleared;
        }
        if changed {
            lock.install(&segments, |_| {});
        }
        stats
    }
}

#[pg_guard]
pub unsafe extern "C-unwind" fn amvacuumcleanup(
    info: *mut pg_sys::IndexVacuumInfo,
    stats: *mut pg_sys::IndexBulkDeleteResult,
) -> *mut pg_sys::IndexBulkDeleteResult {
    unsafe {
        if (*info).analyze_only {
            return stats;
        }
        let index = (*info).index;
        compact(index);
        let meta = Meta::read(index);
        let stats = if stats.is_null() { PgBox::<pg_sys::IndexBulkDeleteResult>::alloc0().into_pg() } else { stats };
        (*stats).num_pages = pg_sys::RelationGetNumberOfBlocksInFork(index, pg_sys::ForkNumber::MAIN_FORKNUM);
        (*stats).pages_free = meta.free_pages();
        (*stats).num_index_tuples = meta.segments(index).iter().map(|s| (s.docs - s.dead) as f64).sum::<f64>()
            + (meta.active.docs + meta.sealed.docs) as f64;
        stats
    }
}

pub unsafe fn compact(index: pg_sys::Relation) {
    unsafe {
        let lock = MergeLock::wait(index);
        lock.flush();
        lock.merge();
    }
}
