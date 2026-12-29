//! Buffer access and segment pages.

use crate::fm::{PAGE_BYTES, Page, Segment, Store};
use crate::meta::SegmentRef;
use pgrx::{pg_sys, prelude::*};

/// Page contents start after the (MAXALIGNed) standard page header.
const HEADER: usize = 24;
/// A TID entry is block (u32), offset (u16), padding. Offset 0 means vacuumed.
pub const TID_BYTES: usize = 8;
pub const TIDS_PER_PAGE: usize = PAGE_BYTES / TID_BYTES;

const _: () = assert!(HEADER + PAGE_BYTES <= pg_sys::BLCKSZ as usize);

pub fn corrupt(what: &str) -> ! {
    ereport!(ERROR, PgSqlErrorCode::ERRCODE_INDEX_CORRUPTED, format!("fmindex: {what}"), "REINDEX the index.");
}

/// # Safety
/// `page` must point to a pinned `BLCKSZ` page.
pub unsafe fn contents<'a>(page: pg_sys::Page) -> &'a mut Page {
    unsafe { &mut *page.cast::<u8>().add(HEADER).cast::<Page>() }
}

unsafe fn init_page(page: pg_sys::Page, data: &Page) {
    unsafe {
        pg_sys::PageInit(page, pg_sys::BLCKSZ as usize, 0);
        // WAL full-page images drop everything between pd_lower and pd_upper.
        (*page.cast::<pg_sys::PageHeaderData>()).pd_lower = (HEADER + PAGE_BYTES) as u16;
        contents(page).copy_from_slice(data);
    }
}

/// Appends a page to `fork` and returns its block number. Not WAL-logged.
pub unsafe fn append_page(index: pg_sys::Relation, fork: pg_sys::ForkNumber::Type, data: &Page) -> u32 {
    unsafe {
        let buf = pg_sys::ReadBufferExtended(
            index,
            fork,
            pg_sys::InvalidBlockNumber, // P_NEW
            pg_sys::ReadBufferMode::RBM_ZERO_AND_LOCK,
            std::ptr::null_mut(),
        );
        init_page(pg_sys::BufferGetPage(buf), data);
        pg_sys::MarkBufferDirty(buf);
        let block = pg_sys::BufferGetBlockNumber(buf);
        pg_sys::UnlockReleaseBuffer(buf);
        block
    }
}

/// A pinned and locked index page.
pub struct Locked(pub pg_sys::Buffer);

impl Locked {
    pub unsafe fn exclusive(index: pg_sys::Relation, block: u32) -> Self {
        unsafe {
            let buf = pg_sys::ReadBuffer(index, block);
            pg_sys::LockBuffer(buf, pg_sys::BUFFER_LOCK_EXCLUSIVE as _);
            Locked(buf)
        }
    }
    pub unsafe fn contents(&self) -> &Page {
        unsafe { contents(pg_sys::BufferGetPage(self.0)) }
    }
}

impl Drop for Locked {
    fn drop(&mut self) {
        // On error, transaction abort releases the lock and the pin.
        if !std::thread::panicking() {
            unsafe { pg_sys::UnlockReleaseBuffer(self.0) };
        }
    }
}

/// Applies edits to up to four locked pages as one atomic, WAL-logged change.
pub unsafe fn log_change(index: pg_sys::Relation, edits: &mut [(&Locked, &mut dyn FnMut(&mut Page))]) {
    unsafe {
        let xlog = pg_sys::GenericXLogStart(index);
        for (page, edit) in edits {
            edit(contents(pg_sys::GenericXLogRegisterBuffer(xlog, page.0, 0)));
        }
        pg_sys::GenericXLogFinish(xlog);
    }
}

/// Fills an allocated block that nothing refers to yet. WAL-logged.
pub unsafe fn write_page(index: pg_sys::Relation, block: u32, data: &Page) {
    unsafe {
        let buf = pg_sys::ReadBufferExtended(
            index,
            pg_sys::ForkNumber::MAIN_FORKNUM,
            block,
            pg_sys::ReadBufferMode::RBM_ZERO_AND_LOCK,
            std::ptr::null_mut(),
        );
        let xlog = pg_sys::GenericXLogStart(index);
        init_page(pg_sys::GenericXLogRegisterBuffer(xlog, buf, pg_sys::GENERIC_XLOG_FULL_IMAGE as i32), data);
        pg_sys::GenericXLogFinish(xlog);
        pg_sys::UnlockReleaseBuffer(buf);
    }
}

/// Adds `n` consecutive blocks to the end of the index; returns the first.
pub unsafe fn extend(index: pg_sys::Relation, n: u32) -> u32 {
    unsafe {
        // Every extension takes this lock, so the blocks are contiguous.
        pg_sys::LockRelationForExtension(index, pg_sys::ExclusiveLock as i32);
        let bmr = pg_sys::BufferManagerRelation { rel: index, ..Default::default() };
        let (mut first, mut done) = (None, 0);
        while done < n {
            let mut bufs = [0; 64];
            let mut got = 0;
            let start = pg_sys::ExtendBufferedRelBy(
                bmr,
                pg_sys::ForkNumber::MAIN_FORKNUM,
                std::ptr::null_mut(),
                pg_sys::ExtendBufferedFlags::EB_SKIP_EXTENSION_LOCK as u32,
                (n - done).min(64),
                bufs.as_mut_ptr(),
                &mut got,
            );
            first.get_or_insert(start);
            bufs[..got as usize].iter().for_each(|&b| pg_sys::ReleaseBuffer(b));
            done += got;
        }
        pg_sys::UnlockRelationForExtension(index, pg_sys::ExclusiveLock as i32);
        let first = first.expect("n > 0");
        // Extending is not WAL-logged. Logging the last block makes sure that
        // after recovery the file covers all blocks the metapage may refer to.
        write_page(index, first + n - 1, &[0; PAGE_BYTES]);
        first
    }
}

/// Copies a page that may be modified concurrently.
pub unsafe fn read_shared(index: pg_sys::Relation, block: u32) -> Box<Page> {
    unsafe {
        let buf = pg_sys::ReadBuffer(index, block);
        pg_sys::LockBuffer(buf, pg_sys::BUFFER_LOCK_SHARE as _);
        let copy = Box::new(*contents(pg_sys::BufferGetPage(buf)));
        pg_sys::UnlockReleaseBuffer(buf);
        copy
    }
}

pub fn encode_tid(tid: pg_sys::ItemPointerData) -> [u8; TID_BYTES] {
    let (block, offset) = pgrx::itemptr::item_pointer_get_both(tid);
    let mut e = [0; TID_BYTES];
    e[..4].copy_from_slice(&block.to_le_bytes());
    e[4..6].copy_from_slice(&offset.to_le_bytes());
    e
}

/// `None` for an entry cleared by VACUUM.
pub fn decode_tid(e: &[u8]) -> Option<pg_sys::ItemPointerData> {
    let block = u32::from_le_bytes(e[..4].try_into().unwrap());
    let offset = u16::from_le_bytes(e[4..6].try_into().unwrap());
    if offset == 0 {
        return None;
    }
    Some(pg_sys::ItemPointerData {
        ip_blkid: pg_sys::BlockIdData { bi_hi: (block >> 16) as u16, bi_lo: block as u16 },
        ip_posid: offset,
    })
}

/// Direct-mapped cache of pinned index pages. Starts small and grows with the
/// number of misses, so short scans stay cheap and long ones stop re-pinning.
///
/// Pages read through it are never modified after the build, so a pin without a
/// lock is enough. TID and pending pages change and must use [`read_shared`].
pub struct Pages {
    index: pg_sys::Relation,
    slots: Vec<Slot>,
    max_slots: usize,
    misses: usize,
}

#[derive(Clone, Copy)]
struct Slot {
    block: u32,
    buffer: pg_sys::Buffer,
    page: *const Page,
}

const EMPTY: Slot = Slot { block: pg_sys::InvalidBlockNumber, buffer: 0, page: std::ptr::null() };

impl Pages {
    /// # Safety
    /// `index` must stay open for as long as the value lives.
    pub unsafe fn new(index: pg_sys::Relation) -> Self {
        let max_slots = unsafe { Self::slots_for(index) };
        Pages { index, slots: vec![EMPTY; max_slots.min(64)], max_slots, misses: 0 }
    }

    /// Most pages one scan may pin: 1/64 of shared_buffers, or for a temporary
    /// table 1/4 of temp_buffers, which no other session uses.
    unsafe fn slots_for(index: pg_sys::Relation) -> usize {
        let share = unsafe {
            if (*(*index).rd_rel).relpersistence == pg_sys::RELPERSISTENCE_TEMP as std::ffi::c_char {
                pg_sys::num_temp_buffers / 4
            } else {
                pg_sys::NBuffers / 64
            }
        };
        1 << share.clamp(4, 8192).ilog2()
    }

    pub fn max_slots(&self) -> usize {
        self.max_slots
    }

    #[inline]
    fn get(&mut self, block: u32) -> &Page {
        let mut i = block as usize & (self.slots.len() - 1);
        if self.slots[i].block != block {
            i = self.load(block);
        }
        // SAFETY: the slot holds a pin on this buffer until it is replaced,
        // which needs &mut self and so cannot happen while the result is live.
        unsafe { &*self.slots[i].page }
    }

    #[cold]
    fn load(&mut self, block: u32) -> usize {
        self.misses += 1;
        if self.misses > self.slots.len() && self.slots.len() < self.max_slots {
            // Pages in different slots stay in different slots of a larger table.
            let n = (self.slots.len() * 4).min(self.max_slots);
            let old = std::mem::replace(&mut self.slots, vec![EMPTY; n]);
            for s in old.into_iter().filter(|s| s.buffer != 0) {
                self.slots[s.block as usize & (n - 1)] = s;
            }
        }
        let i = block as usize & (self.slots.len() - 1);
        unsafe {
            let old = std::mem::replace(&mut self.slots[i], EMPTY);
            if old.buffer != 0 {
                pg_sys::ReleaseBuffer(old.buffer);
            }
            let buffer = pg_sys::ReadBuffer(self.index, block);
            self.slots[i] = Slot { block, buffer, page: contents(pg_sys::BufferGetPage(buffer)) };
        }
        i
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        // On error, transaction abort releases the pins.
        if !std::thread::panicking() {
            for slot in self.slots.iter().filter(|s| s.buffer != 0) {
                unsafe { pg_sys::ReleaseBuffer(slot.buffer) };
            }
        }
    }
}

/// Pages of one segment, renumbered from 0.
pub struct SegmentPages<'a> {
    pages: &'a mut Pages,
    start: u32,
}

impl Store for SegmentPages<'_> {
    #[inline]
    fn page(&mut self, no: u32) -> &Page {
        self.pages.get(self.start + no)
    }
}

pub struct OpenSegment {
    pub fm: Segment,
    start: u32,
}

impl OpenSegment {
    pub fn open(pages: &mut Pages, seg: &SegmentRef) -> Self {
        match Segment::open(&mut SegmentPages { pages, start: seg.start }) {
            Ok(fm) => OpenSegment { fm, start: seg.start },
            Err(e) => corrupt(e),
        }
    }
    pub fn all(pages: &mut Pages, segments: &[SegmentRef]) -> Vec<Self> {
        segments.iter().map(|s| Self::open(pages, s)).collect()
    }
    pub fn store<'a>(&self, pages: &'a mut Pages) -> SegmentPages<'a> {
        SegmentPages { pages, start: self.start }
    }
    /// Blocks holding the TID array, which follows the FM-index pages.
    pub fn tid_blocks(&self) -> std::ops::Range<u32> {
        let first = self.start + self.fm.pages();
        first..first + tid_pages(self.fm.docs() as usize)
    }
    /// Entries used on the `i`-th TID page.
    pub fn tids_on(&self, i: u32) -> usize {
        (self.fm.docs() as usize - i as usize * TIDS_PER_PAGE).min(TIDS_PER_PAGE)
    }
}

pub fn tid_pages(docs: usize) -> u32 {
    docs.div_ceil(TIDS_PER_PAGE) as u32
}

/// Passes every page of a segment to `sink`: the FM-index, then the TIDs.
pub fn emit_segment(image: &crate::fm::Image, tids: &[[u8; TID_BYTES]], mut sink: impl FnMut(&Page)) {
    image.emit(&mut sink);
    for chunk in tids.chunks(TIDS_PER_PAGE) {
        let mut p = [0u8; PAGE_BYTES];
        p[..chunk.len() * TID_BYTES].copy_from_slice(chunk.as_flattened());
        sink(&p);
    }
}
