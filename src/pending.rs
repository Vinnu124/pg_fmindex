//! The pending list: new rows, scanned by every query until they are flushed.
//!
//! A page is `next: u32, unused: u32, data`. Records are packed end to end
//! across pages: `length: u32, tid: 8 bytes, text`.

use crate::fm::{PAGE_BYTES, Page};
use crate::meta::{Extent, MetaLock, Pending};
use crate::storage::*;
use pgrx::pg_sys;

const DATA: usize = 8;
const ROOM: usize = PAGE_BYTES - DATA;
const RECORD_HEADER: usize = 4 + TID_BYTES;

/// Appends one row. Atomic: a crash leaves either all of it or nothing.
pub unsafe fn append(index: pg_sys::Relation, tid: [u8; TID_BYTES], text: &[u8]) -> Pending {
    let mut record = Vec::with_capacity(RECORD_HEADER + text.len());
    record.extend_from_slice(&(text.len() as u32).to_le_bytes());
    record.extend_from_slice(&tid);
    record.extend_from_slice(text);
    unsafe {
        let mut lock = MetaLock::take(index);
        let used = lock.meta.active.tail_used as usize;
        let has_tail = lock.meta.active.docs > 0;
        let room = if has_tail { ROOM - used } else { 0 };
        let (here, rest) = record.split_at(room.min(record.len()));

        // Whole new pages first: nothing refers to them yet.
        let blocks = if rest.is_empty() { 0..0 } else { lock.pending_blocks(rest.len().div_ceil(ROOM) as u32) };
        for (chunk, block) in rest.chunks(ROOM).zip(blocks.clone()) {
            let mut p = [0u8; PAGE_BYTES];
            if block + 1 < blocks.end {
                p[..4].copy_from_slice(&(block + 1).to_le_bytes());
            }
            p[DATA..DATA + chunk.len()].copy_from_slice(chunk);
            write_page(index, block, &p);
        }

        // Then link them in, together with the counts.
        let tail = has_tail.then(|| Locked::exclusive(index, lock.meta.active.tail));
        let a = &mut lock.meta.active;
        a.docs += 1;
        a.bytes += record.len() as u64;
        if rest.is_empty() {
            a.tail_used += here.len() as u32;
        } else {
            if !has_tail {
                a.head = blocks.start;
            }
            a.tail = blocks.end - 1;
            a.tail_used = ((rest.len() - 1) % ROOM + 1) as u32;
        }
        let mut edit = |p: &mut Page| {
            p[DATA + used..DATA + used + here.len()].copy_from_slice(here);
            if !rest.is_empty() {
                p[..4].copy_from_slice(&blocks.start.to_le_bytes());
            }
        };
        match &tail {
            Some(t) => lock.commit_with(Some((t, &mut edit))),
            None => lock.commit(),
        }
        lock.meta.active
    }
}

/// Everything in a pending list as of the metapage copy it came from.
pub struct Contents {
    data: Vec<u8>,
    blocks: Vec<u32>,
}

impl Contents {
    pub unsafe fn read(index: pg_sys::Relation, list: &Pending) -> Self {
        let mut c = Contents { data: Vec::with_capacity(list.bytes as usize), blocks: Vec::new() };
        let mut block = list.head;
        let mut left = list.bytes as usize;
        while left > 0 {
            pgrx::check_for_interrupts();
            // The list may be growing: take only what the metapage promised.
            let page = unsafe { read_shared(index, block) };
            let n = left.min(ROOM);
            c.data.extend_from_slice(&page[DATA..DATA + n]);
            c.blocks.push(block);
            left -= n;
            block = u32::from_le_bytes(page[..4].try_into().unwrap());
            if left > 0 && block == 0 {
                corrupt("pending list ends early");
            }
        }
        c
    }

    pub fn rows(&self) -> impl Iterator<Item = ([u8; TID_BYTES], &[u8])> {
        let mut rest = &self.data[..];
        std::iter::from_fn(move || {
            if rest.is_empty() {
                return None;
            }
            let (Some((len, r)), true) = (rest.split_first_chunk::<4>(), rest.len() >= RECORD_HEADER) else {
                corrupt("bad pending record")
            };
            let (tid, r) = r.split_first_chunk::<TID_BYTES>().unwrap();
            let len = u32::from_le_bytes(*len) as usize;
            if len > r.len() {
                corrupt("bad pending record");
            }
            let (text, r) = r.split_at(len);
            rest = r;
            Some((*tid, text))
        })
    }

    /// The pages read, as runs of consecutive blocks.
    pub fn extents(&self) -> Vec<Extent> {
        let run = |c: &[u32]| Extent { start: c[0], len: c.len() as u32 };
        self.blocks.chunk_by(|a, b| a + 1 == *b).map(run).collect()
    }
}
