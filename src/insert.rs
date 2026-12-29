//! CREATE INDEX and INSERT.

use crate::fm::Builder;
use crate::maintain::{after_insert, memory_limit};
use crate::meta::{Extent, Meta, SegmentRef, emit_list, list_pages};
use crate::pending;
use crate::storage::*;
use pgrx::{pg_sys, prelude::*};
use std::ffi::c_void;

struct BuildState {
    index: pg_sys::Relation,
    builder: Builder,
    tids: Vec<[u8; TID_BYTES]>,
    segments: Vec<SegmentRef>,
    segment_limit: u64,
    rows: f64,
}

impl BuildState {
    unsafe fn flush(&mut self) {
        if self.tids.is_empty() {
            return;
        }
        let (index, builder) = (self.index, std::mem::take(&mut self.builder));
        let (docs, text) = (self.tids.len(), builder.text_len() as u32);
        let image = builder.finish().unwrap_or_else(|e| error!("fmindex: {e}"));
        let mut start = None;
        // Nothing else can touch the index yet, so blocks are consecutive. The
        // whole index is WAL-logged at the end.
        emit_segment(&image, &self.tids, |p| {
            pgrx::check_for_interrupts();
            let block = unsafe { append_page(index, pg_sys::ForkNumber::MAIN_FORKNUM, p) };
            start.get_or_insert(block);
        });
        let pages = image.pages() + tid_pages(docs);
        self.segments.extend(start.map(|start| SegmentRef { start, pages, docs: docs as u32, text, dead: 0 }));
        self.tids.clear();
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn add_row(
    _index: pg_sys::Relation,
    tid: pg_sys::ItemPointer,
    values: *mut pg_sys::Datum,
    isnull: *mut bool,
    _alive: bool,
    state: *mut c_void,
) {
    unsafe {
        let st = &mut *state.cast::<BuildState>();
        if *isnull {
            return; // NULL never matches LIKE
        }
        let raw = (*values).cast_mut_ptr::<pg_sys::varlena>();
        let flat = pg_sys::pg_detoast_datum_packed(raw);
        let text = pgrx::varlena_to_byte_slice(flat);
        if st.builder.docs() > 0 && (st.builder.text_len() + text.len()) as u64 > st.segment_limit {
            st.flush();
        }
        if !st.builder.push(text) {
            error!("fmindex: value too large to index");
        }
        st.tids.push(encode_tid(*tid));
        st.rows += 1.0;
        if flat != raw {
            pg_sys::pfree(flat.cast());
        }
    }
    pgrx::check_for_interrupts();
}

#[pg_guard]
pub unsafe extern "C-unwind" fn ambuild(
    heap: pg_sys::Relation,
    index: pg_sys::Relation,
    info: *mut pg_sys::IndexInfo,
) -> *mut pg_sys::IndexBuildResult {
    unsafe {
        let collation = *(*index).rd_indcollation;
        if collation != pg_sys::InvalidOid && !pg_sys::get_collation_isdeterministic(collation) {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "fmindex does not support nondeterministic collations"
            );
        }
        let mut st = BuildState {
            index,
            builder: Builder::default(),
            tids: Vec::new(),
            segments: Vec::new(),
            segment_limit: memory_limit(),
            rows: 0.0,
        };
        append_page(index, pg_sys::ForkNumber::MAIN_FORKNUM, &Meta::default().encode());
        let heap_rows = pg_sys::table_index_build_scan(
            heap,
            index,
            info,
            true,
            false,
            Some(add_row),
            (&raw mut st).cast(),
            std::ptr::null_mut(),
        );
        st.flush();
        let mut list = Extent { start: 0, len: list_pages(&st.segments) };
        if list.len > 0 {
            let mut first = None;
            emit_list(&st.segments, |p| {
                let block = append_page(index, pg_sys::ForkNumber::MAIN_FORKNUM, p);
                first.get_or_insert(block);
            });
            list.start = first.unwrap_or_default();
        }
        let mut meta = Meta::default();
        meta.set_segments(&st.segments, list);
        let meta = meta.encode();
        let first = Locked::exclusive(index, 0);
        contents(pg_sys::BufferGetPage(first.0)).copy_from_slice(&meta);
        pg_sys::MarkBufferDirty(first.0);
        drop(first);
        if (*(*index).rd_rel).relpersistence == pg_sys::RELPERSISTENCE_PERMANENT as std::ffi::c_char {
            let fork = pg_sys::ForkNumber::MAIN_FORKNUM;
            let blocks = pg_sys::RelationGetNumberOfBlocksInFork(index, fork);
            pg_sys::log_newpage_range(index, fork, 0, blocks, true);
        }
        let mut result = PgBox::<pg_sys::IndexBuildResult>::alloc0();
        result.heap_tuples = heap_rows;
        result.index_tuples = st.rows;
        result.into_pg()
    }
}

/// Unlogged tables: the empty index that replaces the real one after a crash.
#[pg_guard]
pub unsafe extern "C-unwind" fn ambuildempty(index: pg_sys::Relation) {
    unsafe {
        let fork = pg_sys::ForkNumber::INIT_FORKNUM;
        append_page(index, fork, &Meta::default().encode());
        pg_sys::log_newpage_range(index, fork, 0, 1, true);
    }
}

#[pg_guard]
pub unsafe extern "C-unwind" fn aminsert(
    index: pg_sys::Relation,
    values: *mut pg_sys::Datum,
    isnull: *mut bool,
    tid: pg_sys::ItemPointer,
    _heap: pg_sys::Relation,
    _unique: pg_sys::IndexUniqueCheck::Type,
    _unchanged: bool,
    _info: *mut pg_sys::IndexInfo,
) -> bool {
    unsafe {
        if *isnull {
            return false; // NULL never matches LIKE
        }
        let raw = (*values).cast_mut_ptr::<pg_sys::varlena>();
        let flat = pg_sys::pg_detoast_datum_packed(raw);
        let list = pending::append(index, encode_tid(*tid), pgrx::varlena_to_byte_slice(flat));
        if flat != raw {
            pg_sys::pfree(flat.cast());
        }
        let limit = crate::PENDING_LIMIT_KB.get() as u64 * 1024;
        if list.bytes >= limit {
            after_insert(index, list.bytes >= limit * 16);
        }
    }
    false // only meaningful for unique indexes
}
