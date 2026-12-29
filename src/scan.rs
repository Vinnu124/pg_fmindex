//! Bitmap scans and their cost estimate.

use crate::fm::{Like, Match, parse_like};
use crate::fold::{Fold, lower};
use crate::meta::Meta;
use crate::pending::Contents;
use crate::storage::*;
use pgrx::{pg_sys, prelude::*};

const NS_PER_COST_UNIT: f64 = 10_000.0;
const ILIKE_COST: f64 = 4.0;
// Operator numbers in sql/access_method.sql. LIKE is 1.
const ILIKE_STRATEGY: u32 = 2;
const EQUAL_STRATEGY: u32 = 3;

/// Time to map occurrences to rows. Constants measured with calibrate.py: CPU
/// work per occurrence, plus page pins, which are paid once per page if the
/// whole index fits in the pin cache and per occurrence if not.
fn locate_ns(occurrences: f64, segments: &[OpenSegment]) -> f64 {
    let pages: f64 = segments.iter().map(|s| s.fm.pages() as f64).sum();
    let mut pins = occurrences * 1400.0;
    if pages <= Pages::max_slots() as f64 {
        pins = pins.min(pages * 170.0);
    }
    occurrences * 400.0 + pins
}

/// Time to look up one byte of a pattern in one segment: two page visits per
/// level of the index. This is what makes a B-tree cheaper for `=`.
const LOOKUP_NS: f64 = 1500.0;

/// Pattern bytes looked up, at most. Long runs stop early, see `Segment::find`.
fn lookup_bytes(patterns: &[Option<Like>]) -> f64 {
    patterns.iter().flatten().flat_map(|l| &l.runs).map(|r| r.len().min(64) as f64).sum()
}

/// Time to detoast rows and run LIKE on them. LIKE stops at the first match, so
/// rows with many occurrences are cheaper.
fn recheck_ns(rows: f64, occurrences: f64, segments: &[OpenSegment]) -> f64 {
    let bytes: f64 = segments.iter().map(|s| s.fm.text_len() as f64).sum();
    let docs = doc_count(segments);
    rows / docs * bytes * (1.0 + 1.5 / (1.0 + occurrences / docs)) + rows * 100.0
}

fn doc_count(segments: &[OpenSegment]) -> f64 {
    segments.iter().map(|s| s.fm.docs() as f64).sum::<f64>().max(1.0)
}

/// What the index can do for a set of LIKE patterns that must all hold.
enum Plan {
    /// Rows containing this run, per segment.
    Run { matches: Vec<Vec<Match>>, count: u64, exact: bool },
    /// No run helps enough: return every row and let the executor check.
    Everything,
}

fn plan(pages: &mut Pages, segments: &[OpenSegment], patterns: &[Option<Like>]) -> Plan {
    let mut best: Option<(Vec<Vec<Match>>, u64)> = None;
    for (run, like) in patterns.iter().flatten().flat_map(|l| l.runs.iter().map(move |r| (r, l))) {
        let find = |s: &OpenSegment| s.fm.find(&mut s.store(pages), run, like.fold.as_deref());
        let matches: Vec<Vec<Match>> = segments.iter().map(find).collect();
        let count = matches.iter().flatten().map(|m| m.range.count()).sum();
        if best.as_ref().is_none_or(|b| count < b.1) {
            best = Some((matches, count));
        }
    }
    let exact = matches!(patterns, [Some(l)] if l.exact);
    match best {
        Some((matches, count)) => {
            let (n, docs) = (count as f64, doc_count(segments));
            // Lower-casing the text makes ILIKE several times slower than LIKE.
            let slower = if patterns.iter().flatten().any(|l| l.fold.is_some()) { ILIKE_COST } else { 1.0 };
            let recheck = if exact { 0.0 } else { recheck_ns(n.min(docs), n, segments) };
            if locate_ns(n, segments) + recheck * slower <= recheck_ns(docs, n, segments) * slower {
                Plan::Run { matches, count, exact }
            } else {
                Plan::Everything
            }
        }
        None => Plan::Everything,
    }
}

#[pg_guard]
pub unsafe extern "C-unwind" fn ambeginscan(
    index: pg_sys::Relation,
    nkeys: std::ffi::c_int,
    norderbys: std::ffi::c_int,
) -> pg_sys::IndexScanDesc {
    unsafe { pg_sys::RelationGetIndexScan(index, nkeys, norderbys) }
}

#[pg_guard]
pub unsafe extern "C-unwind" fn amrescan(
    scan: pg_sys::IndexScanDesc,
    keys: pg_sys::ScanKey,
    nkeys: std::ffi::c_int,
    _orderbys: pg_sys::ScanKey,
    _norderbys: std::ffi::c_int,
) {
    unsafe {
        if !keys.is_null() && nkeys > 0 {
            std::ptr::copy(keys, (*scan).keyData, nkeys as usize);
        }
    }
}

#[pg_guard]
pub unsafe extern "C-unwind" fn amendscan(_scan: pg_sys::IndexScanDesc) {}

#[pg_guard]
pub unsafe extern "C-unwind" fn amgetbitmap(scan: pg_sys::IndexScanDesc, tbm: *mut pg_sys::TIDBitmap) -> i64 {
    unsafe {
        let index = (*scan).indexRelation;
        let mut patterns = Vec::new();
        for i in 0..(*scan).numberOfKeys as usize {
            let key = &*(*scan).keyData.add(i);
            if key.sk_flags & pg_sys::SK_ISNULL as i32 != 0 {
                return 0; // LIKE NULL is never true
            }
            patterns.push(parse_datum(key.sk_argument, key.sk_strategy as u32, key.sk_collation));
        }
        let mut pages = Pages::new(index);
        // One copy of the metapage gives one consistent view of the index.
        let meta = Meta::read(index);
        let segments = OpenSegment::all(&mut pages, &meta);
        let mut added = 0;
        match plan(&mut pages, &segments, &patterns) {
            Plan::Everything => {
                for seg in &segments {
                    for (i, block) in seg.tid_blocks().enumerate() {
                        pgrx::check_for_interrupts();
                        let page = read_shared(index, block);
                        let used = &page[..seg.tids_on(i as u32) * TID_BYTES];
                        added += add(tbm, used.chunks_exact(TID_BYTES), true);
                    }
                }
            }
            Plan::Run { matches, exact, .. } => {
                for (seg, Match { range, loose }) in
                    segments.iter().zip(matches).flat_map(|(s, all)| all.into_iter().map(move |m| (s, m)))
                {
                    let mut docs = Vec::with_capacity(range.count() as usize);
                    for i in range.lo..range.hi {
                        if i % 256 == 0 {
                            pgrx::check_for_interrupts();
                        }
                        let doc = seg.fm.locate(&mut seg.store(&mut pages), i);
                        docs.push(doc.unwrap_or_else(|| corrupt("cannot locate a match")));
                    }
                    docs.sort_unstable();
                    docs.dedup();
                    let first = seg.tid_blocks().start;
                    for group in docs.chunk_by(|a, b| a / TIDS_PER_PAGE as u32 == b / TIDS_PER_PAGE as u32) {
                        let page = read_shared(index, first + group[0] / TIDS_PER_PAGE as u32);
                        let entry = |d: &u32| {
                            let at = *d as usize % TIDS_PER_PAGE * TID_BYTES;
                            &page[at..at + TID_BYTES]
                        };
                        added += add(tbm, group.iter().map(entry), loose || !exact);
                    }
                }
            }
        }
        // Rows not in a segment yet are checked one by one.
        let exact = matches!(&patterns[..], [Some(l)] if l.exact && l.fold.is_none());
        for list in [&meta.sealed, &meta.active] {
            let contents = Contents::read(index, list);
            let hits = contents.rows().filter(|(_, text)| patterns.iter().flatten().all(|l| l.may_match(text)));
            let tids: Vec<_> = hits.map(|(tid, _)| tid).collect();
            added += add(tbm, tids.iter().map(|t| &t[..]), !exact);
        }
        // On a primary, blocks a scan may be reading are never reused. A standby
        // replays the reuse without knowing about this scan.
        if pg_sys::RecoveryInProgress() && Meta::read(index).reuses != meta.reuses {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE,
                "canceling statement due to conflict with recovery",
                "The fmindex changed during the scan. Retry the query."
            );
        }
        added
    }
}

unsafe fn add<'a>(tbm: *mut pg_sys::TIDBitmap, entries: impl Iterator<Item = &'a [u8]>, recheck: bool) -> i64 {
    let mut tids: Vec<_> = entries.filter_map(decode_tid).collect();
    if !tids.is_empty() {
        unsafe { pg_sys::tbm_add_tuples(tbm, tids.as_mut_ptr(), tids.len() as i32, recheck) };
    }
    tids.len() as i64
}

unsafe fn parse_datum(d: pg_sys::Datum, strategy: u32, collation: pg_sys::Oid) -> Option<Like> {
    unsafe {
        let text = pg_sys::pg_detoast_datum_packed(d.cast_mut_ptr());
        let pattern = pgrx::varlena_to_byte_slice(text);
        match strategy {
            ILIKE_STRATEGY => parse_like(&lower(pattern, collation), Some(Fold::for_collation(collation))),
            EQUAL_STRATEGY => Some(Like::whole(pattern)),
            _ => parse_like(pattern, None),
        }
    }
}

/// Pointers in a Postgres `List` of nodes.
unsafe fn items<T>(list: *mut pg_sys::List) -> Vec<*mut T> {
    if list.is_null() {
        return Vec::new();
    }
    unsafe { (0..(*list).length as usize).map(|i| (*(*list).elements.add(i)).ptr_value.cast()).collect() }
}

/// Patterns in the index quals, or `None` if any is not known at plan time.
unsafe fn constant_patterns(path: *mut pg_sys::IndexPath) -> Option<Vec<Option<Like>>> {
    unsafe {
        let mut out = Vec::new();
        let family = *(*(*path).indexinfo).opfamily;
        for clause in items::<pg_sys::IndexClause>((*path).indexclauses) {
            for qual in items::<pg_sys::RestrictInfo>((*clause).indexquals) {
                let op = (*qual).clause.cast::<pg_sys::OpExpr>();
                if (*op).xpr.type_ != pg_sys::NodeTag::T_OpExpr {
                    return None;
                }
                let arg = *items::<pg_sys::Node>((*op).args).get(1)?;
                if (*arg).type_ != pg_sys::NodeTag::T_Const {
                    return None;
                }
                let c = arg.cast::<pg_sys::Const>();
                if (*c).constisnull {
                    return None;
                }
                let strategy = pg_sys::get_op_opfamily_strategy((*op).opno, family);
                out.push(parse_datum((*c).constvalue, strategy as u32, (*op).inputcollid));
            }
        }
        Some(out)
    }
}

/// Counting occurrences costs microseconds, so the planner gets a real count
/// rather than a guess.
#[pg_guard]
pub unsafe extern "C-unwind" fn amcostestimate(
    root: *mut pg_sys::PlannerInfo,
    path: *mut pg_sys::IndexPath,
    _loop_count: f64,
    startup: *mut pg_sys::Cost,
    total: *mut pg_sys::Cost,
    selectivity: *mut pg_sys::Selectivity,
    correlation: *mut f64,
    index_pages: *mut f64,
) {
    unsafe {
        let info = &*(*path).indexinfo;
        let rel = &*info.rel;
        // Declining must still cost less than the 1e10 of enable_seqscan = off.
        let (mut cost, mut sel) = (1e9, 1.0);
        if !info.hypothetical {
            let index = pg_sys::index_open(info.indexoid, pg_sys::NoLock as i32);
            {
                let mut pages = Pages::new(index);
                let meta = Meta::read(index);
                let segments = OpenSegment::all(&mut pages, &meta);
                let docs = doc_count(&segments);
                let patterns = constant_patterns(path);
                let lookup = LOOKUP_NS * patterns.as_deref().map_or(20.0, lookup_bytes);
                let estimate = match patterns {
                    None => {
                        // Not known yet, as in joins: use the planner's guess.
                        let quals = pg_sys::get_quals_from_indexclauses((*path).indexclauses);
                        let (rel, join) = (rel.relid as i32, pg_sys::JoinType::JOIN_INNER);
                        let sel = pg_sys::clauselist_selectivity(root, quals, rel, join, std::ptr::null_mut());
                        Some((docs * sel, false))
                    }
                    Some(p) => match plan(&mut pages, &segments, &p) {
                        Plan::Run { count, exact, .. } => Some((count as f64, exact)),
                        Plan::Everything => None,
                    },
                };
                if let Some((occurrences, exact)) = estimate {
                    let rows = occurrences.min(docs);
                    let mut ns = (20_000.0 + lookup) * segments.len() as f64 + locate_ns(occurrences, &segments);
                    if !exact {
                        ns += recheck_ns(rows, occurrences, &segments);
                    }
                    // The planner does not charge a seq scan for detoasting long
                    // values. Price this scan as a fraction of what it does charge.
                    let seq_cost = rel.pages as f64 + 0.0125 * rel.tuples;
                    let pending = (meta.active.bytes + meta.sealed.bytes) as f64;
                    ns += pending * 0.5;
                    let seq_ns = recheck_ns(docs, occurrences, &segments) + pending * 2.5;
                    cost = ns * (seq_cost / seq_ns).min(1.0 / NS_PER_COST_UNIT);
                    sel = (rows / docs).clamp(0.0, 1.0);
                }
            }
            pg_sys::index_close(index, pg_sys::NoLock as i32);
        }
        *startup = cost;
        *total = cost;
        *selectivity = sel;
        *correlation = 0.0;
        *index_pages = 1.0;
    }
}
