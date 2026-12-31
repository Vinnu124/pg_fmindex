//! `fmindex`: a Postgres index access method for exact substring search.
//!
//! - [`fm`]: the FM-index itself, independent of Postgres
//! - [`fold`]: upper and lower case, for ILIKE
//! - [`meta`]: block 0, which lists everything else, and block allocation
//! - [`storage`]: buffers, WAL, and the pages of a segment
//! - [`insert`]: CREATE INDEX and INSERT
//! - [`pending`]: rows inserted since the last flush
//! - [`maintain`]: flush, merge and VACUUM
//! - [`scan`]: queries and cost estimates

// Postgres dictates the callback signatures, and integer types differ between versions.
#![allow(clippy::too_many_arguments, clippy::type_complexity, clippy::unnecessary_cast)]
#![allow(clippy::chunks_exact_to_as_chunks)]

mod fm;
mod fold;
mod insert;
mod maintain;
mod meta;
mod pending;
mod scan;
mod storage;

use pgrx::prelude::*;
use pgrx::{GucContext, GucFlags, GucRegistry, GucSetting, PgRelation};

::pgrx::pg_module_magic!(name, version);

pub(crate) static PENDING_LIMIT_KB: GucSetting<i32> = GucSetting::<i32>::new(2048);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_int_guc(
        c"fmindex.pending_list_limit",
        c"Size at which newly inserted rows are moved into the index proper.",
        c"Larger values make inserts cheaper and searches slower.",
        &PENDING_LIMIT_KB,
        64,
        256 * 1024,
        GucContext::Userset,
        GucFlags::UNIT_KB,
    );
}

#[unsafe(no_mangle)]
pub extern "C" fn pg_finfo_fmindex_handler() -> &'static pg_sys::Pg_finfo_record {
    const V1: pg_sys::Pg_finfo_record = pg_sys::Pg_finfo_record { api_version: 1 };
    &V1
}

#[unsafe(no_mangle)]
#[pg_guard]
pub unsafe extern "C-unwind" fn fmindex_handler(_fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum {
    let mut am = unsafe { PgBox::<pg_sys::IndexAmRoutine>::alloc_node(pg_sys::NodeTag::T_IndexAmRoutine) };
    am.amstrategies = 3; // LIKE, ILIKE and =, see sql/access_method.sql
    am.amusemaintenanceworkmem = true;
    am.amkeytype = pg_sys::InvalidOid;
    am.ambuild = Some(insert::ambuild);
    am.ambuildempty = Some(insert::ambuildempty);
    am.aminsert = Some(insert::aminsert);
    am.ambulkdelete = Some(maintain::ambulkdelete);
    am.amvacuumcleanup = Some(maintain::amvacuumcleanup);
    am.amcostestimate = Some(scan::amcostestimate);
    am.amoptions = Some(amoptions);
    am.amvalidate = Some(amvalidate);
    am.ambeginscan = Some(scan::ambeginscan);
    am.amrescan = Some(scan::amrescan);
    am.amgetbitmap = Some(scan::amgetbitmap);
    am.amendscan = Some(scan::amendscan);
    pg_sys::Datum::from(am.into_pg())
}

#[pg_guard]
unsafe extern "C-unwind" fn amoptions(_options: pg_sys::Datum, _validate: bool) -> *mut pg_sys::bytea {
    std::ptr::null_mut()
}

#[pg_guard]
unsafe extern "C-unwind" fn amvalidate(_opclass: pg_sys::Oid) -> bool {
    true
}

extension_sql_file!("../sql/access_method.sql", name = "fmindex_access_method");

/// Errors unless `rel` is an fmindex index.
fn check_is_fmindex(rel: &PgRelation) {
    let ours = unsafe { pg_sys::get_index_am_oid(c"fmindex".as_ptr(), false) };
    let class = unsafe { &*(*rel.as_ptr()).rd_rel };
    if class.relkind != pg_sys::RELKIND_INDEX as std::ffi::c_char || class.relam != ours {
        ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_WRONG_OBJECT_TYPE,
            format!("\"{}\" is not an fmindex index", rel.name())
        );
    }
}

fn check_is_owner(index: &PgRelation) {
    if !unsafe { pg_sys::object_ownercheck(pg_sys::RelationRelationId, index.oid(), pg_sys::GetUserId()) } {
        ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("must be owner of index {}", index.name())
        );
    }
}

/// Flushes pending rows and merges segments now, as VACUUM would.
#[pg_extern(volatile, strict)]
fn fmindex_compact(index: PgRelation) {
    check_is_fmindex(&index);
    unsafe {
        if pg_sys::RecoveryInProgress() {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_READ_ONLY_SQL_TRANSACTION,
                "cannot compact an index during recovery"
            );
        }
        check_is_owner(&index);
        pg_sys::LockRelationOid(index.oid(), pg_sys::RowExclusiveLock as i32);
        maintain::compact(index.as_ptr());
    }
}

/// Verifies the structure of the index and that every row in it can be read
/// back. Returns the number of blocks that only REINDEX can recover.
#[pg_extern(volatile, strict)]
fn fmindex_check(index: PgRelation) -> i64 {
    check_is_fmindex(&index);
    check_is_owner(&index);
    unsafe { maintain::check(index.as_ptr()) as i64 }
}

/// What the index currently consists of.
#[pg_extern(volatile, strict)]
fn fmindex_stats(
    index: PgRelation,
) -> TableIterator<
    'static,
    (
        name!(segments, i32),
        name!(rows, i64),
        name!(dead_rows, i64),
        name!(text_bytes, i64),
        name!(pending_rows, i64),
        name!(pending_bytes, i64),
        name!(free_pages, i64),
    ),
> {
    check_is_fmindex(&index);
    check_is_owner(&index);
    let m = unsafe { meta::Meta::read(index.as_ptr()) };
    let segments = unsafe { m.segments(index.as_ptr()) };
    let sum = |f: fn(&meta::SegmentRef) -> u32| segments.iter().map(|s| f(s) as i64).sum::<i64>();
    TableIterator::once((
        segments.len() as i32,
        sum(|s| s.docs - s.dead),
        sum(|s| s.dead),
        sum(|s| s.text),
        (m.active.docs + m.sealed.docs) as i64,
        (m.active.bytes + m.sealed.bytes) as i64,
        m.free_pages() as i64,
    ))
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    // `cargo pgrx test`. Concurrency, crashes and VACUUM need several sessions and
    // are covered by tests/e2e.py.

    use pgrx::prelude::*;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn int(sql: &str) -> i64 {
        Spi::get_one::<i64>(sql).unwrap().unwrap()
    }

    /// Index and sequential scan must return the same rows.
    fn same(pattern: &str) -> i64 {
        let q = format!(
            "SELECT (coalesce(sum(hashint4(id)), 0) + count(*) * 1000003)::bigint FROM t WHERE s LIKE '{pattern}'"
        );
        run("SET LOCAL enable_seqscan = on; SET LOCAL enable_bitmapscan = off");
        let want = int(&q);
        run("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = on");
        assert_eq!(int(&q), want, "pattern {pattern}");
        int(&format!("SELECT count(*) FROM t WHERE s LIKE '{pattern}'"))
    }

    fn setup(rows: u32) {
        run("CREATE TABLE t (id serial, s text)");
        run(&format!("INSERT INTO t (s) SELECT md5(g::text) FROM generate_series(1, {rows}) g"));
        run("CREATE INDEX t_idx ON t USING fmindex (s)");
    }

    const PATTERNS: [&str; 9] = ["%abc%", "abc%", "%abc", "a%f", "%a_c%", "%", "", "%zz%", "%0%1%2%"];

    #[pg_test]
    fn finds_rows_built_and_inserted() {
        setup(500);
        PATTERNS.iter().for_each(|p| _ = same(p));
        run("INSERT INTO t (s) VALUES ('needle in new row'), (NULL), (''), ('100% new_row')");
        assert_eq!(same("%needle%"), 1);
        assert_eq!(same(r"100\%%"), 1);
        assert_eq!(same("%new\\_row"), 1);
        PATTERNS.iter().for_each(|p| _ = same(p));
    }

    #[pg_test]
    fn flushes_and_merges() {
        run("SET LOCAL fmindex.pending_list_limit = '64kB'");
        setup(0);
        for batch in 0..12 {
            run(&format!("INSERT INTO t (s) SELECT md5(g::text) || '-{batch}-' FROM generate_series(1, 1500) g"));
            same(&format!("%f-{batch}-%"));
        }
        assert!(int("SELECT segments::bigint FROM fmindex_stats('t_idx')") > 4);
        run("SELECT fmindex_compact('t_idx')");
        assert!(int("SELECT segments::bigint FROM fmindex_stats('t_idx')") < 4);
        assert_eq!(int("SELECT rows + pending_rows FROM fmindex_stats('t_idx')"), 18000);
        PATTERNS.iter().for_each(|p| _ = same(p));
        run("SELECT fmindex_check('t_idx')");
    }

    #[pg_test]
    fn long_values_span_pages() {
        setup(10);
        run(
            "INSERT INTO t (s) SELECT repeat('x', n) || 'needle' || repeat('y', n) FROM unnest(ARRAY[8090, 8120, 8121, 50000]) n",
        );
        assert_eq!(same("%xneedley%"), 4);
        run("SELECT fmindex_compact('t_idx')");
        assert_eq!(same("%xneedley%"), 4);
    }

    #[pg_test]
    fn equality_matches_whole_values() {
        setup(300);
        run(r"INSERT INTO t (s) VALUES ('100%'), ('100%'), ('100% sure'), ('a_b'), ('axb'), ('a\b'), (''), (NULL)");
        run("SET LOCAL enable_seqscan = off");
        for _ in 0..2 {
            let count = |v: &str| int(&format!("SELECT count(*) FROM t WHERE s = '{v}'"));
            assert_eq!(
                [count("100%"), count("a_b"), count(r"a\b"), count(""), count("a"), count("A_b")],
                [2, 1, 1, 1, 0, 0]
            );
            assert_eq!(int("SELECT count(*) FROM t WHERE s = md5('7')"), 1);
            assert_eq!(int("SELECT count(*) FROM t WHERE s IN ('a_b', 'axb', 'nope')"), 2);
            run("SELECT fmindex_compact('t_idx')");
        }
    }

    #[pg_test]
    fn ilike_ignores_case() {
        setup(300);
        run("UPDATE t SET s = upper(s) WHERE id % 2 = 0");
        run("INSERT INTO t (s) VALUES ('Hello World'), ('HELLO'), ('héLLo'), ('hallo')");
        for compacted in [false, true] {
            let count = |p: &str| {
                run("SET LOCAL enable_seqscan = off");
                int(&format!("SELECT count(*) FROM t WHERE s ILIKE '{p}'"))
            };
            assert_eq!([count("%hello%"), count("HELLO"), count("h_llo%"), count("%W%")], [2, 1, 4, 1]);
            run("SET LOCAL enable_seqscan = on; SET LOCAL enable_bitmapscan = off");
            let want = int("SELECT count(*) FROM t WHERE s ILIKE '%AbC%'");
            run("SET LOCAL enable_bitmapscan = on");
            assert_eq!(count("%AbC%"), want);
            if !compacted {
                run("SELECT fmindex_compact('t_idx')");
            }
        }
    }

    #[pg_test(error = "must be owner of index t_idx")]
    fn stats_are_for_the_owner() {
        setup(1);
        run("CREATE ROLE fmindex_eve; SET LOCAL ROLE fmindex_eve");
        run("SELECT * FROM fmindex_stats('t_idx')");
    }

    #[pg_test(error = "must be owner of index t_idx")]
    fn check_is_for_the_owner() {
        setup(1);
        run("CREATE ROLE fmindex_eve; SET LOCAL ROLE fmindex_eve");
        run("SELECT fmindex_check('t_idx')");
    }

    #[pg_test]
    fn plans_do_not_reveal_hidden_rows() {
        setup(5000);
        run("INSERT INTO t (s) SELECT 'secret' FROM generate_series(1, 20)");
        run("SELECT fmindex_compact('t_idx')");
        run("CREATE ROLE fmindex_eve; GRANT SELECT ON t TO fmindex_eve");
        let plan = |value: &str| {
            run("SET LOCAL enable_seqscan = off; SET LOCAL ROLE fmindex_eve");
            let q = format!("EXPLAIN (FORMAT JSON) SELECT * FROM t WHERE s = '{value}'");
            let plan = Spi::get_one::<pgrx::Json>(&q).unwrap().unwrap().0.to_string();
            run("RESET ROLE");
            assert!(plan.contains("t_idx"), "{plan}");
            plan.replace(value, "")
        };
        assert_ne!(plan("secret"), plan("absent"));
        run("ALTER TABLE t ENABLE ROW LEVEL SECURITY; CREATE POLICY mine ON t USING (id <= 5000)");
        assert_eq!(plan("secret"), plan("absent"));
    }

    #[pg_test(error = "\"t\" is not an fmindex index")]
    fn stats_rejects_tables() {
        setup(1);
        run("SELECT * FROM fmindex_stats('t')");
    }
}

/// Required by `cargo pgrx test`.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}
