# pg_fmindex

[![CI](https://github.com/Vinnu124/pg_fmindex/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Vinnu124/pg_fmindex/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-brightgreen)](LICENSE)

A Postgres index that makes `LIKE '%text%'` and `ILIKE '%text%'` fast.

```sql
CREATE EXTENSION pg_fmindex;
CREATE INDEX ON reviews USING fmindex (body);

SELECT * FROM reviews WHERE body ILIKE '%waste of time%';
```

## Why

A normal Postgres index (B-tree) cannot help with `LIKE '%text%'`, so Postgres reads
every row. Built-in full-text search is indexed, but it finds whole words or the
start of words, not any piece of text.

The usual answer is `pg_trgm`, an extension that ships with Postgres. It breaks text
into 3-letter pieces, finds every row that contains all the pieces of your search,
then reads those rows to see whether they really match. For phrases, common letters
or long documents, that means reading a lot of rows for nothing.

pg_fmindex looks up the whole search text at once, using a structure called an
[FM-index](https://en.wikipedia.org/wiki/FM-index), so it goes straight to the rows
that match. One index serves `LIKE`, `ILIKE` and `=`.

## How fast

50,000 movie reviews (about 1,300 characters each), median time:

| Search | Rows found | No index | pg_trgm | 4-gram index | **pg_fmindex** |
|---|---|---|---|---|---|
| `LIKE '%popcorn%'` | 208 | 109 ms | 1.4 ms | 1.3 ms | **1.5 ms** |
| `LIKE '%waste of time%'` | 675 | 108 ms | 40 ms | 3.1 ms | **2.5 ms** |
| `LIKE '%ending%'` | 5,324 | 155 ms | 45 ms | 23 ms | **15 ms** |
| `ILIKE '%popcorn%'` | 213 | 438 ms | 3.5 ms | - | **1.8 ms** |
| `ILIKE '%waste of time%'` | 691 | 442 ms | 119 ms | - | **3.1 ms** |
| `ILIKE '%ending%'` | 5,358 | 480 ms | 150 ms | - | **15 ms** |

1 million customer emails:

| Search | Rows found | No index | pg_trgm | Biscuit | **pg_fmindex** |
|---|---|---|---|---|---|
| `LIKE '%priya.sharma%'` | 162 | 68 ms | 4.1 ms | 80 ms | **0.6 ms** |
| `ILIKE '%priya.sharma%'` | 203 | 383 ms | 3.9 ms | 82 ms | **0.7 ms** |
| `LIKE '%smith42%'` | 188 | 70 ms | 0.8 ms | 115 ms | **1.1 ms** |
| `LIKE '%patel%'` | 15,382 | 68 ms | 7.5 ms | 125 ms | **16 ms** |

Whole value with `=`:

| Search | No index | B-tree | Hash index | pg_trgm | **pg_fmindex** |
|---|---|---|---|---|---|
| One email out of 1 million | 33 ms | 0.3 ms | 0.3 ms | 12 ms | **0.5 ms** |
| One full review out of 50,000 | 3.2 ms | cannot index values this long | 0.4 ms | 34 ms | **0.5 ms** |

Adding 25,000 reviews to an indexed table, 100 at a time:

| | No index | pg_trgm | 4-gram index | **pg_fmindex** |
|---|---|---|---|---|
| Rows per second | 113,000 | 4,000 | 900 | **12,200** |
| WAL written | 32 MB | 523 MB | 3,855 MB | **143 MB** |
| Index size (50,000 reviews) | | 60 MB | 177 MB | **100 MB** |

**When it helps most:** phrases, `ILIKE` on longer text, long documents, and tables
with many inserts. **When it does not:** if you only ever use `=`,
a B-tree or hash index is smaller or faster. A single rare word is about as fast with
pg_trgm, whose index is often smaller, and pg_trgm is faster for very common words
in short values. [Biscuit](https://github.com/CrystallineCore/Biscuit) is made for
fixed positions such as `a%z` or `a_c%`, and wins there.

Measured on an Apple M2 with Postgres 17, one connection, a warm cache and no
parallel query. Every result matched a scan without an index. The reviews are the
[IMDB dataset](https://ai.stanford.edu/~amaas/data/sentiment/), the emails are
generated. "-" means not supported by that test index. Biscuit was not run on the
reviews, which are far longer than it is designed for.

## How inserts work

An FM-index cannot be modified, so new rows are collected first and indexed in
batches:

1. **Insert:** the row is appended to a small pending list. Every search also
   scans that list, so new rows are found immediately.
2. **Flush:** at 2 MB (`fmindex.pending_list_limit`), the list is turned into a new
   index segment. The insert that triggers this waits about 0.1 s. Others carry on.
3. **Merge:** VACUUM combines small segments into larger ones and drops deleted
   rows. Keep autovacuum on.

Each step becomes visible in a single WAL-logged page update, so a crash leaves
either the old state or the new one.

## Install

Needs Postgres 16-19 and Rust 1.99.1 or later.

```sh
cargo install --locked cargo-pgrx --version 0.20.1
cargo pgrx init --pg16 $(which pg_config)
cargo pgrx install --release
```

For another version, for example 17, use `--pg17` in the second command and add
`--no-default-features --features pg17` to the third.

## Good to know

- **Beta.** Tested with concurrent writes, server kills and replication, but not in
  production yet.
- Speeds up `LIKE`, `ILIKE`, `=` and `IN` on `text` and `varchar` columns, one column
  per index. Other searches, such as regex (`~`), still work but do not use it.
- On SSDs, set `random_page_cost = 1.1`. With the default of 4, Postgres may skip
  the index for common words.
- Raise `maintenance_work_mem` before indexing a large table. It limits the size of a
  segment (64 MB allows 11 MB of text), and a search has to look into every segment.
- VACUUM can use more than `maintenance_work_mem` to clean up a segment that was built
  with a higher setting: about 6x the segment's text, once half of its rows are deleted.
- The index takes 0.8-1.8x the size of the text. The file can reach twice its live
  size after merges. `REINDEX` shrinks it.
- A search on a standby can fail with "conflict with recovery". Retry it.

| Function | |
|---|---|
| `fmindex_stats('index')` | segments, rows, pending rows, free pages |
| `fmindex_compact('index')` | flush and merge now, for example after a bulk load |
| `fmindex_check('index')` | verify the index |

## Development

```sh
cargo pgrx run pg16        # psql with the extension installed
cargo pgrx test pg16       # unit tests
python3 tests/e2e.py       # crash, concurrency and replication tests, after an install
```

Licensed under [Apache 2.0](LICENSE).
