# Changelog

Each release has a section named after its version. The release workflow copies it into
the release notes.

## 0.1.0

First public release (beta).

- Index for `LIKE`, `ILIKE`, `=` and `IN` on `text` and `varchar` columns
- Inserts, updates, deletes and VACUUM, with crash recovery and streaming replication
- `fmindex_stats`, `fmindex_compact` and `fmindex_check` for the owner of an index
- Postgres 16, 17, 18 and 19
