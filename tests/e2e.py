"""Crash, concurrency and replication tests. Every index result must equal a sequential scan's.

    cargo pgrx install --release && python3 tests/e2e.py [basic|crash|inserts|limits|stress|standby]

Starts temporary Postgres servers with the binaries of $PG_CONFIG (default: pg_config
on the PATH) and removes them afterwards. Needs `pip install 'psycopg[binary]'`.
"""
import os
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

import psycopg

PG_CONFIG = os.environ.get("PG_CONFIG", "pg_config")
BIN = subprocess.run([PG_CONFIG, "--bindir"], check=True, capture_output=True, text=True).stdout.strip()
rng = random.Random(7)
checks = 0


def run(program, *args):
    subprocess.run([f"{BIN}/{program}", *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class Server:
    """A temporary cluster on a free port."""

    def __init__(self, parent, name, copy_of=None):
        self.data = f"{parent}/{name}"
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        if copy_of:
            run("pg_basebackup", "-h", "127.0.0.1", "-p", str(copy_of.port), "-U", "postgres", "-D", self.data, "-R", "-c", "fast")
        else:
            run("initdb", "-D", self.data, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C")
        with open(f"{self.data}/postgresql.conf", "a") as f:
            f.write(f"port={self.port}\nlisten_addresses='127.0.0.1'\nunix_socket_directories=''\nshared_buffers=256MB\n"
                    "maintenance_work_mem=512MB\nmax_wal_size=4GB\nautovacuum=off\njit=off\nmax_parallel_workers_per_gather=0\n")
        self.start()

    def start(self):
        for _ in range(20):
            try:
                return run("pg_ctl", "-D", self.data, "-l", f"{self.data}.log", "-w", "start")
            except subprocess.CalledProcessError:
                time.sleep(0.5)  # processes of the killed server may still be exiting
        raise SystemExit(open(f"{self.data}.log").read()[-2000:])

    def kill(self):
        """kill -9, like a crash."""
        pid = int(open(f"{self.data}/postmaster.pid").readline())
        children = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
        for p in [pid, *map(int, children)]:
            try:
                os.kill(p, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def stop(self):
        """Unlike kill, frees the shared memory, of which macOS allows only 32 pieces."""
        subprocess.run([f"{BIN}/pg_ctl", "-D", self.data, "-m", "immediate", "-w", "stop"], capture_output=True)

    def connect(self):
        for _ in range(120):
            try:
                return psycopg.connect(host="127.0.0.1", port=self.port, user="postgres", dbname="postgres",
                                       autocommit=True, prepare_threshold=None, connect_timeout=3)
            except psycopg.OperationalError:
                time.sleep(0.5)
        raise SystemExit("server did not come back")


def connect():
    return primary.connect()


def lit(s):
    return "'" + s.replace("'", "''") + "'"


def check(c, table, where):
    """Index result == seq scan result, and the index was really used."""
    global checks
    q = f"SELECT id FROM {table} WHERE {where} ORDER BY id"
    c.execute("SET enable_seqscan=on; SET enable_bitmapscan=off; SET enable_indexscan=off")
    want = c.execute(q).fetchall()
    c.execute("SET enable_seqscan=off; SET enable_bitmapscan=on")
    plan = str(c.execute("EXPLAIN " + q).fetchall())
    assert "Bitmap Index Scan" in plan, (where, plan)
    got = c.execute(q).fetchall()
    assert got == want, (table, where, len(got), len(want))
    checks += 1
    return len(want)


def random_pattern(rows, alphabet):
    s = rng.choice(rows) or ""
    a = rng.randrange(len(s) + 1)
    p = list(s[a:a + rng.randrange(1, 9)])
    if rng.random() < 0.2:
        p.append(rng.choice(alphabet))
    p = ["\\" + ch if ch in "%_\\" else ch for ch in p]
    for _ in range(rng.randrange(3)):
        p.insert(rng.randrange(len(p) + 1), rng.choice("%%_"))
    return rng.choice(["", "%", "%"]) + "".join(p) + rng.choice(["", "%", "%"])


def corpus(c, name, alphabet, n, maxlen, k):
    rows = ["".join(rng.choices(alphabet, k=rng.randrange(maxlen))) for _ in range(n)]
    c.execute(f"DROP TABLE IF EXISTS {name}; CREATE TABLE {name}(id int, s text)")
    with c.cursor().copy(f"COPY {name} FROM STDIN") as cp:
        for i, s in enumerate(rows):
            cp.write_row((i, None if i % 50 == 0 else s))
    c.execute(f"CREATE INDEX {name}_idx ON {name} USING fmindex (s); ANALYZE {name}")
    hits = [check(c, name, f"s LIKE {lit(random_pattern(rows, alphabet))}") for _ in range(k)]
    print(f"ok {name}: {k} random patterns, {sum(h > 0 for h in hits)} with matches", flush=True)
    return rows


def fails(c, sql, text):
    try:
        c.execute(sql)
    except psycopg.Error as e:
        assert text in str(e), e
        return
    raise AssertionError(f"should fail: {sql}")


def basic(crash):
    c = connect()
    c.execute("DROP TABLE IF EXISTS t_empty, t_unlogged, t_big")
    rows = corpus(c, "t_ascii", "abcAB %_\\'", 5000, 40, 400)
    corpus(c, "t_utf8", "aé中😀ß%", 4000, 30, 300)
    corpus(c, "t_long", "ACGT", 400, 20000, 100)
    c.execute("SET maintenance_work_mem='1MB'")
    corpus(c, "t_segments", "abcdefgh", 20000, 200, 200)  # ~12 segments
    c.execute("RESET maintenance_work_mem")
    corpus(c, "t_one", "a", 300, 50, 60)

    for w in ["s LIKE ''", "s LIKE '%'", "s LIKE '%%'", "s LIKE '_'", "s LIKE '%ab%' AND s LIKE '%ba%'",
              "s LIKE '%a%' AND s LIKE 'b%' AND id < 900", "s LIKE '%ab%' OR s LIKE 'B%'"]:
        check(c, "t_ascii", w)
    assert c.execute("SELECT count(*) FROM t_ascii WHERE s LIKE NULL").fetchone()[0] == 0
    c.execute("CREATE TABLE IF NOT EXISTS t_empty(id int, s text); CREATE INDEX ON t_empty USING fmindex (s)")
    check(c, "t_empty", "s LIKE '%a%'")
    c.execute("SET plan_cache_mode=force_generic_plan; PREPARE p(text) AS SELECT count(*) FROM t_ascii WHERE s LIKE $1")
    want = sum("ab" in s for i, s in enumerate(rows) if i % 50)
    assert c.execute("EXECUTE p('%ab%')").fetchone()[0] == want
    print("ok edge cases, NULLs, multiple conditions, prepared statements", flush=True)

    for table, values in (("t_ascii", rows), ("t_utf8", None)):
        values = values or [r[0] for r in c.execute(f"SELECT s FROM {table} WHERE s IS NOT NULL").fetchall()]
        for v in rng.sample(values, 150):
            check(c, table, f"s = {lit(v)}")
            check(c, table, f"s = {lit(v[1:])}")
        check(c, table, f"s IN ({', '.join(map(lit, values[:20]))})")
    c.execute("SET enable_seqscan=off; SET enable_hashjoin=off; SET enable_mergejoin=off; SET enable_material=off; SET enable_memoize=off")
    join = "SELECT count(*) FROM (SELECT s FROM t_utf8 WHERE id < 200) a JOIN t_ascii b ON a.s = b.s"
    got = c.execute(join).fetchone()
    c.execute("RESET ALL")
    assert got == c.execute(join).fetchone()
    print("ok equality, IN, joins", flush=True)

    c.execute("DELETE FROM t_ascii WHERE id % 3 = 0")
    check(c, "t_ascii", "s LIKE '%ab%'")
    c.execute("VACUUM t_ascii")
    c.execute("INSERT INTO t_ascii SELECT -g, NULL FROM generate_series(1, 1500) g")  # reuses freed row slots
    for _ in range(100):
        check(c, "t_ascii", f"s LIKE {lit(random_pattern(rows, 'abAB'))}")
    print("ok DELETE + VACUUM + slot reuse", flush=True)

    # ILIKE depends on the collation: Turkish i, Lithuanian accents, Greek sigma, Kelvin sign.
    letters = "abkisABKIS" * 3 + "éÉσςΣıİKſǰÌ\u0307\u0301ß%_"
    rows = ["".join(rng.choices(letters, k=rng.randrange(12))) for _ in range(6000)]
    collations = c.execute("""SELECT quote_ident(collname) FROM pg_collation WHERE collname IN ('C', 'en-x-icu', 'tr-x-icu', 'lt-x-icu',
        'el-x-icu', 'en_US.UTF-8', 'tr_TR.UTF-8', 'en_US.utf8', 'tr_TR.utf8', 'C.utf8', 'pg_c_utf8') AND collencoding IN (-1, 6)""").fetchall()
    for coll, in collations:
        c.execute(f"DROP TABLE IF EXISTS t_ci; CREATE TABLE t_ci(id int, s text COLLATE {coll}); CREATE INDEX ON t_ci USING fmindex (s)")
        with c.cursor().copy("COPY t_ci FROM STDIN") as cp:
            for r in enumerate(rows[:5500]):
                cp.write_row(r)
        c.execute("VACUUM ANALYZE t_ci")
        with c.cursor() as cur:  # these stay in the pending list
            cur.executemany("INSERT INTO t_ci VALUES (%s, %s)", list(enumerate(rows))[5500:])
        hits = sum(check(c, "t_ci", f"s ILIKE {lit(random_pattern(rows, letters))}") > 0 for _ in range(250))
        check(c, "t_ci", "s ILIKE '%ab%' AND s LIKE '%K%'")
        print(f"ok ILIKE, collation {coll}: 250 random patterns, {hits} with matches", flush=True)

    c.execute("REINDEX INDEX t_ascii_idx")
    check(c, "t_ascii", "s LIKE '%ba%'")
    c.execute("CREATE INDEX CONCURRENTLY t_cic ON t_utf8 USING fmindex (s)")
    c.execute("DROP INDEX t_utf8_idx")
    check(c, "t_utf8", "s LIKE '%中a%'")
    print("ok REINDEX, CREATE INDEX CONCURRENTLY", flush=True)

    if crash:
        c.execute("CHECKPOINT; CREATE INDEX t_crash ON t_long USING fmindex (s); DROP INDEX t_long_idx")
        c.execute("DELETE FROM t_segments WHERE id % 2 = 0")
        c.execute("VACUUM t_segments")
        c.execute("CREATE UNLOGGED TABLE t_unlogged AS SELECT * FROM t_long; "
                  "CREATE INDEX ON t_unlogged USING fmindex (s)")
        c = restart()
        for _ in range(40):
            check(c, "t_long", f"s LIKE '%{''.join(rng.choices('ACGT', k=rng.randrange(1, 10)))}%'")
            check(c, "t_segments", f"s LIKE '%{''.join(rng.choices('abcdefgh', k=3))}%'")
        check(c, "t_unlogged", "s LIKE '%A%'")
        print("ok crash recovery (server killed, WAL replayed), unlogged tables", flush=True)

    c.execute("CREATE TABLE IF NOT EXISTS t_big AS SELECT g id, repeat(md5(g::text), 300) s FROM generate_series(1, 20000) g")
    c.execute("SET statement_timeout='300ms'")
    t = time.time()
    fails(c, "CREATE INDEX ON t_big USING fmindex (s)", "statement timeout")
    print(f"ok CREATE INDEX cancelled by statement_timeout=300ms after {(time.time() - t) * 1000:.0f} ms", flush=True)
    c.execute("RESET statement_timeout; DROP TABLE t_big")

def restart():
    primary.kill()
    primary.start()
    return connect()


def words(n):
    return " ".join(rng.choice(["alpha", "beta", "gamma", "del_ta", "0%", "zé"]) + str(rng.randrange(50)) for _ in range(n))


def inserts():
    """Random single-session writes; every state must match a sequential scan."""
    c = connect()
    c.execute("DROP TABLE IF EXISTS t_ins, t_many; CREATE TABLE t_ins(id serial, s text); CREATE INDEX t_ins_idx ON t_ins USING fmindex (s)")
    c.execute("SET fmindex.pending_list_limit='64kB'")
    seen = []
    for step in range(150):
        rows = [words(rng.choice([0, 1, 5, 20, 20, 3000 if step % 10 == 0 else 3])) for _ in range(rng.randrange(1, 200))]
        with c.cursor() as cur:
            cur.executemany("INSERT INTO t_ins(s) VALUES (%s)", [(r,) for r in rows] + [(None,)])
        seen = rng.sample(seen + rows, min(100, len(seen) + len(rows)))
        k = rng.randrange(1, 40)
        c.execute(f"UPDATE t_ins SET s = s || 'upd{step}' WHERE id % 97 = {k}")
        c.execute(f"DELETE FROM t_ins WHERE id % 89 = {k}")
        c.execute(f"BEGIN; INSERT INTO t_ins(s) VALUES ('rolled back {step}'); ROLLBACK")
        if step % 7 == 0:
            c.execute("VACUUM t_ins")
        for _ in range(3):
            check(c, "t_ins", f"s LIKE {lit(random_pattern(seen, 'abg0%_'))}")
        assert check(c, "t_ins", f"s LIKE '%upd{step}'") > 0 or step < 3
    c.execute("SELECT fmindex_check('t_ins_idx')")
    # Without VACUUM, an insert must eventually merge by itself.
    c.execute("CREATE TABLE t_many(id serial, s text); CREATE INDEX t_many_idx ON t_many USING fmindex (s)")
    most = merges = last = 0
    for _ in range(150):
        c.execute("INSERT INTO t_many(s) SELECT md5(random()::text) FROM generate_series(1, 1600)")
        n = c.execute("SELECT segments FROM fmindex_stats('t_many_idx')").fetchone()[0]
        most, merges, last = max(most, n), merges + (n < last), n
    assert merges and most <= 64, (merges, most)
    for _ in range(20):
        check(c, "t_many", f"s LIKE '%{''.join(rng.choices('0123456789abcdef', k=3))}%'")
    c.execute("SELECT fmindex_check('t_many_idx')")
    print(f"ok inserts merged segments {merges} times without VACUUM, at most {most} segments", flush=True)
    print("ok inserts:", c.execute("SELECT * FROM fmindex_stats('t_ins_idx')").fetchone(), flush=True)


def run_each(c, *statements):
    """VACUUM cannot share a call with other statements."""
    for s in statements:
        c.execute(s)


def limits():
    """Little maintenance_work_mem, few buffers for temporary tables, and large segments full of deleted rows."""
    c = connect()
    text = "(SELECT string_agg(md5(g::text || i), ' ') FROM generate_series(1, 30) i)"

    def stats(index):
        return c.execute(f"SELECT segments, rows, dead_rows, text_bytes FROM fmindex_stats('{index}')").fetchone()

    def compare(table):
        for _ in range(15):
            check(c, table, f"s LIKE '%{''.join(rng.choices('0123456789abcdef', k=4))}%'")

    # More segments than fit in the metapage.
    c.execute("SET maintenance_work_mem='1MB'")
    c.execute(f"CREATE TABLE t_built AS SELECT g id, {text} s FROM generate_series(1, 60000) g; "
              "CREATE INDEX t_built_idx ON t_built USING fmindex (s)")
    c.execute("CREATE TABLE t_grown(id int, s text); CREATE INDEX t_grown_idx ON t_grown USING fmindex (s); "
              "SET fmindex.pending_list_limit='64kB'")
    c.execute(f"INSERT INTO t_grown SELECT g, {text} FROM generate_series(1, 25000) g")
    for table in ("t_built", "t_grown"):
        before = stats(f"{table}_idx")[0]
        assert before > 300, before
        compare(table)
        run_each(c, f"DELETE FROM {table} WHERE id % 10 = 0", f"VACUUM {table}", f"INSERT INTO {table} SELECT -id, s FROM {table} WHERE id % 50 = 1")
        compare(table)
    c = restart()
    for table in ("t_built", "t_grown"):
        compare(table)
        leaked = c.execute(f"SELECT fmindex_check('{table}_idx')").fetchone()[0]
        many = stats(f"{table}_idx")[0]
        run_each(c, "SET maintenance_work_mem='1GB'", f"VACUUM {table}")
        few = stats(f"{table}_idx")[0]
        assert few <= 8, few
        compare(table)
        print(f"ok {table}: {many} segments, {leaked} blocks leaked, {few} segments after VACUUM with more memory", flush=True)

    c = connect()  # temp_buffers can only be set before the first temporary table
    c.execute(f"SET temp_buffers='800kB'; CREATE TEMP TABLE t_temp AS SELECT g id, {text} s FROM generate_series(1, 10000) g; "
              "CREATE INDEX ON t_temp USING fmindex (s)")
    check(c, "t_temp", "s LIKE '%ab%'")
    compare("t_temp")
    run_each(c, "INSERT INTO t_temp SELECT -id, s FROM t_temp", "DELETE FROM t_temp WHERE id % 3 = 0", "VACUUM t_temp")
    compare("t_temp")
    print("ok temporary table larger than temp_buffers", flush=True)

    c.execute(f"CREATE TABLE t_dead AS SELECT g id, {text} s FROM generate_series(1, 20000) g; "
              "CREATE INDEX t_dead_idx ON t_dead USING fmindex (s); SET maintenance_work_mem='1MB'")
    run_each(c, "DELETE FROM t_dead WHERE id % 5 < 2", "VACUUM t_dead")
    assert stats("t_dead_idx")[2] == 8000  # not worth going over maintenance_work_mem yet
    run_each(c, "DELETE FROM t_dead WHERE id % 5 < 4", "VACUUM t_dead")
    segments, rows, dead, size = stats("t_dead_idx")
    assert (segments, rows, dead) == (1, 4000, 0) and size < 5_000_000, stats("t_dead_idx")
    compare("t_dead")
    run_each(c, "DELETE FROM t_dead", "VACUUM t_dead")
    assert stats("t_dead_idx") == (0, 0, 0, 0), stats("t_dead_idx")
    print("ok deleted text leaves segments larger than maintenance_work_mem", flush=True)


def loop(stop, errors, fn, *args):
    try:
        conn = connect()
        n = 0
        while not stop.is_set():
            fn(conn, n, *args)
            n += 1
        counts[fn.__name__] = counts.get(fn.__name__, 0) + n
    except psycopg.OperationalError as e:
        if not stop.is_set():
            errors.append(e)
    except Exception as e:
        errors.append(e)
        stop.set()


counts = {}


def writer(c, n, who):
    r = random.Random((who, n, time.time_ns()).__hash__())
    if n == 0:
        c.execute("SET fmindex.pending_list_limit='128kB'")
    with c.transaction(force_rollback=r.random() < 0.1):
        c.execute("INSERT INTO t_str(s) SELECT md5(random()::text) || '-w' || %s || '-' || repeat(md5(g::text), %s) "
                  "FROM generate_series(1, %s) g", (who, r.choice([0, 1, 3]), r.randrange(1, 60)))
        lo = r.randrange(1 << 30)
        c.execute("UPDATE t_str SET s = s || '-u' WHERE id IN (SELECT id FROM t_str WHERE id %% 1000 = %s "
                  "FOR UPDATE SKIP LOCKED)", (lo % 1000,))
        c.execute("DELETE FROM t_str WHERE id IN (SELECT id FROM t_str WHERE id %% 300 = %s FOR UPDATE SKIP LOCKED)", (lo % 300,))


def reader(c, n, table="t_str"):
    """Both plans in one snapshot must agree."""
    hexes = "".join(random.choices("0123456789abcdef", k=random.choice([2, 3, 4])))
    pat = random.choice([f"%{hexes}%", f"{hexes}%", f"%{hexes}-u", f"%{hexes[:2]}%-w1-%", "%-u"])
    q = f"SELECT count(*), sum(hashtext(s)::bigint) FROM {table} WHERE s LIKE '{pat}'"
    with c.transaction():
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        c.execute("SET LOCAL enable_seqscan=off")
        got = c.execute(q).fetchone()
        c.execute("SET LOCAL enable_seqscan=on; SET LOCAL enable_bitmapscan=off")
        want = c.execute(q).fetchone()
    assert got == want, (pat, got, want)


def vacuumer(c, n):
    c.execute("VACUUM t_str")
    time.sleep(0.2)


def compacter(c, n):
    c.execute("SELECT fmindex_compact('t_str_idx')")
    c.execute("SELECT fmindex_check('t_str_idx')")
    time.sleep(0.5)


def run_load(seconds, extra=()):
    stop, errors = threading.Event(), []
    jobs = [(writer, i) for i in range(3)] + [(reader,), (reader,), (vacuumer,), (compacter,), *extra]
    threads = [threading.Thread(target=loop, args=(stop, errors, *j)) for j in jobs]
    [t.start() for t in threads]
    stop.wait(seconds)
    return stop, errors, threads


def setup_stress():
    c = connect()
    c.execute("DROP TABLE IF EXISTS t_str; CREATE TABLE t_str(id serial, s text); "
              "INSERT INTO t_str(s) SELECT md5(g::text) FROM generate_series(1, 5000) g; CREATE INDEX t_str_idx ON t_str USING fmindex (s)")
    return c


def stress():
    """Concurrent readers, writers, VACUUM and merges; the server is killed in the middle, repeatedly."""
    c = setup_stress()
    stop, errors, threads = run_load(20)
    stop.set()
    [t.join() for t in threads]
    assert not errors, errors
    print("ok concurrent load:", counts, c.execute("SELECT * FROM fmindex_stats('t_str_idx')").fetchone(), flush=True)
    for i in range(6):
        stop, errors, threads = run_load(rng.uniform(1.5, 4))
        stop.set()  # connection errors are expected from here on
        c = restart()
        [t.join() for t in threads]
        assert not errors, errors
        leaked = c.execute("SELECT fmindex_check('t_str_idx')").fetchone()[0]
        for _ in range(15):
            check(c, "t_str", f"s LIKE '%{''.join(rng.choices('0123456789abcdef', k=3))}%'")
        print(f"ok crash {i + 1} under load, {leaked} blocks leaked", flush=True)


def standby(tmp):
    """A streaming standby answers correctly, or reports a conflict, while the primary is busy."""
    global checks
    c = setup_stress()
    replica = Server(tmp, "standby", copy_of=primary)
    try:
        r = replica.connect()
        stop, errors, threads = run_load(1)
        compared = conflicts = 0
        end = time.time() + 20
        while time.time() < end and not errors:
            try:
                reader(r, 0)
                compared += 1
            except psycopg.Error as e:
                assert "conflict with recovery" in str(e), e
                conflicts += 1
                if r.closed:
                    r = replica.connect()
        stop.set()
        [t.join() for t in threads]
        assert not errors, errors
        assert compared > 50, compared
        lsn = c.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
        for _ in range(150):
            if r.execute(f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'").fetchone()[0]:
                break
            time.sleep(0.2)
        else:
            raise AssertionError("standby did not catch up")
        r.execute("SELECT pg_promote()")
        r.execute("SELECT fmindex_check('t_str_idx')")
        r.execute("INSERT INTO t_str(s) SELECT 'promoted' || g FROM generate_series(1, 20000) g")
        assert check(r, "t_str", "s LIKE 'promoted%'") == 20000
        r.execute("SELECT fmindex_check('t_str_idx')")
        checks += compared
        print(f"ok standby: {compared} comparisons, {conflicts} recovery conflicts, then promoted and written to", flush=True)
    finally:
        replica.stop()


PARTS = {"basic": lambda tmp: basic(False), "crash": lambda tmp: basic(True), "inserts": lambda tmp: inserts(),
         "limits": lambda tmp: limits(), "stress": lambda tmp: stress(), "standby": standby}
for part in sys.argv[1:] or ["crash", "inserts", "limits", "stress", "standby"]:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        primary = Server(tmp, "primary")
        try:
            connect().execute("CREATE EXTENSION pg_fmindex")
            PARTS[part](tmp)
            log = open(f"{primary.data}.log").read()
            assert not any(w in log for w in ("PANIC", "REINDEX the index", "terminated by signal")), log[-3000:]
        finally:
            primary.stop()
    print(f"ok {part}", flush=True)
print(f"ALL OK: {checks} index-vs-seqscan comparisons")
