"""One-time move from the catch-all tables to clean monthly ones."""
from __future__ import annotations

import json
import logging
from datetime import date

from . import db, raw
from .config import Config
from .tables import Table

log = logging.getLogger("iot_archiver")
AHEAD = 3
MARGIN_PAGES = 256
CHUNK_PAGES = 32768      # 256 MB of telemetry_can at a time


def _copy(conn, t: Table, src: str, dst: str, where: str):
    """Merge the matching rows into the clean table. Safe to repeat."""
    return conn.execute(f"""
        WITH g AS MATERIALIZED ({t.dedup_sql(src, where)}),
        ins AS (INSERT INTO {dst} AS t ({t.cols}) SELECT {t.cols} FROM g {t.merge_on_conflict()})
        SELECT coalesce(sum(_n), 0)::bigint, count(*), count(*) FILTER (WHERE _conflict) FROM g""").fetchone()


def _leaf_blocks(conn, t: Table, parent: str | None = None) -> dict[str, int]:
    """Current length, in pages, of each original partition."""
    return dict(conn.execute("""SELECT c.relname, pg_relation_size(c.oid) / current_setting('block_size')::int
                                FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                                WHERE i.inhparent = to_regclass(%s)""", (parent or f"public.{t.name}",)).fetchall())


def build(conn, t: Table, live_only: date | None = None) -> None:
    """Create the clean table and its months next to the live one. Live data is untouched.

    live_only: leave out months before this one; `backlog` archives them after the swap.
    """
    if db.cutover_at(conn, t):
        raise RuntimeError("the swap is already done")
    clean = f"{t.name}_clean"
    with conn.transaction():
        if not db.exists(conn, f"public.{clean}"):
            conn.execute(f"CREATE TABLE public.{clean} (LIKE public.{t.name} INCLUDING DEFAULTS) PARTITION BY RANGE (time)")
            conn.execute(f"CREATE UNIQUE INDEX {clean}_reading ON public.{clean} (vehicleno, time DESC)")
            conn.execute(f"CREATE TABLE public.{db.default_name(t)} PARTITION OF public.{clean} DEFAULT")
    now = db.db_month(conn)
    m = min(raw.legacy_months(conn, t) + [now])
    if live_only and not db.live_from(conn, t):
        if conn.execute("SELECT 1 FROM iot_archive.settings WHERE key = %s", (f"copied_to:{t.name}",)).fetchone():
            raise RuntimeError(f"{t.name}: the copy has already started without --live-only")
        db.set_setting(conn, f"live_from:{t.name}", db.label(live_only))
    db.set_setting(conn, f"legacy_first:{t.name}", db.label(m))
    m = max(m, db.live_from(conn, t) or m)
    while m <= db.month_add(now, AHEAD):
        db.ensure_month(conn, t, m, clean)
        m = db.month_add(m, 1)


def copy(conn, t: Table) -> None:
    src, dst = f"public.{t.name}", f"public.{t.name}_clean"
    if not db.get_setting(conn, f"copied_to:{t.name}"):
        # New rows go on the end, so the catch-up only has to read from here on.
        db.set_setting(conn, f"copied_to:{t.name}", json.dumps(_leaf_blocks(conn, t)))
        db.set_setting(conn, f"copy_started:{t.name}", str(conn.execute("SELECT now()").fetchone()[0]))
    first = db.live_from(conn, t)
    if t.name == "telemetry_can":
        _copy_in_chunks(conn, t, dst, first)
        conn.execute(f"ANALYZE {dst}")
        return
    done = {r[0] for r in conn.execute("SELECT month FROM iot_archive.copy_progress WHERE table_name = %s", (t.name,))}
    for m in raw.legacy_months(conn, t):
        if m in done or (first and m < first):
            continue
        db.wait_for_space(conn)
        with conn.transaction():
            r = copy_month(conn, t, src, dst, m)
            conn.execute("INSERT INTO iot_archive.copy_progress VALUES (%s,%s,%s,%s,%s, transaction_timestamp())",
                         (t.name, m, *r))
    conn.execute(f"ANALYZE {dst}")


def copy_month(conn, t: Table, src: str, dst: str, m: date):
    r = _copy(conn, t, src, dst, db.in_month(m))
    log.info("%s %s copied: %d rows -> %d readings (%d merged from differing copies)", t.name, db.label(m), *r)
    return r


def copy_month_in_chunks(conn, t: Table, src: str, dst: str, m: date) -> None:
    """copy_month for payload tables: sorting a whole month would fill the disk with temporary files.

    Safe to repeat from the start after a stop.
    """
    rows = 0
    for leaf, blocks in _leaf_blocks(conn, t, src).items():
        for a in range(0, blocks, CHUNK_PAGES):
            db.wait_for_space(conn)
            b = min(a + CHUNK_PAGES, blocks)
            rows += _copy(conn, t, f"public.{leaf}", dst,
                          f"ctid >= '({a},0)'::tid AND ctid < '({b},0)'::tid AND {db.in_month(m)}")[0]
    log.info("%s %s copied in chunks: %d rows", t.name, db.label(m), rows)


def _copy_in_chunks(conn, t: Table, dst: str, first: date | None) -> None:
    """One pass over the table, a few hundred MB at a time.

    A month of payloads would need several GB of temporary files to sort, on the same disk.
    Copies that fall in different chunks meet the unique rule and the first one stays.
    """
    key = f"copy_chunks:{t.name}"
    done = json.loads(db.get_setting(conn, key) or "{}")
    when = f"time >= '{first} 00:00:00+00'" if first else "true"
    for leaf, blocks in json.loads(db.get_setting(conn, f"copied_to:{t.name}")).items():
        a = done.get(leaf, 0)
        while a < blocks:
            b = min(a + CHUNK_PAGES, blocks)
            db.wait_for_space(conn)
            with conn.transaction():
                r = _copy(conn, t, f"public.{leaf}", dst, f"ctid >= '({a},0)'::tid AND ctid < '({b},0)'::tid AND {when}")
                done[leaf] = a = b
                db.set_setting(conn, key, json.dumps(done))
            log.info("%s pages %d of %d: %d rows, %d readings (%d with differing copies)", leaf, b, blocks, *r)
    with conn.transaction():
        for m in raw.legacy_months(conn, t):
            if not first or m >= first:      # counts are per chunk, in the log
                conn.execute("INSERT INTO iot_archive.copy_progress VALUES (%s,%s,0,0,0,now()) ON CONFLICT DO NOTHING", (t.name, m))


def swap(cfg: Config, tables: list[Table]) -> None:
    """Copy the last rows and switch names, in one transaction. All or nothing."""
    conn = db.connect(cfg.dsn)
    try:
        now = db.db_month(conn)
        for t in tables:
            if db.cutover_at(conn, t):
                raise RuntimeError(f"{t.name}: the swap is already done")
            started = conn.execute("""SELECT date_trunc('month', value::timestamptz AT TIME ZONE 'UTC')::date
                                      FROM iot_archive.settings WHERE key = %s""", (f"copy_started:{t.name}",)).fetchone()
            started, first = started and started[0], db.live_from(conn, t)
            for m in raw.legacy_months(conn, t):
                if m < now and not raw.log_row(conn, "raw_legacy", t, m):
                    raise RuntimeError(f"{t.name} {db.label(m)} is not on Drive yet")
                if first and m < first:
                    continue
                copied = conn.execute("SELECT count(*) FROM iot_archive.copy_progress WHERE table_name=%s AND month=%s",
                                      (t.name, m)).fetchone()[0]
                # A month that began after the copy started is covered by the catch-up below.
                if copied == 0 and (started is None or m < started):
                    raise RuntimeError(f"{t.name} {db.label(m)} has not been copied")
        # Bring the clean tables close to current first, so the locked part is short.
        for t in tables:
            _catch_up(conn, t)

        def go():
            for t in tables:
                conn.execute(f"LOCK TABLE public.{t.name} IN ACCESS EXCLUSIVE MODE")
            conn.execute("SET LOCAL lock_timeout = 0")
            for t in tables:
                _catch_up(conn, t)
                n = t.name
                # Left in place, pg_partman would try to add daily partitions to the new table.
                if db.exists(conn, "partman.part_config"):
                    conn.execute("DELETE FROM partman.part_config WHERE parent_table = %s", (f"public.{n}",))
                _copy_grants(conn, f"public.{n}", f"public.{n}_clean")
                conn.execute(f"ALTER TABLE public.{n} RENAME TO {n}_legacy")
                conn.execute(f"ALTER TABLE public.{n}_clean RENAME TO {n}")
                conn.execute(f"CREATE TABLE iot_raw.{n} (received_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
                             f"LIKE public.{n} INCLUDING DEFAULTS) PARTITION BY RANGE (received_at)")
                conn.execute(f"CREATE TABLE iot_raw.{n}_unsorted PARTITION OF iot_raw.{n} DEFAULT")
                conn.execute(f"CREATE TRIGGER capture_raw BEFORE INSERT ON public.{n} "
                             f"FOR EACH ROW EXECUTE FUNCTION iot_archive.capture_raw('{n}')")
                conn.execute("""INSERT INTO iot_archive.settings (key, value)
                                VALUES (%s, to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))""", (f"cutover_at:{n}",))
        db.with_lock_retry(conn, go)
        for t in tables:
            for i in range(AHEAD + 1):
                db.ensure_raw_month(conn, t, db.month_add(now, i))
        log.info("swap done")
    finally:
        conn.close()


def _copy_grants(conn, old: str, new: str) -> None:
    """Everyone who can use the original can use its replacement."""
    for (stmt,) in conn.execute("""
            SELECT format('GRANT %%s ON %%s TO %%s', a.privilege_type, %s::regclass,
                          CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END)
            FROM pg_class c, aclexplode(c.relacl) a WHERE c.oid = %s::regclass""", (new, old)).fetchall():
        conn.execute(stmt)


def _catch_up(conn, t: Table) -> None:
    """Copy rows added since the last call, reading only the new pages at the end of the table.

    Postgres may also reuse a gap in an older page. Those few are found by `verify`, which
    must pass before anything is archived or dropped.
    """
    key = f"copied_to:{t.name}"
    before = json.loads(db.get_setting(conn, key) or "{}")
    now = _leaf_blocks(conn, t)
    for leaf, blocks in now.items():
        start = max(before.get(leaf, 0) - MARGIN_PAGES, 0)
        if blocks:
            _copy(conn, t, f"public.{leaf}", f"public.{t.name}_clean", f"ctid >= '({start},0)'::tid")
    db.set_setting(conn, key, json.dumps(now))


def archived(conn, t: Table, m: date) -> bool:
    return conn.execute("SELECT 1 FROM iot_archive_log WHERE kind='clean' AND status='dropped' AND table_name=%s AND month=%s",
                        (t.name, m)).fetchone() is not None


def missing(conn, src: str, dst: str, m: date) -> int:
    n, a, b, now = conn.execute(f"""SELECT count(*), min(time)::timestamp(0), max(time)::timestamp(0), now()::timestamp(0) FROM (
        SELECT vehicleno, time FROM {src} WHERE {db.in_month(m)}
        EXCEPT SELECT vehicleno, time FROM {dst} WHERE {db.in_month(m)}) d""").fetchone()
    if n:      # before the swap, readings from the last minutes are normal: the swap brings them over
        log.info("missing readings are timed from %s to %s; the time now is %s", a, b, now)
    return n


def verify(conn, tables: list[Table], fix: bool = False) -> int:
    """Every reading in the original table must exist in the clean one. Returns how many do not.

    Months left for `backlog` are named in the log and not counted; drop-legacy refuses while there are any.
    """
    missing_total = 0
    for t in tables:
        swapped, first, table_total = bool(db.cutover_at(conn, t)), db.live_from(conn, t), 0
        src = raw.legacy_relation(conn, t)
        if not src:
            continue
        dst = f"public.{t.name}" if swapped else f"public.{t.name}_clean"
        for m in raw.legacy_months(conn, t):
            if archived(conn, t, m):
                continue
            if first and m < first:
                log.info("%s %s: waiting for backlog", t.name, db.label(m))
                continue
            absent = missing(conn, src, dst, m)
            if absent and fix:
                _copy(conn, t, src, dst, db.in_month(m))
                log.info("%s %s: copied %d late readings", t.name, db.label(m), absent)
                absent = 0
            table_total += absent
            log.log(logging.ERROR if absent else logging.INFO, "%s %s: %d readings missing", t.name, db.label(m), absent)
        missing_total += table_total
        if swapped and not fix:
            key = f"legacy_verified_at:{t.name}"
            if table_total == 0:
                db.set_setting(conn, key, str(conn.execute("SELECT now()").fetchone()[0]))
            else:
                conn.execute("DELETE FROM iot_archive.settings WHERE key = %s", (key,))
    return missing_total


def drop_legacy(cfg: Config, conn, drive, t: Table) -> None:
    if not cfg.allow_drop:
        raise RuntimeError("drops are off (ARCHIVE_ALLOW_DROP is not 1)")
    rel = f"public.{t.name}_legacy"
    if not db.exists(conn, rel):
        return
    if verify(conn, [t]):
        raise RuntimeError(f"{t.name}: some readings are missing from the clean table")
    first = db.live_from(conn, t)
    for m in raw.legacy_months(conn, t):
        if first and m < first and not archived(conn, t, m):
            raise RuntimeError(f"{t.name} {db.label(m)} is not in S3 yet; run 'backlog'")
        row = raw.log_row(conn, "raw_legacy", t, m)
        if not row or row[1] != raw.month_counts(conn, rel, m)[0]:
            raise RuntimeError(f"{t.name} {db.label(m)} is not fully on Drive")
        drive.verify(row[4], row[2], row[3])
    db.with_lock_retry(conn, lambda: conn.execute(f"DROP TABLE {rel}"))
    log.info("%s dropped", rel)
