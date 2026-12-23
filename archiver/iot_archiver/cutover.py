"""One-time move from the catch-all tables to clean monthly ones."""
from __future__ import annotations

import json
import logging

from . import db, raw
from .config import Config
from .tables import Table

log = logging.getLogger("iot_archiver")
AHEAD = 3
MARGIN_PAGES = 256


def _copy(conn, t: Table, src: str, dst: str, where: str):
    """Merge the matching rows into the clean table. Safe to repeat."""
    return conn.execute(f"""
        WITH g AS MATERIALIZED ({t.dedup_sql(src, where)}),
        ins AS (INSERT INTO {dst} AS t ({t.cols}) SELECT {t.cols} FROM g {t.merge_on_conflict()})
        SELECT coalesce(sum(_n), 0)::bigint, count(*), count(*) FILTER (WHERE _conflict) FROM g""").fetchone()


def _leaf_blocks(conn, t: Table) -> dict[str, int]:
    """Current length, in pages, of each original partition."""
    return dict(conn.execute("""SELECT c.relname, pg_relation_size(c.oid) / current_setting('block_size')::int
                                FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                                WHERE i.inhparent = to_regclass(%s)""", (f"public.{t.name}",)).fetchall())


def build(conn, t: Table) -> None:
    """Create the clean table and its months next to the live one. Live data is untouched."""
    if db.get_setting(conn, "cutover_at"):
        raise RuntimeError("the swap is already done")
    clean = f"{t.name}_clean"
    with conn.transaction():
        if not db.exists(conn, f"public.{clean}"):
            conn.execute(f"CREATE TABLE public.{clean} (LIKE public.{t.name} INCLUDING DEFAULTS) PARTITION BY RANGE (time)")
            conn.execute(f"CREATE UNIQUE INDEX {clean}_reading ON public.{clean} (vehicleno, time DESC)")
            conn.execute(f"CREATE TABLE public.{db.default_name(t)} PARTITION OF public.{clean} DEFAULT")
    now = db.db_month(conn)
    m = min(raw.legacy_months(conn, t) + [now])
    db.set_setting(conn, f"legacy_first:{t.name}", db.label(m))
    while m <= db.month_add(now, AHEAD):
        db.ensure_month(conn, t, m, clean)
        m = db.month_add(m, 1)


def copy(conn, t: Table) -> None:
    src, dst = f"public.{t.name}", f"public.{t.name}_clean"
    if not db.get_setting(conn, f"copied_to:{t.name}"):
        # New rows go on the end, so the catch-up only has to read from here on.
        db.set_setting(conn, f"copied_to:{t.name}", json.dumps(_leaf_blocks(conn, t)))
    done = {r[0] for r in conn.execute("SELECT month FROM iot_archive.copy_progress WHERE table_name = %s", (t.name,))}
    for m in raw.legacy_months(conn, t):
        if m in done:
            continue
        with conn.transaction():
            r = _copy(conn, t, src, dst, db.in_month(m))
            conn.execute("INSERT INTO iot_archive.copy_progress VALUES (%s,%s,%s,%s,%s, transaction_timestamp())",
                         (t.name, m, *r))
        log.info("%s %s copied: %d rows -> %d readings (%d merged from differing copies)", t.name, db.label(m), *r)
    conn.execute(f"ANALYZE {dst}")


def swap(cfg: Config, tables: list[Table]) -> None:
    """Copy the last rows and switch names, in one transaction. All or nothing."""
    conn = db.connect(cfg.dsn)
    try:
        if db.get_setting(conn, "cutover_at"):
            raise RuntimeError("the swap is already done")
        now = db.db_month(conn)
        for t in tables:
            started = conn.execute("""SELECT date_trunc('month', min(started_at) AT TIME ZONE 'UTC')::date
                                      FROM iot_archive.copy_progress WHERE table_name = %s""", (t.name,)).fetchone()[0]
            for m in raw.legacy_months(conn, t):
                if m < now and not raw.log_row(conn, "raw_legacy", t, m):
                    raise RuntimeError(f"{t.name} {db.label(m)} is not on Drive yet")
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
                conn.execute(f"ALTER TABLE public.{n} RENAME TO {n}_legacy")
                conn.execute(f"ALTER TABLE public.{n}_clean RENAME TO {n}")
                conn.execute(f"CREATE TABLE iot_raw.{n} (received_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
                             f"LIKE public.{n} INCLUDING DEFAULTS) PARTITION BY RANGE (received_at)")
                conn.execute(f"CREATE TABLE iot_raw.{n}_unsorted PARTITION OF iot_raw.{n} DEFAULT")
                conn.execute(f"CREATE TRIGGER capture_raw BEFORE INSERT ON public.{n} "
                             f"FOR EACH ROW EXECUTE FUNCTION iot_archive.capture_raw('{n}')")
            conn.execute("""INSERT INTO iot_archive.settings (key, value)
                            VALUES ('cutover_at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))""")
        db.with_lock_retry(conn, go)
        for t in tables:
            for i in range(AHEAD + 1):
                db.ensure_raw_month(conn, t, db.month_add(now, i))
        log.info("swap done")
    finally:
        conn.close()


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


def verify(conn, tables: list[Table], fix: bool = False) -> int:
    """Every reading in the original table must exist in the clean one. Returns how many do not."""
    missing_total = 0
    swapped = bool(db.get_setting(conn, "cutover_at"))
    for t in tables:
        src = raw.legacy_relation(conn, t)
        if not src:
            continue
        dst = f"public.{t.name}" if swapped else f"public.{t.name}_clean"
        for m in raw.legacy_months(conn, t):
            if conn.execute("SELECT 1 FROM iot_archive_log WHERE kind='clean' AND status='dropped' AND table_name=%s AND month=%s",
                            (t.name, m)).fetchone():
                continue
            missing = conn.execute(f"""SELECT count(*) FROM (
                SELECT vehicleno, time FROM {src} WHERE {db.in_month(m)}
                EXCEPT SELECT vehicleno, time FROM {dst} WHERE {db.in_month(m)}) d""").fetchone()[0]
            if missing and fix:
                _copy(conn, t, src, dst, db.in_month(m))
                log.info("%s %s: copied %d late readings", t.name, db.label(m), missing)
                missing = 0
            missing_total += missing
            log.log(logging.ERROR if missing else logging.INFO, "%s %s: %d readings missing", t.name, db.label(m), missing)
    if swapped and not fix:
        if missing_total == 0:
            db.set_setting(conn, "legacy_verified_at", str(conn.execute("SELECT now()").fetchone()[0]))
        else:
            conn.execute("DELETE FROM iot_archive.settings WHERE key = 'legacy_verified_at'")
    return missing_total


def drop_legacy(cfg: Config, conn, drive, t: Table) -> None:
    if not cfg.allow_drop:
        raise RuntimeError("drops are off (ARCHIVE_ALLOW_DROP is not 1)")
    rel = f"public.{t.name}_legacy"
    if not db.exists(conn, rel):
        return
    if verify(conn, [t]):
        raise RuntimeError(f"{t.name}: some readings are missing from the clean table")
    for m in raw.legacy_months(conn, t):
        row = raw.log_row(conn, "raw_legacy", t, m)
        if not row or row[1] != raw.month_counts(conn, rel, m)[0]:
            raise RuntimeError(f"{t.name} {db.label(m)} is not fully on Drive")
        drive.verify(row[4], row[2], row[3])
    db.with_lock_retry(conn, lambda: conn.execute(f"DROP TABLE {rel}"))
    log.info("%s dropped", rel)
