"""Connections, months and partitions."""
from __future__ import annotations

import logging
import os
import time
from contextlib import contextmanager
from datetime import date

import psycopg
from psycopg import sql

from .tables import Table

log = logging.getLogger("iot_archiver")
LOCK_KEY = 7_203_115  # any constant; one archiver at a time


def connect(dsn: str, *, autocommit: bool = True) -> psycopg.Connection:
    conn = psycopg.connect(
        dsn, autocommit=autocommit, connect_timeout=15, application_name="iot-archiver",
        keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=5)
    prev, conn.autocommit = conn.autocommit, True
    try:      # if this process is killed, the server ends its query too instead of running on
        conn.execute("SET client_connection_check_interval = '10s'")
    except psycopg.Error:
        pass  # not supported on this server's platform
    # Fixed text formats: the same rows must always give the same bytes.
    conn.execute("SET TimeZone = 'UTC'")
    conn.execute("SET DateStyle = 'ISO, MDY'")
    conn.execute("SET extra_float_digits = 1")
    conn.execute("SET client_encoding = 'UTF8'")
    conn.execute("SET work_mem = '128MB'")      # month-sized sorts
    # Our own bulk copies must not be captured as incoming raw rows.
    conn.execute("SET iot_archive.skip_raw = 'on'")
    conn.autocommit = prev
    return conn


@contextmanager
def single_run(dsn: str):
    conn = connect(dsn)
    try:
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()[0]:
            raise RuntimeError("another archiver run is in progress")
        yield
    finally:
        conn.close()


# ── months ──────────────────────────────────────────────────────────────────
def month_add(m: date, n: int) -> date:
    i = m.year * 12 + (m.month - 1) + n
    return date(i // 12, i % 12 + 1, 1)


def parse_month(s: str) -> date:
    y, m = s.split("-")
    return date(int(y), int(m), 1)


def db_month(conn) -> date:
    return conn.execute("SELECT date_trunc('month', now() AT TIME ZONE 'UTC')::date").fetchone()[0]


def label(m: date) -> str:
    return f"{m:%Y-%m}"


# ── settings ────────────────────────────────────────────────────────────────
def get_setting(conn, key: str) -> str | None:
    row = conn.execute("SELECT value FROM iot_archive.settings WHERE key = %s", (key,)).fetchone()
    return row[0] if row else None


def set_setting(conn, key: str, value: str) -> None:
    conn.execute("""INSERT INTO iot_archive.settings (key, value) VALUES (%s, %s)
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""", (key, value))


def cutover_at(conn, t: Table) -> str | None:
    """When this table was swapped. Each table can be swapped on its own."""
    return get_setting(conn, f"cutover_at:{t.name}")


def live_from(conn, t: Table) -> date | None:
    """With `build --live-only`: the first month copied before the swap. Older ones go to S3 by `backlog`."""
    v = get_setting(conn, f"live_from:{t.name}")
    return parse_month(v) if v else None


def wait_for_space(conn, tries: int = 30, pause: float = 30) -> None:
    """Stop before the disk gets so full that RDS enlarges it (it does that at 10% free, for good).

    DB_DISK_GB is the space the database and its WAL can use, DB_MIN_FREE_GB what must stay free.
    WAL shrinks by itself after a checkpoint, so wait for that before giving up.
    """
    disk = float(os.environ.get("DB_DISK_GB") or 0)
    if not disk:
        return
    floor = float(os.environ.get("DB_MIN_FREE_GB") or 10)
    for n in range(tries):
        used = conn.execute("""SELECT (SELECT sum(pg_database_size(oid)) FROM pg_database WHERE datallowconn)
                                    + (SELECT sum(size) FROM pg_ls_waldir())""").fetchone()[0]
        free = disk - float(used) / 1e9
        if free >= floor:
            return
        log.warning("only %.1f GB free, need %.1f; waiting", free, floor)
        if n < tries - 1:
            time.sleep(pause)
    raise RuntimeError(f"only {free:.1f} GB free on the database disk, {floor:.1f} must stay free")


def in_month(m: date) -> str:
    """SQL condition for one UTC month."""
    return f"time >= '{m} 00:00:00+00' AND time < '{month_add(m, 1)} 00:00:00+00'"


# ── partitions ──────────────────────────────────────────────────────────────
def exists(conn, qualified: str) -> bool:
    return conn.execute("SELECT to_regclass(%s) IS NOT NULL", (qualified,)).fetchone()[0]


def part_name(t: Table, m: date) -> str:
    return f"{t.name}_{m:%Y_%m}"


def default_name(t: Table) -> str:
    return f"{t.name}_unsorted"   # "_default" is taken by the legacy tables


def attached_months(conn, parent: str, prefix: str) -> list[date]:
    rows = conn.execute(
        """SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
           WHERE i.inhparent = to_regclass(%s) AND c.relname ~ ('^' || %s || '_[0-9]{4}_[0-9]{2}$')
           ORDER BY 1""", (parent, prefix)).fetchall()
    return [parse_month(r[0][-7:].replace("_", "-")) for r in rows]


def bounds(m: date) -> sql.Composed:
    return sql.SQL("FROM ({}) TO ({})").format(
        sql.Literal(f"{m} 00:00:00+00"), sql.Literal(f"{month_add(m, 1)} 00:00:00+00"))


def with_lock_retry(conn, fn, attempts: int = 10):
    """Run fn in a transaction that never queues long behind (or in front of) readers."""
    for n in range(1, attempts + 1):
        try:
            with conn.transaction():
                conn.execute("SET LOCAL lock_timeout = '5s'")
                return fn()
        except psycopg.errors.LockNotAvailable:
            if n == attempts:
                raise
            log.info("table busy, retrying (%d/%d)", n, attempts)
            time.sleep(min(2 * n, 15))


def ensure_month(conn, t: Table, m: date, parent: str | None = None) -> bool:
    """Attach a partition for month m, moving in any rows already in the catch-all.

    Moving first is what pg_partman does not do, and why it stalled in July 2026.
    """
    parent = parent or t.name
    name = part_name(t, m)
    if m in attached_months(conn, f"public.{parent}", t.name):
        return False
    a, b = f"{m} 00:00:00+00", f"{month_add(m, 1)} 00:00:00+00"

    def go():
        conn.execute(f"LOCK TABLE public.{parent} IN ACCESS EXCLUSIVE MODE")
        if not exists(conn, f"public.{name}"):
            conn.execute(f"CREATE TABLE public.{name} (LIKE public.{parent} INCLUDING DEFAULTS)")
            conn.execute(f"CREATE UNIQUE INDEX {name}_reading ON public.{name} (vehicleno, time DESC)")
        conn.execute(f"""WITH moved AS (DELETE FROM public.{default_name(t)}
                             WHERE time >= %s AND time < %s RETURNING {t.cols})
                         INSERT INTO public.{name} AS t ({t.cols}) SELECT {t.cols} FROM moved
                         {t.merge_on_conflict()}""", (a, b))
        conn.execute(sql.SQL("ALTER TABLE public.{} ATTACH PARTITION public.{} FOR VALUES {}").format(
            sql.Identifier(parent), sql.Identifier(name), bounds(m)))
    with_lock_retry(conn, go)
    log.info("partition ready: %s", name)
    return True


def ensure_raw_month(conn, t: Table, m: date) -> None:
    name = f"{t.name}_{m:%Y_%m}"
    if exists(conn, f"iot_raw.{name}"):
        return

    def go():
        conn.execute(sql.SQL("CREATE TABLE iot_raw.{} (LIKE iot_raw.{} INCLUDING DEFAULTS)").format(
            sql.Identifier(name), sql.Identifier(t.name)))
        conn.execute(f"LOCK TABLE iot_raw.{t.name} IN ACCESS EXCLUSIVE MODE")
        a, b = f"{m} 00:00:00+00", f"{month_add(m, 1)} 00:00:00+00"
        conn.execute(f"""WITH moved AS (DELETE FROM iot_raw.{t.name}_unsorted
                             WHERE received_at >= %s AND received_at < %s RETURNING received_at, {t.cols})
                         INSERT INTO iot_raw.{name} (received_at, {t.cols})
                         SELECT received_at, {t.cols} FROM moved""", (a, b))
        conn.execute(sql.SQL("ALTER TABLE iot_raw.{} ATTACH PARTITION iot_raw.{} FOR VALUES {}").format(
            sql.Identifier(t.name), sql.Identifier(name), bounds(m)))
    with_lock_retry(conn, go)


def detach_month(conn, t: Table, m: date) -> None:
    if m not in attached_months(conn, f"public.{t.name}", t.name):
        return
    with_lock_retry(conn, lambda: conn.execute(
        f"ALTER TABLE public.{t.name} DETACH PARTITION public.{part_name(t, m)}"))


def vehicles(conn, relation: str) -> list[str]:
    """Distinct vehicles by hopping the (vehicleno, time) index: no full scan."""
    return [r[0] for r in conn.execute(f"""
        WITH RECURSIVE v AS (
            SELECT min(vehicleno) x FROM {relation}
            UNION ALL
            SELECT (SELECT min(vehicleno) FROM {relation} WHERE vehicleno > v.x) FROM v WHERE v.x IS NOT NULL)
        SELECT x FROM v WHERE x IS NOT NULL""")]


def first_last_month(conn, relation: str, vs: list[str]) -> tuple[date, date] | None:
    row = conn.execute(f"""
        SELECT date_trunc('month', min(a) AT TIME ZONE 'UTC')::date, date_trunc('month', max(b) AT TIME ZONE 'UTC')::date
        FROM unnest(%s::text[]) v,
             LATERAL (SELECT (SELECT min(time) FROM {relation} WHERE vehicleno = v) a,
                             (SELECT max(time) FROM {relation} WHERE vehicleno = v) b) s""", (vs,)).fetchone()
    return (row[0], row[1]) if row and row[0] else None
