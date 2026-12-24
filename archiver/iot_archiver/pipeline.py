"""The monthly run: raw rows to Drive, then the oldest month to S3."""
from __future__ import annotations

import logging
import os
from datetime import date

from . import cutover, db, files, raw
from .config import Config
from .tables import Table

log = logging.getLogger("iot_archiver")


def cutoff(conn, cfg: Config) -> date:
    """First month that stays. On 1 Jan with KEEP_MONTHS=3 this is 1 Oct."""
    return db.month_add(db.db_month(conn), -cfg.keep_months)


def settle_unsorted(conn, t: Table) -> None:
    """Give rows in the catch-all their own month. Far-future times are device clock errors: leave them."""
    last = db.month_add(db.db_month(conn), 3)
    for (m,) in conn.execute(f"""SELECT DISTINCT date_trunc('month', time AT TIME ZONE 'UTC')::date
                                 FROM public.{db.default_name(t)} ORDER BY 1""").fetchall():
        if m > last:
            log.warning("%s: rows dated %s look like a wrong device clock", t.name, db.label(m))
        elif m in db.attached_months(conn, f"public.{t.name}", t.name):
            raise RuntimeError(f"{t.name} {db.label(m)}: rows in both the month and the catch-all")
        else:
            db.ensure_month(conn, t, m)


def eligible(conn, cfg: Config, t: Table) -> list[date]:
    """Months older than the cutoff, including any left detached by a crashed run."""
    rows = conn.execute("""SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = relnamespace
                           WHERE nspname = 'public' AND relkind = 'r' AND relname ~ ('^' || %s || '_[0-9]{4}_[0-9]{2}$')
                           ORDER BY 1""", (t.name,)).fetchall()
    kept = {r[0] for r in conn.execute(
        "SELECT month FROM iot_archive_log WHERE kind='clean' AND table_name=%s AND keep_live", (t.name,))}
    months = [db.parse_month(r[0][-7:].replace("_", "-")) for r in rows]
    return [m for m in months if m < cutoff(conn, cfg) and m not in kept]


def _open_part(conn, t: Table, m: date):
    """(part number, unfinished log row or None)."""
    row = conn.execute("""SELECT part, status, location, file_sha256, csv_sha256, row_count FROM iot_archive_log
                          WHERE kind='clean' AND table_name=%s AND month=%s ORDER BY part DESC LIMIT 1""",
                       (t.name, m)).fetchone()
    if not row:
        return 1, None
    return (row[0] + 1, None) if row[1] == "dropped" else (row[0], row[2:])


def archive_month(cfg: Config, conn, s3, drive, t: Table, m: date) -> str:
    raw.require_raw_backup(conn, drive, t, m)
    if raw.legacy_relation(conn, t) and not db.get_setting(conn, f"legacy_verified_at:{t.name}"):
        raise RuntimeError("run 'verify' first: the clean tables are not confirmed against the originals")
    first = db.live_from(conn, t)
    if first and m < first and raw.legacy_relation(conn, t) and not db.get_setting(conn, f"backlog:{t.name}:{db.label(m)}"):
        raise RuntimeError("this month is still only in the original table; run 'backlog'")
    name, rel = db.part_name(t, m), f"public.{db.part_name(t, m)}"
    db.detach_month(conn, t, m)        # from here the month cannot change
    dropped = False
    try:
        select = f"SELECT {t.cols} FROM {rel} ORDER BY vehicleno, time"
        part, prev = _open_part(conn, t, m)
        db_rows, db_sha = files.copy_rows(conn, t.cols, [select], lambda _: None)
        if prev and (prev[2], prev[3]) != (db_sha, db_rows):
            log.info("%s changed since its last upload; exporting again", name)
            prev = None
        if not prev:
            suffix = "" if part == 1 else f"_part{part}"
            path = os.path.join(cfg.work_dir, f"{name}{suffix}.csv.gz")
            info = files.write_gz(conn, path, t.cols, [select])
            location = s3.upload(info, s3.key(f"{t.name}/{m:%Y}/{name}{suffix}.csv.gz"))
            os.remove(path)
            conn.execute("""
                INSERT INTO iot_archive_log (kind, table_name, month, part, status, row_count, csv_sha256,
                                             file_sha256, file_md5, file_bytes, location)
                VALUES ('clean',%s,%s,%s,'uploaded',%s,%s,%s,%s,%s,%s)
                ON CONFLICT (kind, table_name, month, part) DO UPDATE SET
                    status='uploaded', row_count=EXCLUDED.row_count, csv_sha256=EXCLUDED.csv_sha256,
                    file_sha256=EXCLUDED.file_sha256, file_md5=EXCLUDED.file_md5, file_bytes=EXCLUDED.file_bytes,
                    location=EXCLUDED.location, uploaded_at=now(), verified_at=NULL""",
                (t.name, m, part, info.rows, info.csv_sha256, info.file_sha256, info.file_md5, info.bytes, location))
            prev = (location, info.file_sha256, info.csv_sha256, info.rows)
        # Check the stored copy against the database, not against our own upload.
        location, file_sha, _, _ = prev
        back = os.path.join(cfg.work_dir, f"{name}.check.csv.gz")
        os.makedirs(cfg.work_dir, exist_ok=True)
        try:
            got_file = s3.download(location, back)
            got_rows, got_sha = files.read_gz(back)
        finally:
            if os.path.exists(back):
                os.remove(back)
        if (got_file, got_rows, got_sha) != (file_sha, db_rows, db_sha):
            raise RuntimeError(f"{location} does not match the database "
                               f"(rows {got_rows} vs {db_rows}); the month was not removed")
        conn.execute("""UPDATE iot_archive_log SET status='verified', verified_at=now()
                        WHERE kind='clean' AND table_name=%s AND month=%s AND part=%s""", (t.name, m, part))
        if not cfg.allow_drop:
            return f"{db_rows} rows in S3 and checked, kept in RDS (drops are off)"
        with conn.transaction():
            conn.execute(f"DROP TABLE {rel}")
            conn.execute("""UPDATE iot_archive_log SET status='dropped', dropped_at=now()
                            WHERE kind='clean' AND table_name=%s AND month=%s AND part=%s""", (t.name, m, part))
        dropped = True
        return f"{db_rows} rows in S3 and checked, removed from RDS"
    finally:
        if not dropped:
            _put_back(cfg, conn, t, m)


def backlog(cfg: Config, conn, s3, drive, t: Table) -> list[str]:
    """Months left out by `build --live-only`: clean copy, S3, check, remove, one at a time."""
    first, done = db.live_from(conn, t), []
    if not first:
        return done
    if not db.cutover_at(conn, t):
        raise RuntimeError("swap this table first")
    if not cfg.allow_drop:
        raise RuntimeError("drops are off (ARCHIVE_ALLOW_DROP is not 1)")
    src = raw.legacy_relation(conn, t)
    for m in raw.legacy_months(conn, t):
        if m >= first or not src.endswith("_legacy") or cutover.archived(conn, t, m):
            continue
        key = f"backlog:{t.name}:{db.label(m)}"
        db.ensure_month(conn, t, m)
        if not db.get_setting(conn, key):
            db.wait_for_space(conn)
            copy = cutover.copy_month_in_chunks if t.name == "telemetry_can" else cutover.copy_month
            copy(conn, t, src, f"public.{t.name}", m)
            missing = cutover.missing(conn, src, f"public.{t.name}", m)
            if missing:
                raise RuntimeError(f"{t.name} {db.label(m)}: {missing} readings missing from the clean copy")
            db.set_setting(conn, key, "copied")
        result = archive_month(cfg, conn, s3, drive, t, m)
        done.append(f"{t.name} {db.label(m)}: {result}")
        log.info("%s", done[-1])
    return done


def _put_back(cfg: Config, conn, t: Table, m: date) -> None:
    if conn.closed or conn.broken:        # the failure was the connection itself
        with db.connect(cfg.dsn) as fresh:
            db.ensure_month(fresh, t, m)
    else:
        db.ensure_month(conn, t, m)


def monthly(cfg: Config, tables: list[Table], s3, drive) -> tuple[list[str], list[str]]:
    """Returns (done, errors). One table failing does not stop the others."""
    done, errors = [], []

    def step(what: str, fn) -> bool:
        try:
            result = fn()
            if result:
                done.append(f"{what}: {result}"); log.info("%s: %s", what, result)
            return True
        except Exception as e:  # noqa: BLE001 - reported, and the exit code says so
            log.exception("%s failed", what)
            errors.append(f"{what}: {e}")
            return False

    for t in tables:
        conn = db.connect(cfg.dsn)
        try:
            cut = db.cutover_at(conn, t)
            if not cut:
                raise RuntimeError("the cutover has not been done yet")
            now = db.db_month(conn)

            def prepare():
                settle_unsorted(conn, t)
                for i in range(4):
                    db.ensure_month(conn, t, db.month_add(now, i))
                    db.ensure_raw_month(conn, t, db.month_add(now, i))
            if not step(f"{t.name} partitions", prepare):
                continue
            m = db.parse_month(cut[:7])
            while m < now:
                step(f"{t.name} {db.label(m)} raw", lambda m=m: raw.backup_capture_month(cfg, conn, drive, t, m))
                m = db.month_add(m, 1)
            for m in eligible(conn, cfg, t):
                step(f"{t.name} {db.label(m)}", lambda m=m: archive_month(cfg, conn, s3, drive, t, m))
        except Exception as e:  # noqa: BLE001
            log.exception("%s failed", t.name)
            errors.append(f"{t.name}: {e}")
        finally:
            conn.close()
    return done, errors
