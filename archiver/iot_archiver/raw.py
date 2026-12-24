"""Untouched data, duplicates included, to Google Drive."""
from __future__ import annotations

import logging
import os
from datetime import date

import psycopg

from . import db, files
from .config import Config
from .tables import TABLES, Table

log = logging.getLogger("iot_archiver")


def legacy_relation(conn, t: Table) -> str | None:
    """The original table: telemetry_x before the swap, telemetry_x_legacy after it."""
    if db.exists(conn, f"public.{t.name}_legacy"):
        return f"public.{t.name}_legacy"
    return None if db.cutover_at(conn, t) else f"public.{t.name}"


def month_counts(conn, relation: str, m: date) -> tuple[int, int]:
    """(rows, distinct readings) for one month."""
    return conn.execute(f"""SELECT coalesce(sum(n), 0)::bigint, count(*) FROM (
        SELECT count(*) n FROM {relation} WHERE {db.in_month(m)} GROUP BY vehicleno, time) s""").fetchone()


def log_row(conn, kind: str, t: Table, m: date):
    return conn.execute(
        """SELECT status, row_count, file_md5, file_bytes, drive_file_id FROM iot_archive_log
           WHERE kind = %s AND table_name = %s AND month = %s AND part = 1""", (kind, t.name, m)).fetchone()


def _store(cfg: Config, conn, drive, kind: str, t: Table, m: date, info: files.FileInfo, uniq: int) -> None:
    file_id, link = drive.upload(info, db.label(m))   # raises unless Google's MD5 and size match
    conn.execute("""
        INSERT INTO iot_archive_log (kind, table_name, month, status, row_count, unique_rows, csv_sha256,
                                     file_sha256, file_md5, file_bytes, location, drive_file_id, verified_at)
        VALUES (%s,%s,%s,'verified',%s,%s,%s,%s,%s,%s,%s,%s,now())
        ON CONFLICT (kind, table_name, month, part) DO UPDATE SET
            status = 'verified', row_count = EXCLUDED.row_count, unique_rows = EXCLUDED.unique_rows,
            csv_sha256 = EXCLUDED.csv_sha256, file_sha256 = EXCLUDED.file_sha256, file_md5 = EXCLUDED.file_md5,
            file_bytes = EXCLUDED.file_bytes, location = EXCLUDED.location,
            drive_file_id = EXCLUDED.drive_file_id, uploaded_at = now(), verified_at = now()""",
        (kind, t.name, m, info.rows, uniq, info.csv_sha256, info.file_sha256, info.file_md5, info.bytes, link, file_id))
    os.remove(info.path)
    log.info("%s %s %s on Drive: %d rows (%d distinct), %.1f MB",
             kind, t.name, db.label(m), info.rows, uniq, info.bytes / 1e6)


def backup_legacy_month(cfg: Config, drive, t: Table, m: date) -> str:
    conn = db.connect(cfg.dsn)
    try:
        rel = legacy_relation(conn, t)
        if rel is None:
            raise RuntimeError(f"{t.name}: the original table no longer exists")
        if m >= db.db_month(conn) and not rel.endswith("_legacy"):
            raise RuntimeError(f"{db.label(m)} is still filling; it is backed up after the swap")
        done = log_row(conn, "raw_legacy", t, m)
        if done and not rel.endswith("_legacy"):
            # Late repeats keep trickling into old months. The run after the swap picks them
            # up once the table no longer changes, and drop-legacy insists on it.
            drive.verify(done[4], done[2], done[3])
            return "already on Drive; refreshed after the swap"
        # One snapshot for counts and rows: battery history is back-filled into past days.
        conn.autocommit = False
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        rows, uniq = month_counts(conn, rel, m)
        if done and done[1] == rows:
            conn.rollback()
            drive.verify(done[4], done[2], done[3])
            return "already on Drive"
        selects = [f"SELECT {t.cols} FROM {rel} WHERE {db.in_month(m)}"]   # stored order, one pass
        path = os.path.join(cfg.work_dir, f"{t.name}_{db.label(m)}_original.zip")
        info = files.write_zip(conn, path, t.cols, selects, {
            "table": t.name, "month": db.label(m), "contents": "original rows, duplicates included",
            "distinct_readings": uniq, "timezone": "UTC"})
        conn.rollback()
        if info.rows != rows:
            raise RuntimeError(f"{t.name} {db.label(m)}: exported {info.rows} rows, table has {rows}")
        conn.autocommit = True
        _store(cfg, conn, drive, "raw_legacy", t, m, info, uniq)
        return "uploaded"
    finally:
        conn.close()


def backup_capture_month(cfg: Config, conn, drive, t: Table, m: date) -> str:
    """A closed month of incoming rows: zip, upload, check, then clear it from RDS."""
    if m >= db.db_month(conn):
        raise RuntimeError(f"{db.label(m)} is still filling")
    rel = f"iot_raw.{t.name}_{m:%Y_%m}"
    done = log_row(conn, "raw_capture", t, m)
    if not db.exists(conn, rel):
        if done and done[0] == "dropped":
            return "already done"
        db.ensure_raw_month(conn, t, m)   # nothing arrived, or it sits in the catch-all
    rows, uniq = conn.execute(
        f"SELECT coalesce(sum(n),0)::bigint, count(*) FROM (SELECT count(*) n FROM {rel} GROUP BY vehicleno, time) s").fetchone()
    if done and done[1] == rows:
        drive.verify(done[4], done[2], done[3])
    else:
        path = os.path.join(cfg.work_dir, f"{t.name}_{db.label(m)}_incoming.zip")
        info = files.write_zip(conn, path, f"received_at, {t.cols}",
                               [f"SELECT received_at, {t.cols} FROM {rel} ORDER BY received_at"], {
            "table": t.name, "month": db.label(m), "contents": "every row received this month, duplicates included",
            "distinct_readings": uniq, "timezone": "UTC"})
        if info.rows != rows:
            raise RuntimeError(f"{rel}: exported {info.rows} rows, table has {rows}")
        _store(cfg, conn, drive, "raw_capture", t, m, info, uniq)
    if not cfg.allow_drop:
        return "on Drive, kept in RDS (drops are off)"

    def drop():
        conn.execute(f"LOCK TABLE {rel} IN ACCESS EXCLUSIVE MODE")
        if conn.execute(f"SELECT count(*) FROM {rel}").fetchone()[0] != rows:
            raise RuntimeError(f"{rel} changed during the backup; it was not dropped")
        conn.execute(f"DROP TABLE {rel}")
        conn.execute("""UPDATE iot_archive_log SET status = 'dropped', dropped_at = now()
                        WHERE kind = 'raw_capture' AND table_name = %s AND month = %s""", (t.name, m))
    db.with_lock_retry(conn, drop)
    return "on Drive, cleared from RDS"


def require_raw_backup(conn, drive, t: Table, m: date) -> None:
    """Refuse to touch a month until every raw row behind it is confirmed on Drive."""
    cut = db.cutover_at(conn, t)
    if not cut:
        raise RuntimeError("the cutover has not been done yet")
    cut_month = db.parse_month(cut[:7])
    needed: list[tuple[str, date]] = []
    first = db.get_setting(conn, f"legacy_first:{t.name}")
    if first and db.parse_month(first) <= m <= cut_month:
        needed.append(("raw_legacy", m))
    r = max(m, cut_month)
    while r < db.db_month(conn):     # late rows can arrive in any later month
        needed.append(("raw_capture", r)); r = db.month_add(r, 1)
    for kind, month in needed:
        row = log_row(conn, kind, t, month)
        if not row:
            raise RuntimeError(f"{t.name} {db.label(m)}: {kind} {db.label(month)} is not on Drive yet")
        drive.verify(row[4], row[2], row[3])
    legacy = legacy_relation(conn, t)
    if legacy and ("raw_legacy", m) in needed:
        rows, _ = month_counts(conn, legacy, m)
        if rows != log_row(conn, "raw_legacy", t, m)[1]:
            raise RuntimeError(f"{t.name} {db.label(m)}: rows were added after the Drive backup; run raw-legacy again")


def legacy_months(conn, t: Table) -> list[date]:
    rel = legacy_relation(conn, t)
    span = db.first_last_month(conn, rel, db.vehicles(conn, rel)) if rel else None
    if not span:
        return []
    m, out = span[0], []
    while m <= span[1]:
        out.append(m); m = db.month_add(m, 1)
    return out


ALL = list(TABLES.values())
