"""Load an archived month back into RDS, straight from S3."""
from __future__ import annotations

import logging
import os
from datetime import date

from . import db, files
from .config import Config
from .tables import Table

log = logging.getLogger("iot_archiver")
READERS = ("dashboard_ro", "analyst_ro", "iot_agent_ro")


def _import(cfg: Config, conn, s3, table: str, t: Table, location: str, via: str) -> None:
    bucket, key = location.removeprefix("s3://").split("/", 1)
    if via == "rds":
        conn.execute("SELECT aws_s3.table_import_from_s3(%s, %s, '(format csv, header true)', "
                     "aws_commons.create_s3_uri(%s, %s, %s))",
                     (table, t.cols.replace(" ", ""), bucket, key, cfg.region))
        return
    import gzip
    os.makedirs(cfg.work_dir, exist_ok=True)
    path = os.path.join(cfg.work_dir, "restore.csv.gz")
    try:
        s3.download(location, path)
        with conn.cursor() as cur, cur.copy(f"COPY {table} ({t.cols}) FROM STDIN (FORMAT csv, HEADER true)") as cp, \
                gzip.open(path, "rb") as f:
            while block := f.read(files.CHUNK):
                cp.write(block)
    finally:
        if os.path.exists(path):
            os.remove(path)


def load(cfg: Config, conn, s3, t: Table, m: date, via: str = "rds") -> str:
    parts = conn.execute("""SELECT part, location, row_count, csv_sha256 FROM iot_archive_log
                            WHERE kind='clean' AND table_name=%s AND month=%s AND status='dropped' ORDER BY part""",
                         (t.name, m)).fetchall()
    if not parts:
        raise RuntimeError(f"{t.name} {db.label(m)} is not in the archive")
    name = db.part_name(t, m)
    final, staging = f"iot_restore.{name}", f"iot_restore.{name}_loading"
    if db.exists(conn, final):
        return f"{final} is already loaded"
    with conn.transaction():
        conn.execute(f"CREATE TABLE {final} (LIKE public.{t.name} INCLUDING DEFAULTS)")
        conn.execute(f"CREATE UNIQUE INDEX {name}_restored ON {final} (vehicleno, time DESC)")
        for part, location, rows, sha in parts:
            conn.execute(f"CREATE TABLE {staging} (LIKE public.{t.name} INCLUDING DEFAULTS)")
            _import(cfg, conn, s3, staging, t, location, via)
            got = files.copy_rows(conn, t.cols, [f"SELECT {t.cols} FROM {staging} ORDER BY vehicleno, time"], lambda _: None)
            if got != (rows, sha):
                raise RuntimeError(f"{location}: loaded data does not match the archive log")
            conn.execute(f"INSERT INTO {final} AS t ({t.cols}) SELECT {t.cols} FROM {staging} {t.merge_on_conflict()}")
            conn.execute(f"DROP TABLE {staging}")
        for role in READERS:
            if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                conn.execute(f"GRANT USAGE ON SCHEMA iot_restore TO {role}")
                conn.execute(f"GRANT SELECT ON {final} TO {role}")
    conn.execute(f"ANALYZE {final}")
    return f"loaded into {final}"


def unload(conn, t: Table, m: date) -> str:
    """Remove a restored copy. The S3 file stays."""
    if not conn.execute("SELECT 1 FROM iot_archive_log WHERE kind='clean' AND table_name=%s AND month=%s AND status='dropped'",
                        (t.name, m)).fetchone():
        raise RuntimeError("this month is not in the archive, so its copy will not be removed")
    conn.execute(f"DROP TABLE IF EXISTS iot_restore.{db.part_name(t, m)}")
    return "removed from RDS; still in S3"


def attach(conn, t: Table, m: date) -> str:
    """Put a restored month back in the live table for good; monthly runs then skip it."""
    name = db.part_name(t, m)
    with conn.transaction():
        conn.execute(f"ALTER TABLE iot_restore.{name} SET SCHEMA public")
        db.ensure_month(conn, t, m)
        conn.execute("UPDATE iot_archive_log SET keep_live = TRUE WHERE kind='clean' AND table_name=%s AND month=%s", (t.name, m))
    return "attached to the live table"
