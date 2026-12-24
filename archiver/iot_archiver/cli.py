"""python -m iot_archiver <command>. See README.md for the order to run them in."""
from __future__ import annotations

import argparse
import json
import logging
import sys
import urllib.request
from pathlib import Path

from . import cutover, db, pipeline, raw, restore
from .config import Config
from .tables import TABLES

log = logging.getLogger("iot_archiver")


def notify(cfg: Config, text: str) -> None:
    log.info("%s", text)
    if not cfg.slack_webhook:
        return
    try:
        req = urllib.request.Request(cfg.slack_webhook, json.dumps({"text": text}).encode(),
                                     {"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15).close()
    except Exception as e:  # noqa: BLE001 - an alert failure must not hide the run's own result
        log.error("could not send the Slack alert: %s", e)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="iot_archiver")
    p.add_argument("command", choices=["migrate", "status", "check", "raw-legacy", "build", "copy", "verify",
                                       "swap", "backlog", "monthly", "restore", "unload", "attach", "drop-legacy"])
    p.add_argument("--table", action="append", choices=list(TABLES), help="default: all four")
    p.add_argument("--month", help="YYYY-MM")
    p.add_argument("--fix", action="store_true", help="verify: copy readings that arrived late")
    p.add_argument("--via", choices=["rds", "stream"], default="rds", help="restore: RDS import, or through this process")
    p.add_argument("--live-only", action="store_true",
                   help="build: copy only the months that stay live; backlog archives the rest after the swap")
    p.add_argument("--yes", action="store_true", help="required for swap and drop-legacy")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    cfg = Config()
    tables = [TABLES[n] for n in (a.table or TABLES)]
    month = db.parse_month(a.month) if a.month else None

    if a.command in ("swap", "drop-legacy") and not a.yes:
        p.error(f"{a.command} changes the live database; add --yes")
    if a.command in ("restore", "unload", "attach") and (not month or len(tables) != 1):
        p.error(f"{a.command} needs --table and --month")

    from .drive import Drive
    from .s3 import S3

    if a.command == "status":
        with db.connect(cfg.dsn) as conn:
            return _status(cfg, conn)
    try:
        with db.single_run(cfg.dsn), db.connect(cfg.dsn) as conn:
            if a.command == "migrate":
                conn.execute((Path(__file__).parent.parent / "migrations/001_archive_schema.sql").read_text("utf-8"))
            elif a.command == "check":
                print("Drive:", Drive(cfg).check())
                s3 = S3(cfg); s3.client.head_bucket(Bucket=s3.bucket); print("S3:", s3.bucket, "reachable")
                print("RDS import from S3:", "ready" if db.exists(conn, "aws_s3.table_import_from_s3") or conn.execute(
                    "SELECT 1 FROM pg_extension WHERE extname='aws_s3'").fetchone() else "aws_s3 extension missing")
            elif a.command == "raw-legacy":
                drive = Drive(cfg)
                now = db.db_month(conn)
                for t in tables:
                    swapped = db.cutover_at(conn, t)
                    for m in ([month] if month else raw.legacy_months(conn, t)):
                        if m < now or swapped:
                            log.info("%s %s: %s", t.name, db.label(m), raw.backup_legacy_month(cfg, drive, t, m))
            elif a.command == "build":
                for t in tables:
                    cutover.build(conn, t, pipeline.cutoff(conn, cfg) if a.live_only else None)
            elif a.command == "copy":
                for t in tables:
                    cutover.copy(conn, t)
            elif a.command == "verify":
                if cutover.verify(conn, tables, a.fix):
                    raise RuntimeError("some readings are missing from the clean tables; see the log")
            elif a.command == "swap":
                cutover.swap(cfg, tables)
            elif a.command == "backlog":
                s3, drive = S3(cfg), Drive(cfg)
                for t in tables:
                    pipeline.backlog(cfg, conn, s3, drive, t)
            elif a.command == "drop-legacy":
                for t in tables:
                    cutover.drop_legacy(cfg, conn, Drive(cfg), t)
            elif a.command == "monthly":
                done, errors = pipeline.monthly(cfg, tables, S3(cfg), Drive(cfg))
                head = "IoT archive: FAILED, nothing unchecked was removed" if errors else "IoT archive: done"
                notify(cfg, "\n".join([head, *errors, *done]))
                return 1 if errors else 0
            elif a.command == "restore":
                print(restore.load(cfg, conn, S3(cfg), tables[0], month, a.via))
            elif a.command == "unload":
                print(restore.unload(conn, tables[0], month))
            elif a.command == "attach":
                print(restore.attach(conn, tables[0], month))
    except Exception as e:  # noqa: BLE001
        log.exception("%s failed", a.command)
        notify(cfg, f"IoT archive: {a.command} FAILED: {e}")
        return 1
    return 0


def _status(cfg: Config, conn) -> int:
    for t in TABLES.values():
        print(t.name, "swapped:", db.cutover_at(conn, t) or "not yet")
    print("drops:", "ON" if cfg.allow_drop else "off",
          "| months kept from:", db.label(pipeline.cutoff(conn, cfg)))
    for r in conn.execute("""SELECT table_name, to_char(month,'YYYY-MM'), kind, part, status, row_count, unique_rows,
                                    pg_size_pretty(file_bytes), location FROM iot_archive_log ORDER BY 1, 2, 3, 4"""):
        print(*r, sep=" | ")
    return 0
