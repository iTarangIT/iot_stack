from datetime import date, timedelta

import psycopg
import pytest
from conftest import ingest

from iot_archiver import cutover, db, files, pipeline, raw, restore
from iot_archiver.tables import TABLES

CAN, BAT = TABLES["telemetry_can"], TABLES["telemetry_battery"]
ALL = list(TABLES.values())


def n(conn, q, *a):
    return conn.execute(q, a).fetchone()[0]


def months(conn, t=CAN):
    return db.attached_months(conn, f"public.{t.name}", t.name)


def as_if_later(conn, monkeypatch, k):
    """Pretend the job runs k months from now, with raw partitions as they would be."""
    real = db.db_month(conn)
    monkeypatch.setattr(db, "db_month", lambda c: db.month_add(real, k))


def test_keep_three_months_example_from_the_spec(cfg, conn, monkeypatch):
    monkeypatch.setattr(db, "db_month", lambda c: date(2027, 1, 1))
    assert pipeline.cutoff(conn, cfg) == date(2026, 10, 1)       # Sep goes; Oct, Nov, Dec stay


def test_backlog_moves_and_live_months_stay(cfg, conn, swapped, s3, drive, ago):
    done, errors = pipeline.monthly(cfg, ALL, s3, drive)
    assert errors == []
    assert min(months(conn)) == ago(3) and n(conn, "SELECT count(*) FROM telemetry_can") == 4 * 60
    r = conn.execute("""SELECT row_count, status, location FROM iot_archive_log WHERE kind='clean'
                        AND table_name='telemetry_can' ORDER BY month""").fetchall()
    assert [(x[0], x[1]) for x in r] == [(60, "dropped")] * 2
    key = r[0][2].split("/", 3)[3]
    head = s3.client.head_object(Bucket="arch", Key=key)
    assert head["StorageClass"] == "GLACIER_IR" and head["ContentEncoding"] == "gzip"
    assert pipeline.monthly(cfg, ALL, s3, drive) == ([], [])      # second run: nothing left to do


def test_drops_off_removes_nothing_then_on_finishes(cfg, conn, swapped, s3, drive, ago):
    cfg.allow_drop = False
    before = n(conn, "SELECT count(*) FROM telemetry_can")
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == [] and n(conn, "SELECT count(*) FROM telemetry_can") == before
    assert n(conn, "SELECT count(*) FROM iot_archive_log WHERE kind='clean' AND status='verified'") == 2
    cfg.allow_drop = True
    s3.upload = None                                              # must resume, not upload again
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == [] and min(months(conn)) == ago(3)


@pytest.mark.parametrize("damage", ["truncated", "other_rows", "wrong_class"])
def test_bad_s3_copy_keeps_the_month(cfg, conn, swapped, s3, drive, damage, tmp_path):
    real = s3.upload

    def bad(info, key):
        loc = real(info, key)
        body = open(info.path, "rb").read()
        if damage == "truncated": body = body[:-20]
        if damage == "other_rows":
            p = str(tmp_path / "x.csv.gz")
            files.write_gz(conn, p, CAN.cols, [f"SELECT {CAN.cols} FROM telemetry_can LIMIT 3"]); body = open(p, "rb").read()
        s3.client.put_object(Bucket="arch", Key=key, Body=body, ContentEncoding="gzip",
                             StorageClass="STANDARD" if damage == "wrong_class" else "GLACIER_IR")
        return loc
    s3.upload = bad
    before, ms = n(conn, "SELECT count(*) FROM telemetry_can"), months(conn)
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert len(errors) == 2
    assert n(conn, "SELECT count(*) FROM telemetry_can") == before and months(conn) == ms


def test_missing_drive_copy_blocks_the_drop(cfg, conn, swapped, s3, drive, google):
    for i in [k for k, v in google.items.items() if "data" in v and "telemetry_can" in v["name"]]:
        google.items[i]["trashed"] = True
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert len(errors) == 2 and n(conn, "SELECT count(*) FROM telemetry_can") == 6 * 60


def test_crash_between_detach_and_drop_recovers(cfg, conn, swapped, s3, drive, ago):
    db.detach_month(conn, CAN, ago(5))                            # as if the task was killed here
    assert ago(5) not in months(conn)
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == [] and n(conn, "SELECT count(*) FROM iot_archive_log WHERE kind='clean' AND status='dropped'") == 2


def test_raw_month_goes_to_drive_with_duplicates_then_clears(cfg, conn, swapped, s3, drive, google, monkeypatch, ago):
    this = ago(0)
    ingest(cfg, *[(this, "NEW")] * 4)
    as_if_later(conn, monkeypatch, 1)
    done, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == []
    row = conn.execute("SELECT row_count, unique_rows, status FROM iot_archive_log WHERE kind='raw_capture'").fetchone()
    assert row == (4, 1, "dropped") and not db.exists(conn, f"iot_raw.telemetry_can_{this:%Y_%m}")
    assert any(v["name"].endswith("_incoming.zip") for v in google.items.values())


def test_late_row_for_an_archived_month_becomes_part_two(cfg, conn, swapped, s3, drive, monkeypatch, ago):
    pipeline.monthly(cfg, [CAN], s3, drive)
    ingest(cfg, (ago(5) + timedelta(days=3), "UP3"))
    assert n(conn, "SELECT count(*) FROM telemetry_can_unsorted") == 1
    as_if_later(conn, monkeypatch, 1)
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == []
    assert conn.execute("SELECT part, row_count FROM iot_archive_log WHERE kind='clean' AND month=%s ORDER BY 1", (ago(5),)).fetchall() == [(1, 60), (2, 1)]
    restore.load(cfg, conn, s3, CAN, ago(5), via="stream")
    assert n(conn, f"SELECT count(*) FROM iot_restore.telemetry_can_{ago(5):%Y_%m}") == 61


def test_restore_is_exact_then_unload_or_attach(cfg, conn, swapped, s3, drive, ago):
    want = conn.execute("SELECT * FROM telemetry_battery WHERE time >= %s AND time < %s ORDER BY 2, 1", (ago(5), ago(4))).fetchall()
    pipeline.monthly(cfg, ALL, s3, drive)
    restore.load(cfg, conn, s3, BAT, ago(5), via="stream")
    rel = f"iot_restore.telemetry_battery_{ago(5):%Y_%m}"
    assert conn.execute(f"SELECT * FROM {rel} ORDER BY 2, 1").fetchall() == want and len(want) == 30
    assert n(conn, "SELECT has_table_privilege('dashboard_ro', %s, 'SELECT')", rel)
    restore.unload(conn, BAT, ago(5))
    assert not db.exists(conn, rel)
    restore.load(cfg, conn, s3, BAT, ago(5), via="stream")
    restore.attach(conn, BAT, ago(5))
    assert pipeline.monthly(cfg, [BAT], s3, drive) == ([], []) and ago(5) in months(conn, BAT)


def test_wrong_device_clock_stays_put_and_does_not_block(cfg, conn, swapped, s3, drive):
    ingest(cfg, (date(2099, 1, 1), "UP3"))
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)
    assert errors == [] and n(conn, "SELECT count(*) FROM telemetry_can_unsorted") == 1


def test_only_one_run_at_a_time(cfg):
    with db.single_run(cfg.dsn):
        with pytest.raises(RuntimeError, match="in progress"):
            with db.single_run(cfg.dsn):
                pass


def test_one_table_at_a_time_with_old_months_straight_to_s3(cfg, conn, seed, s3, drive, ago, monkeypatch):
    for m in raw.legacy_months(conn, CAN):
        if m < ago(0): raw.backup_legacy_month(cfg, drive, CAN, m)
    cutover.build(conn, CAN, pipeline.cutoff(conn, cfg)); cutover.copy(conn, CAN)
    assert n(conn, "SELECT count(*) FROM telemetry_can_clean") == 4 * 60      # only the live months
    ingest(cfg, (ago(5) + timedelta(days=2), "LATE"))                         # old row before the swap
    cutover.swap(cfg, [CAN])
    assert raw.backup_legacy_month(cfg, drive, CAN, ago(5)) == "uploaded"     # now includes the late row
    assert db.cutover_at(conn, CAN) and not db.cutover_at(conn, BAT)
    assert not db.exists(conn, "public.telemetry_battery_legacy")             # the others are untouched
    assert cutover.verify(conn, [CAN]) == 0
    raw.backup_legacy_month(cfg, drive, CAN, ago(0))
    with pytest.raises(RuntimeError, match="not in S3 yet"):
        cutover.drop_legacy(cfg, conn, drive, CAN)
    _, errors = pipeline.monthly(cfg, [CAN], s3, drive)                       # must not archive a part-filled month
    assert errors and all("run 'backlog'" in e for e in errors)
    cfg.allow_drop = False
    with pytest.raises(RuntimeError, match="drops are off"):
        pipeline.backlog(cfg, conn, s3, drive, CAN)
    cfg.allow_drop = True
    monkeypatch.setattr(cutover, "CHUNK_PAGES", 1)                            # repeats fall in different chunks
    assert len(pipeline.backlog(cfg, conn, s3, drive, CAN)) == 2
    assert pipeline.backlog(cfg, conn, s3, drive, CAN) == []
    rows = conn.execute("SELECT row_count, status FROM iot_archive_log WHERE kind='clean' ORDER BY month").fetchall()
    assert rows == [(61, "dropped"), (60, "dropped")]
    cutover.drop_legacy(cfg, conn, drive, CAN)
    assert not db.exists(conn, "public.telemetry_can_legacy") and months(conn)[0] == ago(3)
    assert pipeline.monthly(cfg, [CAN], s3, drive) == ([], [])
    restore.load(cfg, conn, s3, CAN, ago(5), via="stream")
    # the next table then goes the same way, while the first is already live
    for m in raw.legacy_months(conn, BAT):
        if m < ago(0): raw.backup_legacy_month(cfg, drive, BAT, m)
    cutover.build(conn, BAT); cutover.copy(conn, BAT); cutover.swap(cfg, [BAT])
    assert cutover.verify(conn, [BAT]) == 0
