import csv
import io
import json
import zipfile

import psycopg
import pytest
from conftest import ingest

from iot_archiver import cutover, db, raw
from iot_archiver.tables import TABLES

CAN, BAT = TABLES["telemetry_can"], TABLES["telemetry_battery"]


def n(conn, q, *a):
    return conn.execute(q, a).fetchone()[0]


def test_original_zip_keeps_every_duplicate(cfg, conn, seed, drive, google, ago):
    raw.backup_legacy_month(cfg, drive, CAN, ago(2))
    f = next(i for i in google.items.values() if "data" in i)
    assert f["name"].endswith("_original.zip")
    with zipfile.ZipFile(io.BytesIO(f["data"])) as z:
        rows = list(csv.DictReader(io.TextIOWrapper(z.open(z.namelist()[0]), "utf-8", newline="")))
        assert json.loads(z.read("manifest.json"))["distinct_readings"] == 60
    assert len(rows) == 300                             # 3 vehicles x 20 readings x 5 copies
    assert json.loads(rows[0]["payload"])["n"] == 'a\nb,"c"'


def test_rerun_does_not_upload_twice(cfg, seed, drive, google, ago):
    raw.backup_legacy_month(cfg, drive, CAN, ago(2))
    ingest(cfg, (ago(2), "LATE"))
    assert raw.backup_legacy_month(cfg, drive, CAN, ago(2)).startswith("already on Drive")
    assert google.uploads == 1                          # late rows wait for the run after the swap


def test_corrupt_drive_copy_is_not_logged(cfg, conn, seed, drive, google, ago):
    google.corrupt = True
    with pytest.raises(RuntimeError, match="does not match"):
        raw.backup_legacy_month(cfg, drive, CAN, ago(2))
    assert n(conn, "SELECT count(*) FROM iot_archive_log") == 0


def test_drive_full_or_public_is_refused(cfg, seed, drive, google, ago):
    google.usage = google.limit
    with pytest.raises(RuntimeError, match="free"):
        raw.backup_legacy_month(cfg, drive, CAN, ago(2))
    google.usage = 0
    google.items["root"]["permissions"].append({"type": "anyone"})
    with pytest.raises(RuntimeError, match="open to anyone"):
        raw.backup_legacy_month(cfg, drive, CAN, ago(2))


def test_swap_removes_duplicates_and_merges_battery(cfg, conn, swapped):
    assert n(conn, "SELECT count(*) FROM telemetry_can") == 6 * 3 * 20
    assert n(conn, "SELECT count(*) FROM telemetry_battery") == 6 * 3 * 10
    # one copy had soh, the other voltage: the merged row has both
    assert n(conn, "SELECT count(*) FROM telemetry_battery WHERE soh_pct IS NULL OR pack_voltage IS NULL") == 0
    assert n(conn, "SELECT count(*) FROM telemetry_can_legacy") == 6 * 3 * 100
    assert conn.execute("SELECT parent_table FROM partman.part_config").fetchall() == [("public.alerts",)]
    for t in TABLES:                                      # the dashboards can still read
        assert n(conn, "SELECT has_table_privilege('dashboard_ro', %s, 'SELECT')", t)


def test_live_inserts_after_swap_are_unique_but_raw_keeps_repeats(cfg, conn, swapped, ago):
    ingest(cfg, *[(ago(0), "NEW")] * 4)
    assert n(conn, "SELECT count(*) FROM telemetry_can WHERE vehicleno='NEW'") == 1
    assert n(conn, "SELECT count(*) FROM iot_raw.telemetry_can") == 4   # and none of our bulk copies


def test_swap_refuses_without_drive_backup(cfg, conn, seed):
    ts = list(TABLES.values())
    for t in ts:
        cutover.build(conn, t); cutover.copy(conn, t)
    with pytest.raises(RuntimeError, match="not on Drive"):
        cutover.swap(cfg, ts)
    assert not db.exists(conn, "public.telemetry_can_legacy")


def test_failed_swap_changes_nothing(cfg, conn, seed, drive, ago, monkeypatch):
    ts = list(TABLES.values())
    for t in ts:
        for m in raw.legacy_months(conn, t):
            if m < ago(0): raw.backup_legacy_month(cfg, drive, t, m)
        cutover.build(conn, t); cutover.copy(conn, t)
    conn.execute("CREATE TABLE iot_raw.telemetry_fuel (x int)")      # last table collides
    with pytest.raises(psycopg.errors.DuplicateTable):
        cutover.swap(cfg, ts)
    assert not db.exists(conn, "public.telemetry_can_legacy") and db.exists(conn, "public.telemetry_can_clean")
    assert all(db.cutover_at(conn, t) is None for t in ts)


def test_rows_written_between_copy_and_swap_are_kept(cfg, conn, seed, drive, ago):
    ts = list(TABLES.values())
    for t in ts:
        for m in raw.legacy_months(conn, t):
            if m < ago(0): raw.backup_legacy_month(cfg, drive, t, m)
        cutover.build(conn, t); cutover.copy(conn, t)
    now = n(conn, "SELECT now()")
    ingest(cfg, (now, "DL 1"), (now, "BRAND-NEW"))
    ingest(cfg, (ago(2), "VERY-LATE"))                    # new row, old timestamp
    cutover.swap(cfg, ts)
    assert n(conn, "SELECT count(*) FROM telemetry_can WHERE vehicleno='VERY-LATE'") == 1
    conn.execute("DELETE FROM telemetry_can WHERE vehicleno='VERY-LATE'")   # as if it had landed in a reused gap
    assert n(conn, "SELECT count(*) FROM telemetry_can WHERE time=%s", now) == 2
    assert cutover.verify(conn, ts) == 1                  # caught
    assert db.get_setting(conn, "legacy_verified_at:telemetry_can") is None
    cutover.verify(conn, ts, fix=True)
    assert cutover.verify(conn, ts) == 0


def test_drop_legacy_needs_current_drive_copy(cfg, conn, swapped, drive, ago):
    with psycopg.connect(cfg.dsn, autocommit=True) as c:   # one more copy of an existing reading
        c.execute("INSERT INTO telemetry_can_legacy SELECT * FROM telemetry_can_legacy WHERE time=%s AND vehicleno='UP3' LIMIT 1", (ago(3),))
    with pytest.raises(RuntimeError, match="not fully on Drive"):
        cutover.drop_legacy(cfg, conn, drive, CAN)
    raw.backup_legacy_month(cfg, drive, CAN, ago(3))
    cutover.drop_legacy(cfg, conn, drive, CAN)
    assert not db.exists(conn, "public.telemetry_can_legacy")


def test_new_month_starting_after_the_copy_does_not_block_the_swap(cfg, conn, seed, drive, ago):
    ts = list(TABLES.values())
    with psycopg.connect(cfg.dsn, autocommit=True) as c:
        c.execute("DELETE FROM telemetry_can WHERE time >= %s", (ago(0),))
    for t in ts:
        for m in raw.legacy_months(conn, t):
            if m < ago(0): raw.backup_legacy_month(cfg, drive, t, m)
        cutover.build(conn, t); cutover.copy(conn, t)
    now = n(conn, "SELECT now()")
    ingest(cfg, (now, "DL 1"))
    cutover.swap(cfg, ts)
    assert n(conn, "SELECT count(*) FROM telemetry_can WHERE time=%s", now) == 1


def test_catch_up_reads_only_the_end_of_the_table(cfg, conn, seed):
    t = CAN
    conn.execute("""INSERT INTO telemetry_can SELECT now(), 'BULK' || i, jsonb_build_object('x', repeat('y', 1500))
                    FROM generate_series(1, 4000) i""")
    cutover.build(conn, t); cutover.copy(conn, t)
    conn.execute("DELETE FROM telemetry_can_clean WHERE vehicleno = 'BULK1'")   # far from the end
    now = n(conn, "SELECT now()")
    ingest(cfg, (now, "TAIL"))
    cutover._catch_up(conn, t)
    assert n(conn, "SELECT count(*) FROM telemetry_can_clean WHERE vehicleno = 'TAIL'") == 1
    assert n(conn, "SELECT count(*) FROM telemetry_can_clean WHERE vehicleno = 'BULK1'") == 0


def test_space_guard_stops_before_the_disk_grows(conn, monkeypatch):
    db.wait_for_space(conn)                               # not configured: no check
    monkeypatch.setenv("DB_DISK_GB", "10.05"); monkeypatch.setenv("DB_MIN_FREE_GB", "10")
    with pytest.raises(RuntimeError, match="must stay free"):
        db.wait_for_space(conn, tries=2, pause=0)
    monkeypatch.setenv("DB_DISK_GB", "1000")
    db.wait_for_space(conn)


def test_can_copy_in_small_chunks_resumes_and_loses_nothing(cfg, conn, seed, monkeypatch):
    monkeypatch.setattr(cutover, "CHUNK_PAGES", 2)
    cutover.build(conn, CAN)
    real, calls = cutover._copy, []

    def dies_on_third(*a):
        calls.append(a[-1])
        if len(calls) == 3: raise RuntimeError("killed")
        return real(*a)
    monkeypatch.setattr(cutover, "_copy", dies_on_third)
    with pytest.raises(RuntimeError, match="killed"):
        cutover.copy(conn, CAN)
    cutover.copy(conn, CAN)
    assert calls[3] == calls[2] and calls.count(calls[0]) == 1      # resumed, not restarted
    assert n(conn, "SELECT count(*) FROM telemetry_can_clean") == 6 * 60
    assert cutover.verify(conn, [CAN]) == 0
