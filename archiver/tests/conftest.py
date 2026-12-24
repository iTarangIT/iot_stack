"""A real throwaway Postgres (PG_BIN), moto for S3, and an in-memory Google Drive."""
import copy
import hashlib
import os
import socket
import subprocess
import uuid

import boto3
import psycopg
import pytest
from moto import mock_aws

from iot_archiver import cutover, db, raw
from iot_archiver.config import Config
from iot_archiver.drive import FOLDER, Drive
from iot_archiver.s3 import S3
from iot_archiver.tables import TABLES

BIN = os.environ.get("PG_BIN", "")


def _exe(name):
    return os.path.join(BIN, name) if BIN else name


@pytest.fixture(scope="session")
def server(tmp_path_factory):
    d = str(tmp_path_factory.mktemp("pg") / "data")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    subprocess.run([_exe("initdb"), "-D", d, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C"],
                   check=True, stdout=subprocess.DEVNULL)
    subprocess.run([_exe("pg_ctl"), "-D", d, "-w", "-l", d + ".log", "-o",
                    f"-p {port} -c listen_addresses=127.0.0.1 -c fsync=off", "start"],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    yield f"host=127.0.0.1 port={port} user=postgres options='-c timezone=UTC'"
    subprocess.run([_exe("pg_ctl"), "-D", d, "-m", "immediate", "stop"], stdout=subprocess.DEVNULL)


LEGACY = """
CREATE TABLE telemetry_can (time timestamptz NOT NULL, vehicleno text NOT NULL, payload jsonb NOT NULL) PARTITION BY RANGE (time);
CREATE TABLE telemetry_battery (time timestamptz NOT NULL, vehicleno text NOT NULL, soc_pct real, soh_pct real, pack_voltage real,
  pack_current real, pack_temp_c real, cell_min_mv real, cell_max_mv real, charging boolean) PARTITION BY RANGE (time);
CREATE TABLE telemetry_gps (time timestamptz NOT NULL, vehicleno text NOT NULL, lat float8, lon float8, speed_kph real, heading real,
  ignition boolean, gps_fix boolean, ext_voltage real) PARTITION BY RANGE (time);
CREATE TABLE telemetry_fuel (time timestamptz NOT NULL, vehicleno text NOT NULL, fuel_pct real, range_km real, fuel_volts real,
  consumption real) PARTITION BY RANGE (time);
CREATE SCHEMA partman; CREATE TABLE partman.part_config (parent_table text, retention text);
INSERT INTO partman.part_config VALUES ('public.telemetry_can', NULL), ('public.alerts', '365 days');
"""


ENV = {"KEEP_MONTHS": "3", "ARCHIVE_ALLOW_DROP": "1", "ARCHIVE_S3_BUCKET": "arch", "DRIVE_FOLDER_ID": "root",
       "AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x"}
MIGRATION = os.path.join(os.path.dirname(__file__), "../migrations/001_archive_schema.sql")


def make_db(server, template=None):
    name = "t" + uuid.uuid4().hex[:10]
    with psycopg.connect(server + " dbname=postgres", autocommit=True) as c:
        c.execute(f"CREATE DATABASE {name}" + (f" TEMPLATE {template}" if template else ""))
    return name


@pytest.fixture(scope="session")
def templates(server, tmp_path_factory):
    """Two databases built once and cloned per test: seeded, and seeded + swapped."""
    os.environ.update(ENV, WORK_DIR=str(tmp_path_factory.mktemp("w")))
    with psycopg.connect(server + " dbname=postgres", autocommit=True) as c:
        c.execute("CREATE ROLE dashboard_ro")
    seeded = make_db(server)
    os.environ["IOT_PG_DSN"] = f"{server} dbname={seeded}"
    with psycopg.connect(os.environ["IOT_PG_DSN"], autocommit=True) as c:
        c.execute(LEGACY)
        for t in TABLES:
            c.execute(f"CREATE TABLE {t}_default PARTITION OF {t} DEFAULT")
            c.execute(f"CREATE INDEX ON {t} (vehicleno, time DESC)")
            c.execute(f"GRANT SELECT ON {t} TO dashboard_ro")
        with open(MIGRATION, encoding="utf-8") as f:
            c.execute(f.read())
        fill(c)
    done = make_db(server, seeded)
    os.environ["IOT_PG_DSN"] = f"{server} dbname={done}"
    google = FakeGoogle()
    cfg = Config()
    do_swap(cfg, Drive(cfg, google))
    return seeded, done, google


@pytest.fixture
def cfg(server, templates, request, tmp_path, monkeypatch):
    swapped = "swapped" in request.fixturenames
    monkeypatch.setenv("IOT_PG_DSN", f"{server} dbname={make_db(server, templates[1 if swapped else 0])}")
    monkeypatch.setenv("WORK_DIR", str(tmp_path / "work"))
    return Config()


@pytest.fixture
def conn(cfg):
    with db.connect(cfg.dsn) as c:
        yield c


class FakeGoogle:
    """The few Drive v3 calls the archiver makes, with Google's own MD5 of the stored bytes."""
    def __init__(self):
        self.items = {"root": {"id": "root", "name": "IOT_DB", "mimeType": FOLDER, "permissions": [{"type": "user"}]}}
        self.limit, self.usage, self.uploads, self.corrupt = 400 * 10**9, 0, 0, False

    def about(self): return self
    def files(self): return self
    def execute(self, num_retries=0): return self._r

    def _ret(self, r):
        class R:
            def execute(_, num_retries=0): return r
        return R()

    def get(self, fileId=None, fields=""):
        if fileId is None:
            return self._ret({"user": {"emailAddress": "a@b"}, "storageQuota": {"limit": str(self.limit), "usage": str(self.usage)}})
        return self._ret(self.items[fileId])

    def list(self, q, fields, pageSize):
        def hit(i):
            parent = i.get("parents", [None])[0]
            if f"'{parent}' in parents" not in q: return False
            if "appProperties" in q: return any(f"value='{v}'" in q for v in i.get("appProperties", {}).values())
            return f"name = '{i['name']}'" in q and i["mimeType"] == FOLDER
        return self._ret({"files": [i for i in self.items.values() if hit(i)]})

    def create(self, body, fields, media_body=None):
        i = {"id": uuid.uuid4().hex, "mimeType": body.get("mimeType", "application/zip"), **body}
        if media_body is None:
            self.items[i["id"]] = i
            return self._ret(i)
        data = media_body.getbytes(0, media_body.size())
        media_body.stream().close()
        if self.corrupt: data = data[:-1]
        i |= {"data": data, "md5Checksum": hashlib.md5(data).hexdigest(), "size": str(len(data))}
        outer = self
        class Req:
            def next_chunk(_, num_retries=0):
                outer.items[i["id"]] = i; outer.uploads += 1
                return None, i
        return Req()


@pytest.fixture
def google(templates, request):
    return copy.deepcopy(templates[2]) if "swapped" in request.fixturenames else FakeGoogle()


@pytest.fixture
def drive(cfg, google):
    return Drive(cfg, google)


@pytest.fixture
def s3(cfg):
    with mock_aws():
        boto3.client("s3", region_name="ap-south-1").create_bucket(
            Bucket="arch", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        yield S3(cfg)


@pytest.fixture
def ago(conn):
    now = db.db_month(conn)
    return lambda n: db.month_add(now, -n)


def fill(c):
    """6 months, 3 vehicles, with exact CAN repeats and battery copies that differ."""
    now = db.db_month(c)
    for m in (db.month_add(now, -k) for k in range(6)):
        for v in ("DL 1", "it's-2", "UP3"):
            c.execute("""INSERT INTO telemetry_can SELECT %s::date + i*interval '1 minute', %s,
                         jsonb_build_object('soc', jsonb_build_object('value', i), 'n', E'a\nb,"c"')
                         FROM generate_series(0,19) i, generate_series(1,5)""", (m, v))
            c.execute("""INSERT INTO telemetry_battery (time, vehicleno, soc_pct, soh_pct)
                         SELECT %s::date + i*interval '30 s', %s, i, 100 FROM generate_series(0,9) i""", (m, v))
            c.execute("""INSERT INTO telemetry_battery (time, vehicleno, soc_pct, pack_voltage)
                         SELECT %s::date + i*interval '30 s', %s, i, 51.2 + i FROM generate_series(0,9) i""", (m, v))
            c.execute("""INSERT INTO telemetry_gps (time, vehicleno, lat, lon) SELECT %s::date + i*interval '1 minute', %s,
                         28.123456789012, 77.1 FROM generate_series(0,9) i, generate_series(1,2)""", (m, v))


def do_swap(cfg, drive):
    """Everything up to and including the swap, as the runbook does it."""
    ts = list(TABLES.values())
    with db.connect(cfg.dsn) as conn:
        for t in ts:
            for m in raw.legacy_months(conn, t):
                if m < db.db_month(conn):
                    raw.backup_legacy_month(cfg, drive, t, m)
            cutover.build(conn, t); cutover.copy(conn, t)
        assert cutover.verify(conn, ts) == 0
        cutover.swap(cfg, ts)
        assert cutover.verify(conn, ts) == 0
        for t in ts:
            for m in raw.legacy_months(conn, t):
                raw.backup_legacy_month(cfg, drive, t, m)


@pytest.fixture
def seed(cfg):
    """Marker: the seeded database (cfg clones it)."""


@pytest.fixture
def swapped(cfg):
    """Marker: the swapped database (cfg clones it)."""


def ingest(cfg, *rows):
    """Insert the way the poller does: a plain connection and ON CONFLICT DO NOTHING."""
    with psycopg.connect(cfg.dsn, autocommit=True) as c:
        for time, v in rows:
            c.execute("INSERT INTO telemetry_can (time, vehicleno, payload) VALUES (%s,%s,'{\"a\": 1}') ON CONFLICT DO NOTHING", (time, v))
