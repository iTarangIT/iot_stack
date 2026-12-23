"""The battery sidecar must work both before and after the unique rule exists."""
import asyncio
import importlib.util
import os
from datetime import datetime, timezone

import pytest

asyncpg = pytest.importorskip("asyncpg")
pytest.importorskip("aiohttp")


def test_repeat_fills_missing_voltage_after_the_swap_only(cfg, conn, monkeypatch, swapped):
    for k in ("INTELLICAR_USERNAME", "INTELLICAR_PASSWORD", "PG_DSN"):
        monkeypatch.setenv(k, "x")
    path = os.path.join(os.path.dirname(__file__), "../../battery-sidecar/battery_backfill.py")
    spec = importlib.util.spec_from_file_location("sidecar", path)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    kv = dict(p.split("=", 1) for p in cfg.dsn.replace("options='-c timezone=UTC'", "").split())
    ms = int(datetime(2026, 12, 1, 5, tzinfo=timezone.utc).timestamp() * 1000)

    async def go():
        side = mod.Sidecar()
        side.pg = await asyncpg.create_pool(host=kv["host"], port=int(kv["port"]), user=kv["user"],
                                            database=kv["dbname"], min_size=1, max_size=1)
        await side.choose_on_conflict()
        merged = side.on_conflict
        await side.insert_battery("V", [{"time": ms, "soc": 50}])
        await side.insert_battery("V", [{"time": ms, "soc": 99, "battery_voltage": 52.5}])
        async with side.pg.acquire() as c:
            await c.execute("ALTER TABLE telemetry_battery RENAME TO b2")
            await c.execute("ALTER TABLE telemetry_battery_legacy RENAME TO telemetry_battery")
        await side.choose_on_conflict()
        await side.insert_battery("V", [{"time": ms, "soc": 1}])     # no unique rule: must not error
        await side.pg.close()
        return merged, side.on_conflict

    merged, plain = asyncio.run(go())
    assert "DO UPDATE" in merged and plain == "ON CONFLICT DO NOTHING"
    assert conn.execute("SELECT soc_pct, pack_voltage FROM b2 WHERE vehicleno='V'").fetchall() == [(50, 52.5)]
    assert conn.execute("SELECT count(*) FROM iot_raw.telemetry_battery WHERE vehicleno='V'").fetchone()[0] == 2
