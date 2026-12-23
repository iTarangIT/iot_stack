"""The four archived tables, and how repeats of one reading are merged."""
from __future__ import annotations

from dataclasses import dataclass


BOOLS = frozenset({"charging", "ignition", "gps_fix"})


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[str, ...]      # physical order

    @property
    def cols(self) -> str:
        return ", ".join(self.columns)

    def dedup_sql(self, source: str, where: str) -> str:
        """One row per (vehicleno, time), with _n = copies and _conflict = copies disagree.

        Reads the source in one sequential pass. Going vehicle by vehicle through the
        index costs a disk read per row, which is about 20 hours for telemetry_can.
        """
        if self.name == "telemetry_can":
            # Copies are identical in practice. pg_column_size reads the size without
            # unpacking the payload, so it is a cheap test for ones that are not; the
            # fullest payload wins, then the first one stored.
            return f"""
                SELECT DISTINCT ON (vehicleno, time) {self.cols},
                       count(*) OVER w AS _n,
                       (min(pg_column_size(payload)) OVER w
                        <> max(pg_column_size(payload)) OVER w) AS _conflict
                FROM {source} WHERE {where}
                WINDOW w AS (PARTITION BY vehicleno, time)
                ORDER BY vehicleno, time, pg_column_size(payload) DESC, ctid"""
        # Column tables: battery repeats differ in what they carry (only one copy has the
        # voltage). max() ignores empty values, so the merged row has every value present.
        values = [c for c in self.columns if c not in ("time", "vehicleno")]
        low = lambda c: f"bool_and({c})" if c in BOOLS else f"min({c})"    # noqa: E731
        high = lambda c: f"bool_or({c})" if c in BOOLS else f"max({c})"    # noqa: E731
        merged = ", ".join(f"{high(c)} AS {c}" for c in values)
        differs = " OR ".join(f"coalesce({low(c)} <> {high(c)}, false)" for c in values)
        return f"""
            SELECT time, vehicleno, {merged}, count(*) AS _n, ({differs}) AS _conflict
            FROM {source} WHERE {where}
            GROUP BY vehicleno, time ORDER BY vehicleno, time"""

    def merge_on_conflict(self) -> str:
        if self.name == "telemetry_can":
            return "ON CONFLICT (vehicleno, time) DO NOTHING"
        values = [c for c in self.columns if c not in ("time", "vehicleno")]
        sets = ", ".join(f"{c} = COALESCE(t.{c}, EXCLUDED.{c})" for c in values)
        return f"ON CONFLICT (vehicleno, time) DO UPDATE SET {sets}"


TABLES: dict[str, Table] = {t.name: t for t in (
    Table("telemetry_can", ("time", "vehicleno", "payload")),
    Table("telemetry_battery", ("time", "vehicleno", "soc_pct", "soh_pct", "pack_voltage",
                                "pack_current", "pack_temp_c", "cell_min_mv", "cell_max_mv", "charging")),
    Table("telemetry_gps", ("time", "vehicleno", "lat", "lon", "speed_kph", "heading",
                            "ignition", "gps_fix", "ext_voltage")),
    Table("telemetry_fuel", ("time", "vehicleno", "fuel_pct", "range_km", "fuel_volts", "consumption")),
)}
