import io
import json
from pathlib import Path

import pandas as pd
from fastapi.testclient import TestClient

from datalake import api as lake_api
from warehouse.db import (
    build_dim_date_row,
    compute_alert_hash,
    derive_date_time_keys,
)
from warehouse.etl_loader import (
    WarehouseETLLoader,
    filter_unprocessed_objects,
)

INIT_SQL_PATH = Path(__file__).resolve().parents[1] / "warehouse" / "init.sql"


def test_init_sql_defines_star_schema_views_and_readonly_user():
    sql = INIT_SQL_PATH.read_text(encoding="utf-8")

    assert "CREATE SCHEMA IF NOT EXISTS dw;" in sql

    for table in [
        "dw.dim_road",
        "dw.dim_date",
        "dw.dim_time",
        "dw.dim_alert_type",
        "dw.fact_traffic_windows",
        "dw.fact_alerts",
        "dw.etl_watermarks",
    ]:
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql

    for view in [
        "dw.vw_gold_windows",
        "dw.vw_gold_summary",
        "dw.vw_alerts",
        "dw.vw_hourly_traffic_trends",
        "dw.vw_vehicle_mix",
    ]:
        assert f"CREATE OR REPLACE VIEW {view}" in sql

    assert sql.count("CREATE OR REPLACE VIEW dw.vw_vehicle_mix") == 1

    # PostgreSQL requires numeric casting before ROUND(value, digits)
    round_lines = [line.strip() for line in sql.splitlines() if "ROUND(" in line.upper()]
    assert round_lines
    for line in round_lines:
        assert "::numeric" in line, f"ROUND expression missing ::numeric cast: {line}"

    assert "CREATE ROLE bi_user WITH LOGIN PASSWORD 'bi_user_pass'" in sql
    assert "GRANT USAGE ON SCHEMA dw TO bi_user;" in sql
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA dw TO bi_user;" in sql


def test_derive_date_time_keys_and_dim_date_row():
    date_key, time_key = derive_date_time_keys("2026-11-22T14:35:00Z")
    assert date_key == 20261122
    assert time_key == 1435

    row = build_dim_date_row("2026-11-22T14:35:00+02:00")
    assert row[0] == 20261122
    assert str(row[1]) == "2026-11-22"
    assert row[2] == 2026
    assert row[3] == 11
    assert row[4] == 22
    assert row[5] == "Sunday"
    assert row[6] is True


def test_compute_alert_hash_deterministic_and_unique():
    a1 = {
        "alert_type": "congestion",
        "road": "Road_A",
        "window_start": "2026-11-22T14:00:00Z",
        "detected_at": "2026-11-22T14:01:05Z",
    }
    a2 = {
        "alert_type": " CONGESTION ",
        "road": "Road_A",
        "window_start": "2026-11-22T14:00:00Z",
        "detected_at": "2026-11-22T14:01:05Z",
    }
    a3 = {
        "alert_type": "HIGH_SPEED",
        "road": "Road_A",
        "event_id": "evt-99",
        "vehicle_id": "veh-1",
        "detected_at": "2026-11-22T14:01:05Z",
    }

    assert compute_alert_hash(a1) == compute_alert_hash(a2)
    assert len(compute_alert_hash(a1)) == 64
    assert compute_alert_hash(a1) != compute_alert_hash(a3)


def test_filter_unprocessed_objects_skips_watermarks():
    objs = [
        {"key": "gold/traffic_metrics/part-1.parquet"},
        {"key": "gold/traffic_metrics/part-2.parquet"},
        {"key": "alerts/congestion/part-1.json"},
    ]
    pending = filter_unprocessed_objects(objs, {"gold/traffic_metrics/part-1.parquet"})
    assert [o["key"] for o in pending] == [
        "gold/traffic_metrics/part-2.parquet",
        "alerts/congestion/part-1.json",
    ]


class _FakeBody:
    def __init__(self, data: bytes):
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakeS3:
    def __init__(self, payloads: dict):
        self._payloads = payloads

    def get_object(self, Bucket: str, Key: str):
        return {"Body": _FakeBody(self._payloads[Key])}


class _FakeLakeClient:
    def __init__(self, objects_by_prefix: dict, payloads: dict):
        self.bucket = "traffic-lake"
        self.objects_by_prefix = objects_by_prefix
        self.s3 = _FakeS3(payloads)

    def list_data_objects(self, prefix: str, suffix: str = ""):
        return self.objects_by_prefix.get(prefix, [])


class _FakeCursor:
    def __init__(self, loaded_keys: set, statements: list):
        self.loaded_keys = loaded_keys
        self.statements = statements
        self._last_rows = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql: str, params=None):
        self.statements.append((sql.strip(), params))
        if "FROM dw.etl_watermarks" in sql:
            self._last_rows = [(k,) for k in sorted(self.loaded_keys)]
        elif "FROM dw.dim_road" in sql:
            self._last_rows = [("Road_A", 1), ("Road_B", 2)]
        elif "FROM dw.dim_alert_type" in sql:
            self._last_rows = [("CONGESTION", 1), ("HIGH_SPEED", 2)]
        else:
            self._last_rows = []
            if "INSERT INTO dw.etl_watermarks" in sql and params:
                self.loaded_keys.add(params[0])

    def fetchall(self):
        return self._last_rows


class _FakeConn:
    def __init__(self, loaded_keys: set, statements: list):
        self.loaded_keys = loaded_keys
        self.statements = statements
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return _FakeCursor(self.loaded_keys, self.statements)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def test_etl_loader_sync_once_is_incremental_and_idempotent(monkeypatch):
    gold_df = pd.DataFrame([
        {
            "road": "Road_A",
            "window_start": "2026-11-22T10:00:00Z",
            "window_end": "2026-11-22T10:01:00Z",
            "vehicle_count": 12,
            "avg_speed": 22.5,
            "min_speed": 10.0,
            "max_speed": 45.0,
            "unique_vehicles": 9,
            "car_count": 8,
            "truck_count": 2,
            "bus_count": 1,
            "motorcycle_count": 1,
            "bicycle_count": 0,
        },
        {
            "road": "Road_B",
            "window_start": "2026-11-22T10:00:00Z",
            "window_end": "2026-11-22T10:01:00Z",
            "vehicle_count": 6,
            "avg_speed": 65.0,
            "min_speed": 40.0,
            "max_speed": 85.0,
            "unique_vehicles": 6,
            "car_count": 5,
            "truck_count": 1,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        },
    ])
    parquet_buf = io.BytesIO()
    gold_df.to_parquet(parquet_buf, index=False)

    alert_lines = "\n".join([
        json.dumps({
            "alert_type": "CONGESTION",
            "severity": "HIGH",
            "road": "Road_A",
            "vehicle_count": 12,
            "avg_speed": 22.5,
            "window_start": "2026-11-22T10:00:00Z",
            "window_end": "2026-11-22T10:01:00Z",
            "detected_at": "2026-11-22T10:01:02Z",
        }),
        json.dumps({
            "alert_type": "HIGH_SPEED",
            "severity": "CRITICAL",
            "event_id": "evt-500",
            "vehicle_id": "veh-77",
            "road": "Road_B",
            "vehicle_type": "car",
            "speed": 135.4,
            "detected_at": "2026-11-22T10:00:45Z",
        }),
    ]).encode("utf-8")

    gold_key = "gold/window_date=2026-11-22/part-000.parquet"
    alert_key = "alerts/congestion/part-000.json"

    fake_lake = _FakeLakeClient(
        objects_by_prefix={
            "gold/": [{"key": gold_key}],
            "alerts/": [{"key": alert_key}],
        },
        payloads={
            gold_key: parquet_buf.getvalue(),
            alert_key: alert_lines,
        },
    )

    loaded_keys = set()
    statements = []
    batch_calls = []

    def fake_execute_values(cur, sql, argslist):
        batch_calls.append((sql.strip(), list(argslist)))

    monkeypatch.setattr("warehouse.etl_loader.execute_values", fake_execute_values)

    loader = WarehouseETLLoader(
        lake_client=fake_lake,
        conn_factory=lambda: _FakeConn(loaded_keys, statements),
    )

    first = loader.sync_once()
    assert first == {
        "gold_files_synced": 1,
        "gold_rows_loaded": 2,
        "alert_files_synced": 1,
        "alert_rows_loaded": 2,
    }
    assert loaded_keys == {gold_key, alert_key}
    assert any("INSERT INTO dw.fact_traffic_windows" in sql for sql, _ in batch_calls)
    assert any("INSERT INTO dw.fact_alerts" in sql for sql, _ in batch_calls)

    # Re-running must skip both already-watermarked files
    second = loader.sync_once()
    assert second == {
        "gold_files_synced": 0,
        "gold_rows_loaded": 0,
        "alert_files_synced": 0,
        "alert_rows_loaded": 0,
    }


class _StubWarehouseClient:
    host = "traffic-warehouse"
    port = 5432
    dbname = "traffic_dw"

    def check_health(self):
        return True, "Connected to PostgreSQL DW"

    def get_stats(self):
        return {
            "fact_traffic_windows": 42,
            "fact_alerts": 7,
            "dim_road": 7,
            "dim_date": 3,
            "dim_time": 1440,
            "etl_watermarks": 12,
            "last_sync_at": "2026-11-22T10:05:00+00:00",
        }

    def query_gold_windows(self, road=None, limit=100):
        rows = [{"road": "Road_A", "avg_speed": 48.2, "vehicle_count": 10, "is_congested": False}]
        return [r for r in rows if not road or r["road"] == road][:limit]

    def query_gold_summary(self):
        return [{"road": "Road_A", "windows_count": 5, "total_vehicles": 50, "avg_speed": 48.2}]

    def query_alerts(self, alert_type=None, severity=None, limit=100):
        return [{"alert_type": "CONGESTION", "severity": "HIGH", "road": "Road_A"}]

    def query_hourly_trends(self, road=None, limit=200):
        return [{"road": "Road_A", "full_date": "2026-11-22", "hour": 10, "time_of_day_bucket": "Midday", "avg_speed": 48.2}]

    def query_vehicle_mix(self, road=None):
        return [{"road": "Road_A", "vehicle_type": "car", "total_count": 40}]


def test_api_warehouse_endpoints_and_routing(monkeypatch):
    monkeypatch.setattr(lake_api, "_get_warehouse", lambda: _StubWarehouseClient())
    monkeypatch.setattr(lake_api.DataLakeClient, "check_health", lambda self: (True, "OK"))

    client = TestClient(lake_api.app)

    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json()["warehouse_connected"] is True
    assert health_resp.json()["query_source"] == "warehouse"

    stats_resp = client.get("/warehouse/stats")
    assert stats_resp.status_code == 200
    assert stats_resp.json()["warehouse_connected"] is True
    assert stats_resp.json()["stats"]["fact_traffic_windows"] == 42

    windows_resp = client.get("/gold/windows?road=Road_A")
    assert windows_resp.status_code == 200
    assert windows_resp.json()["count"] == 1
    assert windows_resp.json()["data"][0]["is_congested"] is False

    trends_csv = client.get("/warehouse/hourly-trends?format=csv")
    assert trends_csv.status_code == 200
    assert "time_of_day_bucket" in trends_csv.text

    mix_resp = client.get("/warehouse/vehicle-mix")
    assert mix_resp.status_code == 200
    assert mix_resp.json()["data"][0]["vehicle_type"] == "car"
