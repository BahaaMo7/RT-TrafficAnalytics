import io
import json
import os
from datetime import datetime, timezone

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from datalake import api as lake_api
from datalake.lake_client import DataLakeClient
from datalake.query_engine import DataLakeQueryEngine
from streaming.spark_config import get_s3a_spark_configs, join_storage_path


class _FakeBody:
    def __init__(self, data: bytes):
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakeS3Client:
    def __init__(self, objects=None, healthy=True):
        self.objects = objects or {}
        self.healthy = healthy

    def head_bucket(self, Bucket):
        if not self.healthy:
            raise RuntimeError("Connection refused")
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def list_objects_v2(self, Bucket, Prefix="", ContinuationToken=None):
        contents = []
        for key, (raw_bytes, last_mod) in sorted(self.objects.items()):
            if key.startswith(Prefix):
                contents.append(
                    {
                        "Key": key,
                        "Size": len(raw_bytes),
                        "LastModified": last_mod,
                    }
                )
        return {"Contents": contents, "IsTruncated": False}

    def get_object(self, Bucket, Key):
        raw_bytes, _ = self.objects[Key]
        return {"Body": _FakeBody(raw_bytes)}


def _parquet_bytes(rows) -> bytes:
    buf = io.BytesIO()
    pd.DataFrame(rows).to_parquet(buf, index=False)
    return buf.getvalue()


def test_join_storage_path_s3a_and_local():
    assert join_storage_path("s3a://traffic-lake/alerts", "congestion") == "s3a://traffic-lake/alerts/congestion"
    assert join_storage_path("s3a://traffic-lake/alerts/", "/high_speed") == "s3a://traffic-lake/alerts/high_speed"
    assert join_storage_path("data/alerts", "congestion") == os.path.join("data/alerts", "congestion")


def test_s3a_spark_configs_keys_and_path_style():
    cfg = get_s3a_spark_configs()
    assert cfg["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert cfg["spark.hadoop.fs.s3a.impl"] == "org.apache.hadoop.fs.s3a.S3AFileSystem"
    assert cfg["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert cfg["spark.hadoop.fs.s3a.aws.credentials.provider"] == "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    assert "spark.hadoop.fs.s3a.endpoint" in cfg
    assert "spark.hadoop.fs.s3a.access.key" in cfg
    assert "spark.hadoop.fs.s3a.secret.key" in cfg


def test_lake_client_list_filters_metadata_and_stats():
    now = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    fake_s3 = _FakeS3Client(
        objects={
            "gold/window_date=2026-11-20/_spark_metadata/0": (b"{}", now),
            "gold/_temporary/0/part-00000.parquet": (b"temp", now),
            "gold/_SUCCESS": (b"", now),
            "gold/window_date=2026-11-20/part-00000.snappy.parquet": (b"parquetdata", now),
            "alerts/congestion/part-00000.json": (b'{"alert_type":"CONGESTION"}\n', now),
            "bronze/ingest_date=2026-11-20/empty.json": (b"", now),
        }
    )
    client = DataLakeClient(s3_client=fake_s3, bucket="traffic-lake")

    ok, msg = client.check_health()
    assert ok is True
    assert "traffic-lake" in msg

    gold_objs = client.list_data_objects("gold/", ".parquet")
    assert len(gold_objs) == 1
    assert gold_objs[0]["key"] == "gold/window_date=2026-11-20/part-00000.snappy.parquet"

    stats = client.get_zone_stats()
    assert stats["gold"]["file_count"] == 1
    assert stats["gold"]["total_bytes"] == len(b"parquetdata")
    assert stats["alerts/congestion"]["file_count"] == 1
    assert stats["bronze"]["file_count"] == 0


def test_lake_client_read_parquet_and_json():
    now = datetime(2026, 11, 20, 12, 5, tzinfo=timezone.utc)
    gold_bytes = _parquet_bytes([
        {
            "road": "Road_A",
            "window_start": datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "vehicle_count": 5,
            "avg_speed": 65.0,
            "min_speed": 50.0,
            "max_speed": 80.0,
            "unique_vehicles": 5,
            "car_count": 3,
            "truck_count": 2,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        }
    ])
    alert_jsonl = (
        json.dumps({"alert_type": "HIGH_SPEED", "severity": "CRITICAL", "speed": 172.0, "detected_at": "2026-11-20T12:04:00Z"})
        + "\n"
    ).encode("utf-8")

    fake_s3 = _FakeS3Client(
        objects={
            "gold/window_date=2026-11-20/part-00000.snappy.parquet": (gold_bytes, now),
            "alerts/high_speed/part-00000.json": (alert_jsonl, now),
        }
    )
    client = DataLakeClient(s3_client=fake_s3, bucket="traffic-lake")

    df = client.read_parquet_dataframe("gold/")
    assert len(df) == 1
    assert df.iloc[0]["road"] == "Road_A"
    assert df.iloc[0]["window_date"] == "2026-11-20"

    alerts = client.read_json_records("alerts/high_speed/")
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "CRITICAL"


def test_query_engine_summary_and_filters():
    now = datetime(2026, 11, 20, 12, 10, tzinfo=timezone.utc)
    gold_bytes = _parquet_bytes([
        {
            "road": "Road_A",
            "window_start": datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "vehicle_count": 10,
            "avg_speed": 70.0,
            "min_speed": 50.0,
            "max_speed": 90.0,
            "unique_vehicles": 8,
            "car_count": 6,
            "truck_count": 4,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        },
        {
            "road": "Road_B",
            "window_start": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 2, tzinfo=timezone.utc),
            "vehicle_count": 12,
            "avg_speed": 20.0,
            "min_speed": 10.0,
            "max_speed": 30.0,
            "unique_vehicles": 11,
            "car_count": 8,
            "truck_count": 4,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        },
    ])
    silver_bytes = _parquet_bytes([
        {
            "event_id": "e-1",
            "event_timestamp": datetime(2026, 11, 20, 12, 0, 5, tzinfo=timezone.utc),
            "road": "Road_A",
            "vehicle_id": "VEH_1",
            "vehicle_type": "Car",
            "speed": 75.0,
        },
        {
            "event_id": "e-2",
            "event_timestamp": datetime(2026, 11, 20, 12, 0, 10, tzinfo=timezone.utc),
            "road": "Road_A",
            "vehicle_id": "VEH_2",
            "vehicle_type": "Truck",
            "speed": 55.0,
        },
    ])
    congestion_jsonl = json.dumps(
        {"alert_type": "CONGESTION", "severity": "HIGH", "road": "Road_B", "detected_at": "2026-11-20T12:03:00Z"}
    ).encode("utf-8")
    speed_jsonl = json.dumps(
        {"alert_type": "HIGH_SPEED", "severity": "CRITICAL", "road": "Road_A", "detected_at": "2026-11-20T12:05:00Z"}
    ).encode("utf-8")

    fake_s3 = _FakeS3Client(
        objects={
            "gold/window_date=2026-11-20/part-00000.parquet": (gold_bytes, now),
            "silver/event_date=2026-11-20/part-00000.parquet": (silver_bytes, now),
            "alerts/congestion/part-00000.json": (congestion_jsonl, now),
            "alerts/high_speed/part-00000.json": (speed_jsonl, now),
        }
    )
    engine = DataLakeQueryEngine(client=DataLakeClient(s3_client=fake_s3), use_duckdb=False)

    road_a_windows = engine.query_gold_windows(road="Road_A")
    assert len(road_a_windows) == 1
    assert road_a_windows[0]["vehicle_count"] == 10
    assert engine.query_gold_windows(road="Road_Z") == []

    summary = engine.query_gold_summary()
    assert len(summary) == 2
    assert summary[0]["road"] == "Road_A"
    assert summary[0]["total_vehicles"] == 10

    cars = engine.query_silver_events(road="Road_A", vehicle_type="Car")
    assert len(cars) == 1
    assert cars[0]["event_id"] == "e-1"

    critical_alerts = engine.query_alerts(severity="CRITICAL")
    assert len(critical_alerts) == 1
    assert critical_alerts[0]["alert_type"] == "HIGH_SPEED"


def test_api_endpoints_json_and_csv(monkeypatch):
    now = datetime(2026, 11, 20, 12, 15, tzinfo=timezone.utc)
    gold_bytes = _parquet_bytes([
        {
            "road": "Road_A",
            "window_start": datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "vehicle_count": 7,
            "avg_speed": 62.0,
            "min_speed": 48.0,
            "max_speed": 74.0,
            "unique_vehicles": 6,
            "car_count": 5,
            "truck_count": 2,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        },
        {
            "road": "Road_B",
            "window_start": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 2, tzinfo=timezone.utc),
            "vehicle_count": 4,
            "avg_speed": 80.0,
            "min_speed": 70.0,
            "max_speed": 90.0,
            "unique_vehicles": 4,
            "car_count": 4,
            "truck_count": 0,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        },
    ])
    silver_bytes = _parquet_bytes([
        {
            "event_id": "s-1",
            "event_timestamp": datetime(2026, 11, 20, 12, 0, 5, tzinfo=timezone.utc),
            "road": "Road_A",
            "vehicle_id": "VEH_1",
            "vehicle_type": "Car",
            "speed": 72.0,
        }
    ])
    alert_jsonl = json.dumps(
        {"alert_type": "NEAR_STANDSTILL", "severity": "WARNING", "road": "Road_A", "detected_at": "2026-11-20T12:04:00Z"}
    ).encode("utf-8")

    fake_s3 = _FakeS3Client(
        objects={
            "gold/window_date=2026-11-20/part-00000.parquet": (gold_bytes, now),
            "silver/event_date=2026-11-20/part-00000.parquet": (silver_bytes, now),
            "alerts/standstill/part-00000.json": (alert_jsonl, now),
        }
    )
    fake_client = DataLakeClient(endpoint="http://fake-minio:9000", bucket="traffic-lake", s3_client=fake_s3)
    fake_engine = DataLakeQueryEngine(client=fake_client, use_duckdb=False)

    monkeypatch.setattr(lake_api, "DataLakeClient", lambda: fake_client)
    monkeypatch.setattr(lake_api, "_get_engine", lambda: fake_engine)

    client = TestClient(lake_api.app)

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "healthy"
    assert r_health.json()["minio_connected"] is True

    r_stats = client.get("/lake/stats")
    assert r_stats.status_code == 200
    assert r_stats.json()["zones"]["gold"]["file_count"] == 1

    r_gold = client.get("/gold/windows")
    assert r_gold.status_code == 200
    assert r_gold.json()["count"] == 2

    r_gold_csv = client.get("/gold/windows?format=csv")
    assert r_gold_csv.status_code == 200
    assert "text/csv" in r_gold_csv.headers["content-type"]
    assert "road," in r_gold_csv.text

    r_summary = client.get("/gold/summary")
    assert r_summary.status_code == 200
    assert r_summary.json()["count"] == 2

    r_silver = client.get("/silver/events")
    assert r_silver.status_code == 200
    assert r_silver.json()["count"] == 1

    r_alerts = client.get("/alerts")
    assert r_alerts.status_code == 200
    assert r_alerts.json()["count"] == 1

    r_alerts_csv = client.get("/alerts?format=csv")
    assert r_alerts_csv.status_code == 200
    assert "NEAR_STANDSTILL" in r_alerts_csv.text


def test_query_engine_download_local_atomic_cache(tmp_path):
    now = datetime(2026, 11, 20, 12, 20, tzinfo=timezone.utc)
    gold_bytes = _parquet_bytes([
        {
            "road": "Road_C",
            "window_start": datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 20, 12, 1, tzinfo=timezone.utc),
            "vehicle_count": 3,
            "avg_speed": 55.0,
            "min_speed": 45.0,
            "max_speed": 65.0,
            "unique_vehicles": 3,
            "car_count": 3,
            "truck_count": 0,
            "bus_count": 0,
            "motorcycle_count": 0,
            "bicycle_count": 0,
        }
    ])
    key = "gold/window_date=2026-11-20/part-00000.snappy.parquet"

    class _CountingS3(_FakeS3Client):
        def __init__(self, objects):
            super().__init__(objects=objects)
            self.get_calls = 0

        def get_object(self, Bucket, Key):
            self.get_calls += 1
            return super().get_object(Bucket, Key)

    counting_s3 = _CountingS3(objects={key: (gold_bytes, now)})
    client = DataLakeClient(s3_client=counting_s3, bucket="traffic-lake")
    engine = DataLakeQueryEngine(client=client, use_duckdb=False, cache_dir=str(tmp_path))

    objs = client.list_data_objects("gold/", ".parquet")
    paths_first = engine._download_local(objs)
    assert len(paths_first) == 1
    assert "gold/window_date=2026-11-20/part-00000.snappy.parquet" in paths_first[0]
    assert counting_s3.get_calls == 1
    assert list(tmp_path.rglob("*.tmp")) == []

    # Second call should reuse cache with zero S3 get_object calls
    paths_second = engine._download_local(objs)
    assert paths_second == paths_first
    assert counting_s3.get_calls == 1
