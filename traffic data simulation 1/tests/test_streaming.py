import json
from datetime import datetime, timezone
import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.alert_stream import (
    build_congestion_alerts_dataframe,
    build_high_speed_alerts_dataframe,
    build_standstill_alerts_dataframe,
)
from streaming.bronze_stream import build_bronze_dataframe
from streaming.silver_gold_stream import (
    build_gold_dataframe,
    build_silver_dataframe,
)


@pytest.fixture(scope="session")
def spark():
    try:
        session = (
            SparkSession.builder.appName("StreamAnalyticsUnitTest")
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
    except Exception as e:
        pytest.skip(f"PySpark JVM gateway not available in this environment: {e}")
    yield session
    try:
        session.stop()
    except Exception:
        pass


def _create_mock_kafka_df(spark, events):
    kafka_schema = StructType([
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("timestampType", IntegerType(), True),
    ])

    rows = []
    now = datetime.now(timezone.utc)
    for idx, event in enumerate(events):
        payload_bytes = json.dumps(event).encode("utf-8")
        rows.append((None, payload_bytes, "traffic-events", 0, idx, now, 0))

    return spark.createDataFrame(rows, schema=kafka_schema)


def test_bronze_dataframe_structure(spark):
    sample_event = {
        "event_id": "test-001",
        "timestamp": "2026-11-06T10:00:00Z",
        "road": "Road_A",
        "vehicle_id": "VEH_0001",
        "vehicle_type": "Car",
        "speed": 80.0,
    }
    raw_df = _create_mock_kafka_df(spark, [sample_event])
    bronze_df = build_bronze_dataframe(raw_df)

    columns = bronze_df.columns
    assert "raw_value" in columns
    assert "kafka_partition" in columns
    assert "kafka_offset" in columns
    assert "processed_at" in columns
    assert "ingest_date" in columns

    first_row = bronze_df.first()
    assert "test-001" in first_row["raw_value"]
    assert first_row["kafka_offset"] == 0


def test_silver_dataframe_parsing(spark):
    sample_events = [
        {
            "event_id": "ev-01",
            "timestamp": "2026-11-06T10:00:00Z",
            "road": "Road_A",
            "vehicle_id": "VEH_0001",
            "vehicle_type": "Car",
            "speed": 65.5,
        },
        {
            "event_id": "ev-02",
            "timestamp": "2026-11-06T10:00:05Z",
            "road": "Road_B",
            "vehicle_id": "VEH_0002",
            "vehicle_type": "Truck",
            "speed": 45.0,
        },
    ]
    raw_df = _create_mock_kafka_df(spark, sample_events)
    silver_df = build_silver_dataframe(raw_df)

    assert silver_df.count() == 2
    row = silver_df.filter(silver_df.event_id == "ev-01").first()
    assert row["road"] == "Road_A"
    assert row["vehicle_type"] == "Car"
    assert row["speed"] == 65.5
    assert row["event_timestamp"] is not None
    assert row["event_date"] == "2026-11-06"


def test_gold_aggregation_metrics(spark):
    events = [
        {
            "event_id": f"ev-{i}",
            "timestamp": "2026-11-06T10:01:10Z",
            "road": "Road_A",
            "vehicle_id": f"VEH_{i}",
            "vehicle_type": "Car" if i % 2 == 0 else "Truck",
            "speed": 60.0 + (i * 2.0),
        }
        for i in range(10)
    ]
    raw_df = _create_mock_kafka_df(spark, events)
    silver_df = build_silver_dataframe(raw_df)
    gold_df = build_gold_dataframe(silver_df)

    result = gold_df.filter(gold_df.road == "Road_A").first()
    assert result is not None
    assert result["vehicle_count"] == 10
    assert result["car_count"] == 5
    assert result["truck_count"] == 5
    assert result["min_speed"] == 60.0
    assert result["max_speed"] == 78.0
    assert result["window_date"] == "2026-11-06"


def test_congestion_alert_detection(spark):
    congested_events = [
        {
            "event_id": f"cong-{i}",
            "timestamp": "2026-11-06T10:05:00Z",
            "road": "Road_C",
            "vehicle_id": f"VEH_{i}",
            "vehicle_type": "Car",
            "speed": 15.0,
        }
        for i in range(12)
    ]
    normal_events = [
        {
            "event_id": f"norm-{i}",
            "timestamp": "2026-11-06T10:05:00Z",
            "road": "Road_D",
            "vehicle_id": f"VEH_NORM_{i}",
            "vehicle_type": "Car",
            "speed": 75.0,
        }
        for i in range(12)
    ]

    raw_df = _create_mock_kafka_df(spark, congested_events + normal_events)
    silver_df = build_silver_dataframe(raw_df)
    alert_df = build_congestion_alerts_dataframe(silver_df)

    assert alert_df.count() == 1
    alert_row = alert_df.first()
    assert alert_row["road"] == "Road_C"
    assert alert_row["alert_type"] == "CONGESTION"
    assert alert_row["severity"] == "HIGH"


def test_high_speed_alert_detection(spark):
    events = [
        {
            "event_id": "spd-norm",
            "timestamp": "2026-11-06T10:00:00Z",
            "road": "Road_A",
            "vehicle_id": "VEH_001",
            "vehicle_type": "Car",
            "speed": 90.0,
        },
        {
            "event_id": "spd-warn",
            "timestamp": "2026-11-06T10:00:01Z",
            "road": "Road_B",
            "vehicle_id": "VEH_002",
            "vehicle_type": "Car",
            "speed": 135.0,
        },
        {
            "event_id": "spd-crit",
            "timestamp": "2026-11-06T10:00:02Z",
            "road": "Road_C",
            "vehicle_id": "VEH_003",
            "vehicle_type": "Motorcycle",
            "speed": 175.0,
        },
    ]

    raw_df = _create_mock_kafka_df(spark, events)
    silver_df = build_silver_dataframe(raw_df)
    high_speed_df = build_high_speed_alerts_dataframe(silver_df)

    assert high_speed_df.count() == 2
    warn_row = high_speed_df.filter(high_speed_df.event_id == "spd-warn").first()
    assert warn_row["severity"] == "WARNING"
    assert warn_row["speed"] == 135.0

    crit_row = high_speed_df.filter(high_speed_df.event_id == "spd-crit").first()
    assert crit_row["severity"] == "CRITICAL"
    assert crit_row["speed"] == 175.0


def test_standstill_alert_detection(spark):
    events = [
        {
            "event_id": "stand-car",
            "timestamp": "2026-11-06T10:00:00Z",
            "road": "Road_A",
            "vehicle_id": "VEH_001",
            "vehicle_type": "Car",
            "speed": 2.5,
        },
        {
            "event_id": "stand-bike",
            "timestamp": "2026-11-06T10:00:01Z",
            "road": "Road_B",
            "vehicle_id": "VEH_002",
            "vehicle_type": "Bicycle",
            "speed": 3.0,
        },
        {
            "event_id": "normal-car",
            "timestamp": "2026-11-06T10:00:02Z",
            "road": "Road_C",
            "vehicle_id": "VEH_003",
            "vehicle_type": "Car",
            "speed": 55.0,
        },
    ]

    raw_df = _create_mock_kafka_df(spark, events)
    silver_df = build_silver_dataframe(raw_df)
    standstill_df = build_standstill_alerts_dataframe(silver_df)

    assert standstill_df.count() == 1
    alert_row = standstill_df.first()
    assert alert_row["event_id"] == "stand-car"
    assert alert_row["alert_type"] == "NEAR_STANDSTILL"
