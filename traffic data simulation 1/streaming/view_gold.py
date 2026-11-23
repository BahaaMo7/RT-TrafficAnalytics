import sys
from pathlib import Path

current_dir = Path(__file__).resolve().parent
parent_dir = current_dir.parent
for p in (str(parent_dir), str(current_dir)):
    if p not in sys.path:
        sys.path.insert(0, p)

from streaming.spark_config import (
    ALERTS_PATH,
    BRONZE_PATH,
    GOLD_PATH,
    SILVER_PATH,
    STORAGE_BACKEND,
    create_spark_session,
    join_storage_path,
)

spark = create_spark_session("OutputViewer")
spark.sparkContext.setLogLevel("ERROR")

print("=" * 80)
print(f"       SPARK DATA LAKE OUTPUT VIEWER ({STORAGE_BACKEND.upper()})")
print("=" * 80)

try:
    bronze_df = spark.read.json(BRONZE_PATH)
    b_count = bronze_df.count()
    print(f"\n[BRONZE LAYER] ({BRONZE_PATH}) Total Raw Events: {b_count}")
    if b_count > 0:
        bronze_df.select("raw_value", "kafka_offset", "processed_at").show(3, truncate=80)
except Exception as e:
    print(f"\n[BRONZE LAYER] Not available: {e}")

try:
    silver_df = spark.read.parquet(SILVER_PATH)
    s_count = silver_df.count()
    print(f"\n[SILVER LAYER] ({SILVER_PATH}) Total Clean Events: {s_count}")
    if s_count > 0:
        silver_df.sort("event_timestamp", ascending=False).select(
            "event_id", "event_timestamp", "road", "vehicle_id", "vehicle_type", "speed"
        ).show(5, truncate=False)
except Exception as e:
    print(f"\n[SILVER LAYER] Not available: {e}")

try:
    gold_df = spark.read.parquet(GOLD_PATH)
    g_count = gold_df.count()
    print(f"\n[GOLD LAYER] ({GOLD_PATH}) Total Aggregated 1-Minute Windows: {g_count}")
    if g_count > 0:
        gold_df.sort("window_start", ascending=False).select(
            "road", "window_start", "window_end", "vehicle_count",
            "avg_speed", "min_speed", "max_speed", "car_count", "truck_count"
        ).show(10, truncate=False)
except Exception as e:
    print(f"\n[GOLD LAYER] Not available: {e}")

for alert_name, folder in [
    ("Congestion", "congestion"),
    ("High Speed", "high_speed"),
    ("Near Standstill", "standstill"),
]:
    path = join_storage_path(ALERTS_PATH, folder)
    try:
        alert_df = spark.read.json(path)
        a_count = alert_df.count()
        print(f"\n[ALERTS - {alert_name.upper()}] Total Triggered: {a_count}")
        if a_count > 0:
            alert_df.show(5, truncate=False)
    except Exception:
        print(f"\n[ALERTS - {alert_name.upper()}] None triggered yet.")

print("=" * 80)
