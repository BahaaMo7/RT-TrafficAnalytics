from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("OutputViewer").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("=" * 80)
print("             SPARK STREAM ANALYTICS OUTPUT VIEWER")
print("=" * 80)

try:
    bronze_df = spark.read.json("data/bronze")
    b_count = bronze_df.count()
    print(f"\n[BRONZE LAYER] Total Raw Events: {b_count}")
    if b_count > 0:
        bronze_df.select("raw_value", "kafka_offset", "processed_at").show(3, truncate=80)
except Exception as e:
    print(f"\n[BRONZE LAYER] Not available: {e}")

try:
    gold_df = spark.read.parquet("data/gold")
    g_count = gold_df.count()
    print(f"\n[GOLD LAYER] Total Aggregated 1-Minute Windows: {g_count}")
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
    path = f"data/alerts/{folder}"
    try:
        alert_df = spark.read.json(path)
        a_count = alert_df.count()
        print(f"\n[ALERTS - {alert_name.upper()}] Total Triggered: {a_count}")
        if a_count > 0:
            alert_df.show(5, truncate=False)
    except Exception:
        print(f"\n[ALERTS - {alert_name.upper()}] None triggered yet.")

print("=" * 80)
