import sys
from pathlib import Path

current_dir = Path(__file__).resolve().parent
parent_dir = current_dir.parent
for p in (str(parent_dir), str(current_dir)):
    if p not in sys.path:
        sys.path.insert(0, p)

from streaming.alert_stream import (
    start_congestion_alerts,
    start_high_speed_alerts,
    start_standstill_alerts,
)
from streaming.bronze_stream import start_bronze_stream
from streaming.silver_gold_stream import (
    build_silver_dataframe,
    start_gold_stream,
    start_silver_stream,
)
from streaming.spark_config import (
    ALERT_TOPIC,
    BRONZE_PATH,
    GOLD_PATH,
    INPUT_TOPIC,
    KAFKA_BOOTSTRAP,
    MINIO_ENDPOINT,
    PRINT_CONSOLE_STREAM,
    SILVER_PATH,
    STORAGE_BACKEND,
    TRIGGER_INTERVAL,
    create_spark_session,
)


def main():
    print("=" * 70)
    print("  TRAFFIC STREAM ANALYTICS ENGINE (PySpark Structured Streaming)")
    print("=" * 70)
    print(f"  Kafka Broker        : {KAFKA_BOOTSTRAP}")
    print(f"  Input Topic         : {INPUT_TOPIC}")
    print(f"  Alert Topic         : {ALERT_TOPIC}")
    print(f"  Storage Backend     : {STORAGE_BACKEND}")
    if STORAGE_BACKEND == "minio":
        print(f"  MinIO Endpoint      : {MINIO_ENDPOINT}")
    print(f"  Bronze Output (Raw) : {BRONZE_PATH}")
    print(f"  Silver Output       : {SILVER_PATH}")
    print(f"  Gold Output (KPIs)  : {GOLD_PATH}")
    print("=" * 70)

    spark = create_spark_session("TrafficStreamAnalytics")

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    silver_df = build_silver_dataframe(raw_kafka_df)

    active_queries = []

    print("[1/6] Launching Bronze stream (Raw JSON)...")
    active_queries.append(start_bronze_stream(raw_kafka_df))

    print("[2/6] Launching Silver stream (Cleaned Parquet)...")
    active_queries.append(start_silver_stream(silver_df))

    print("[3/6] Launching Gold stream (Aggregated KPIs to Parquet)...")
    active_queries.append(start_gold_stream(silver_df))

    print("[4/6] Launching Congestion detection alert stream...")
    active_queries.extend(start_congestion_alerts(silver_df, enable_kafka=True))

    print("[5/6] Launching High-speed anomaly alert stream...")
    active_queries.extend(start_high_speed_alerts(silver_df, enable_kafka=True))

    print("[6/6] Launching Near-standstill anomaly alert stream...")
    active_queries.extend(start_standstill_alerts(silver_df, enable_kafka=True))

    if PRINT_CONSOLE_STREAM:
        print("[+] Live Console stream enabled")
        console_query = (
            silver_df.writeStream.format("console")
            .outputMode("append")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .option("truncate", "false")
            .start()
        )
        active_queries.append(console_query)

    print("=" * 70)
    print(f"All {len(active_queries)} streaming queries are active.")
    print("Press Ctrl+C to stop the stream processor gracefully.")
    print("=" * 70)

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nTermination signal received. Stopping streaming queries...")
    finally:
        for q in active_queries:
            if q.isActive:
                q.stop()
        spark.stop()
        print("Traffic stream processor stopped cleanly.")


if __name__ == "__main__":
    main()
