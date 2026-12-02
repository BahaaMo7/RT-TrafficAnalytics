import argparse
import json
import os
import sys
import time
import pandas as pd
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from datalake.lake_client import DataLakeClient
from warehouse.db import WarehouseQueryClient

DATA_DIR = PROJECT_ROOT / "data"


def print_header(title: str):
    print("\n" + "=" * 78)
    print(f"  {title.upper()}")
    print("=" * 78)


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _resolve_storage_mode(source_arg: str):
    if source_arg == "local":
        return "local", None, "Local filesystem (data/)"

    client = DataLakeClient()
    ok, msg = client.check_health()
    if ok:
        return "minio", client, msg
    if source_arg == "minio":
        return "minio_offline", client, msg
    return "local", None, f"MinIO offline ({msg}); showing local data/"


def get_kafka_info():
    try:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(
            bootstrap_servers="localhost:9092",
            consumer_timeout_ms=1000,
            request_timeout_ms=1500,
        )
        topics = consumer.topics()
        info = {}
        for t in ["traffic-events", "traffic-alerts"]:
            if t in topics:
                partitions = consumer.partitions_for_topic(t) or []
                total_messages = 0
                for p in partitions:
                    tp = TopicPartition(t, p)
                    consumer.assign([tp])
                    consumer.seek_to_end(tp)
                    total_messages += consumer.position(tp)
                info[t] = total_messages
            else:
                info[t] = "Topic Not Found"
        consumer.close()
        return True, info
    except Exception as e:
        return False, str(e)


def show_kafka_stage():
    print_header("Stage 1: Kafka Message Broker")
    is_online, info = get_kafka_info()
    if is_online:
        print("  Broker Status    : ONLINE (localhost:9092)")
        print(f"  traffic-events   : {info.get('traffic-events', 0)} messages received from Simulator")
        print(f"  traffic-alerts   : {info.get('traffic-alerts', 0)} messages published by Spark")
    else:
        print(f"  Broker Status    : OFFLINE or unreachable ({info})")


def show_simulator_stage():
    print_header("Stage 2: Python Simulator (Local CSV Sink)")
    csv_path = DATA_DIR / "traffic_events.csv"
    if csv_path.exists():
        try:
            import pandas as pd

            df = pd.read_csv(csv_path)
            print(f"  CSV File         : {csv_path.name}")
            print(f"  Total Rows       : {len(df)}")
            if not df.empty:
                latest = df.iloc[-1]
                print(
                    f"  Latest Event     : ID={str(latest.get('event_id', ''))[:8]}... | "
                    f"Road={latest.get('road')} | Type={latest.get('vehicle_type')} | "
                    f"Speed={latest.get('speed')} km/h"
                )
        except Exception as e:
            print(f"  CSV file exists but error reading: {e}")
    else:
        print(f"  CSV file not created yet ({csv_path})")


def show_datalake_stage(mode: str, client: Optional[DataLakeClient], status_msg: str):
    print_header("Stage 4: MinIO Data Lake Storage (S3 Object Store)")
    if mode == "minio" and client is not None:
        print(f"  Data Lake Status : ONLINE ({client.endpoint})")
        print(f"  Bucket           : s3://{client.bucket}")
        print("  Web Console UI   : http://localhost:9001")
        print("  Lake REST API    : http://localhost:8000/docs")
        stats = client.get_zone_stats()
        print("\n  Zone Inventory:")
        for zone_name, z in stats.items():
            print(
                f"    {zone_name:<18} | files: {z['file_count']:<4} | "
                f"size: {_format_bytes(z['total_bytes']):<9} | "
                f"updated: {z['latest_modified'] or 'empty'}"
            )
    elif mode == "minio_offline":
        print(f"  Data Lake Status : OFFLINE ({status_msg})")
    else:
        print(f"  Storage Mode     : {status_msg}")


def show_bronze_stage(mode: str, client: Optional[DataLakeClient]):
    print_header("Bronze Layer (Raw Ingest Archive)")
    if mode == "minio" and client is not None:
        objs = client.list_data_objects("bronze/", ".json")
        records = client.read_json_records("bronze/", max_files=25)
        print(f"  Location         : s3://{client.bucket}/bronze/")
        print(f"  Object Files     : {len(objs)}")
        print(f"  Latest Sample    : {len(records)} records (from newest files)")
    elif mode == "minio_offline":
        print("  MinIO is offline.")
        return
    else:
        bronze_dir = DATA_DIR / "bronze"
        json_files = list(bronze_dir.rglob("*.json")) if bronze_dir.exists() else []
        records = []
        for f in json_files:
            try:
                with open(f, "r", encoding="utf-8") as fp:
                    for line in fp:
                        line = line.strip()
                        if line:
                            records.append(json.loads(line))
            except Exception:
                pass
        print("  Location         : data/bronze/")
        print(f"  Raw Events Stored: {len(records)}")

    if records:
        records.sort(key=lambda r: str(r.get("processed_at") or ""))
        latest = records[-1]
        print("\n  Latest Raw Record:")
        print(f"    Raw Value     : {latest.get('raw_value')}")
        print(f"    Kafka Offset  : {latest.get('kafka_offset')}")
        print(f"    Processed At  : {latest.get('processed_at')}")


def show_silver_stage(mode: str, client: Optional[DataLakeClient]):
    print_header("Silver Layer (Cleaned Telemetry - Parquet)")
    import pandas as pd

    try:
        if mode == "minio" and client is not None:
            df = client.read_parquet_dataframe("silver/")
            location = f"s3://{client.bucket}/silver/"
        elif mode == "minio_offline":
            print("  MinIO is offline.")
            return
        else:
            silver_dir = DATA_DIR / "silver"
            if not silver_dir.exists():
                print("  Silver directory does not exist yet.")
                return
            df = pd.read_parquet(silver_dir)
            location = "data/silver/"

        print(f"  Location         : {location}")
        print(f"  Total Events     : {len(df)}")
        if not df.empty:
            if "event_timestamp" in df.columns:
                df = df.sort_values("event_timestamp")
            cols = [
                c for c in [
                    "event_timestamp", "road", "vehicle_id", "vehicle_type", "speed"
                ] if c in df.columns
            ]
            print("\n  Latest Cleaned Vehicle Events:")
            print(df[cols].tail(6).to_string(index=False))
    except Exception as e:
        print(f"  No Silver Parquet data available yet ({e})")


def show_gold_stage(mode: str, client: Optional[DataLakeClient]):
    print_header("Gold Layer (Aggregated KPIs - Parquet)")
    import pandas as pd

    try:
        if mode == "minio" and client is not None:
            df = client.read_parquet_dataframe("gold/")
            location = f"s3://{client.bucket}/gold/"
        elif mode == "minio_offline":
            print("  MinIO is offline.")
            return
        else:
            gold_dir = DATA_DIR / "gold"
            if not gold_dir.exists():
                print("  Gold directory does not exist yet.")
                return
            df = pd.read_parquet(gold_dir)
            location = "data/gold/"

        print(f"  Location         : {location}")
        print(f"  Total Windows    : {len(df)}")

        if not df.empty:
            if "window_start" in df.columns:
                df = df.sort_values("window_start")
            cols_to_show = [
                c for c in [
                    "road", "window_start", "window_end", "vehicle_count",
                    "avg_speed", "min_speed", "max_speed", "car_count", "truck_count"
                ] if c in df.columns
            ]
            print("\n  Latest Aggregated Traffic Windows:")
            print(df[cols_to_show].tail(8).to_string(index=False))
    except Exception as e:
        print(f"  No Gold Parquet data available yet ({e})")


def show_alerts_stage(mode: str, client: Optional[DataLakeClient]):
    print_header("Anomaly & Congestion Alerts")
    import pandas as pd

    alert_types = [
        ("Congestion", "congestion"),
        ("High Speed", "high_speed"),
        ("Near Standstill", "standstill"),
    ]

    if mode == "minio_offline":
        print("  MinIO is offline.")
        return

    if mode != "minio" and not (DATA_DIR / "alerts").exists():
        print("  No alerts directory found.")
        return

    total_alerts = 0
    for title, folder in alert_types:
        if mode == "minio" and client is not None:
            records = client.read_json_records(f"alerts/{folder}/")
        else:
            f_dir = DATA_DIR / "alerts" / folder
            files = list(f_dir.rglob("*.json")) if f_dir.exists() else []
            records = []
            for f in files:
                try:
                    with open(f, "r", encoding="utf-8") as fp:
                        for line in fp:
                            line = line.strip()
                            if line:
                                records.append(json.loads(line))
                except Exception:
                    pass

        total_alerts += len(records)
        print(f"\n  [{title.upper()}] Count: {len(records)}")
        if records:
            df = pd.DataFrame(records)
            if "detected_at" in df.columns:
                df = df.sort_values("detected_at")
            print(df.tail(3).to_string(index=False))

    if total_alerts == 0:
        print("\n  Status: No anomalies or congestion detected yet (all speeds normal).")


def run_dashboard(stage=None, source="auto"):
    mode, client, status_msg = _resolve_storage_mode(source)

    if stage == "kafka":
        show_kafka_stage()
    elif stage == "simulator":
        show_simulator_stage()
    elif stage == "datalake":
        show_datalake_stage(mode, client, status_msg)
    elif stage == "bronze":
        show_bronze_stage(mode, client)
    elif stage == "silver":
        show_silver_stage(mode, client)
    elif stage == "gold":
        show_gold_stage(mode, client)
    elif stage == "alerts":
        show_alerts_stage(mode, client)
    elif stage == "warehouse":
        show_warehouse_stage()
    else:
        show_kafka_stage()
        show_simulator_stage()
        show_datalake_stage(mode, client, status_msg)
        show_bronze_stage(mode, client)
        show_silver_stage(mode, client)
        show_gold_stage(mode, client)
        show_warehouse_stage()
        show_alerts_stage(mode, client)
    print("\n" + "=" * 78 + "\n")


def show_warehouse_stage():
    print_header("Stage 4.5: Data Warehouse (PostgreSQL Star Schema)")
    dw = WarehouseQueryClient()
    ok, msg = dw.check_health()
    print(f"  Status:   {msg}")
    if not ok:
        return

    stats = dw.get_stats()
    print(
        f"  Fact Tables:  fact_traffic_windows={stats.get('fact_traffic_windows', 0)} | "
        f"fact_alerts={stats.get('fact_alerts', 0)}"
    )
    print(
        f"  Dimensions:   dim_road={stats.get('dim_road', 0)} | "
        f"dim_date={stats.get('dim_date', 0)} | dim_time={stats.get('dim_time', 0)}"
    )
    print(
        f"  Watermarks:   {stats.get('etl_watermarks', 0)} files synced | "
        f"Last Sync: {stats.get('last_sync_at') or 'N/A'}"
    )

    summary = dw.query_gold_summary()
    if summary:
        print("\n  Road Summary (from dw.vw_gold_summary):")
        print(pd.DataFrame(summary).to_string(index=False))


def main():
    parser = argparse.ArgumentParser(
        description="Unified Pipeline Dashboard for Traffic Streaming & Data Lake Analytics"
    )
    parser.add_argument(
        "--stage",
        choices=["all", "kafka", "simulator", "datalake", "bronze", "silver", "gold", "warehouse", "alerts"],
        default="all",
        help="Specific pipeline stage to view (default: all)",
    )
    parser.add_argument(
        "--source",
        choices=["auto", "minio", "local"],
        default="auto",
        help="Data Lake source backend to query (default: auto)",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Continuously refresh and watch the dashboard live",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=5,
        help="Refresh interval in seconds when using --watch (default: 5)",
    )

    args = parser.parse_args()

    if args.watch:
        try:
            while True:
                os.system("cls" if os.name == "nt" else "clear")
                print(f"--- Traffic Analytics Live Dashboard (Refreshing every {args.interval}s, Ctrl+C to exit) ---")
                run_dashboard(args.stage, args.source)
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nDashboard exited.")
    else:
        run_dashboard(args.stage, args.source)


if __name__ == "__main__":
    main()
