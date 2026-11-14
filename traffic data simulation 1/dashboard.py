import argparse
import json
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DATA_DIR = PROJECT_ROOT / "data"


def print_header(title):
    print("\n" + "=" * 78)
    print(f"  {title.upper()}")
    print("=" * 78)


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
        print(f"  Broker Status    : ONLINE (localhost:9092)")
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
                print(f"  Latest Event     : ID={latest.get('event_id', '')[:8]}... | Road={latest.get('road')} | Type={latest.get('vehicle_type')} | Speed={latest.get('speed')} km/h")
        except Exception as e:
            print(f"  CSV file exists but error reading: {e}")
    else:
        print(f"  CSV file not created yet ({csv_path})")


def show_bronze_stage():
    print_header("Stage 3: Spark Bronze Layer (Raw Ingest Archive)")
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

    print(f"  Archive Location : data/bronze/")
    print(f"  Raw Events Stored: {len(records)}")
    if records:
        print("\n  Latest Raw Record:")
        latest = records[-1]
        print(f"    Raw Value     : {latest.get('raw_value')}")
        print(f"    Kafka Offset  : {latest.get('kafka_offset')}")
        print(f"    Processed At  : {latest.get('processed_at')}")


def show_gold_stage():
    print_header("Stage 4: Spark Gold Layer (Aggregated KPIs - Parquet)")
    gold_dir = DATA_DIR / "gold"
    if not gold_dir.exists():
        print("  Gold directory does not exist yet.")
        return

    try:
        import pandas as pd
        df = pd.read_parquet(gold_dir)
        print(f"  Location         : data/gold/")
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
        print(f"  Error reading Gold Parquet data: {e}")


def show_alerts_stage():
    print_header("Stage 5: Anomaly & Congestion Alerts")
    alerts_dir = DATA_DIR / "alerts"
    if not alerts_dir.exists():
        print("  No alerts directory found.")
        return

    alert_types = [
        ("Congestion", "congestion"),
        ("High Speed", "high_speed"),
        ("Near Standstill", "standstill"),
    ]

    total_alerts = 0
    for title, folder in alert_types:
        f_dir = alerts_dir / folder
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
            import pandas as pd
            df = pd.DataFrame(records)
            if "detected_at" in df.columns:
                df = df.sort_values("detected_at")
            print(df.tail(3).to_string(index=False))

    if total_alerts == 0:
        print("  Status: No anomalies or congestion detected yet (all speeds normal).")


def run_dashboard(stage=None):
    if stage == "kafka":
        show_kafka_stage()
    elif stage == "simulator":
        show_simulator_stage()
    elif stage == "bronze":
        show_bronze_stage()
    elif stage == "gold":
        show_gold_stage()
    elif stage == "alerts":
        show_alerts_stage()
    else:
        show_kafka_stage()
        show_simulator_stage()
        show_bronze_stage()
        show_gold_stage()
        show_alerts_stage()
    print("\n" + "=" * 78 + "\n")


def main():
    parser = argparse.ArgumentParser(
        description="Unified Pipeline Dashboard for Traffic Streaming Analytics"
    )
    parser.add_argument(
        "--stage",
        choices=["all", "kafka", "simulator", "bronze", "gold", "alerts"],
        default="all",
        help="Specific pipeline stage to view (default: all)",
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
                run_dashboard(args.stage)
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nDashboard exited.")
    else:
        run_dashboard(args.stage)


if __name__ == "__main__":
    main()
