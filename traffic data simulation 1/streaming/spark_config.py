import os
from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "traffic-events")
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "traffic-alerts")

BRONZE_PATH = os.getenv("BRONZE_OUTPUT_PATH", "data/bronze")
GOLD_PATH = os.getenv("GOLD_OUTPUT_PATH", "data/gold")
ALERTS_PATH = os.getenv("ALERTS_OUTPUT_PATH", "data/alerts")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE_PATH", "data/checkpoints")

BRONZE_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "bronze")
GOLD_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "gold")
ALERT_CONGESTION_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "alerts_congestion")
ALERT_HIGHSPEED_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "alerts_highspeed")
ALERT_STANDSTILL_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "alerts_standstill")

TRIGGER_INTERVAL = "30 seconds"
WINDOW_DURATION = "1 minute"
WATERMARK_DELAY = "2 minutes"

CONGESTION_SPEED_THRESHOLD = 25.0
CONGESTION_COUNT_THRESHOLD = 10
HIGH_SPEED_THRESHOLD = 120.0
CRITICAL_SPEED_THRESHOLD = 160.0
STANDSTILL_SPEED_THRESHOLD = 5.0

PRINT_CONSOLE_STREAM = os.getenv("PRINT_CONSOLE_STREAM", "false").lower() == "true"


def create_spark_session(app_name: str = "TrafficStreamAnalytics") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
