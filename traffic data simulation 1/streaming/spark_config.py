import os
from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "traffic-events")
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "traffic-alerts")

STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local").lower()
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
DATALAKE_BUCKET = os.getenv("DATALAKE_BUCKET", "traffic-lake")

BRONZE_PATH = os.getenv("BRONZE_OUTPUT_PATH", "data/bronze")
SILVER_PATH = os.getenv("SILVER_OUTPUT_PATH", "data/silver")
GOLD_PATH = os.getenv("GOLD_OUTPUT_PATH", "data/gold")
ALERTS_PATH = os.getenv("ALERTS_OUTPUT_PATH", "data/alerts")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE_PATH", "data/checkpoints")

BRONZE_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "bronze")
SILVER_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "silver")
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


def join_storage_path(base: str, child: str) -> str:
    # Preserve POSIX slashes for S3A/object URLs regardless of host OS
    if base.startswith(("s3a://", "s3://", "http://", "https://")):
        return f"{base.rstrip('/')}/{child.lstrip('/')}"
    return os.path.join(base, child)


def get_s3a_spark_configs() -> dict:
    return {
        "spark.hadoop.fs.s3a.endpoint": MINIO_ENDPOINT,
        "spark.hadoop.fs.s3a.access.key": MINIO_ACCESS_KEY,
        "spark.hadoop.fs.s3a.secret.key": MINIO_SECRET_KEY,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.fast.upload": "true",
    }


def create_spark_session(app_name: str = "TrafficStreamAnalytics") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    )

    if STORAGE_BACKEND == "minio":
        for key, value in get_s3a_spark_configs().items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
