from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    lit,
    round as spark_round,
    struct,
    to_json,
    when,
    window,
)
from pyspark.sql.streaming import StreamingQuery

from streaming.spark_config import (
    ALERT_CONGESTION_CHECKPOINT,
    ALERT_HIGHSPEED_CHECKPOINT,
    ALERT_STANDSTILL_CHECKPOINT,
    ALERT_TOPIC,
    ALERTS_PATH,
    CONGESTION_COUNT_THRESHOLD,
    CONGESTION_SPEED_THRESHOLD,
    CRITICAL_SPEED_THRESHOLD,
    HIGH_SPEED_THRESHOLD,
    KAFKA_BOOTSTRAP,
    STANDSTILL_SPEED_THRESHOLD,
    TRIGGER_INTERVAL,
    WATERMARK_DELAY,
    WINDOW_DURATION,
    join_storage_path,
)


def build_congestion_alerts_dataframe(silver_df: DataFrame) -> DataFrame:
    watermarked = silver_df.withWatermark("event_timestamp", WATERMARK_DELAY)

    return (
        watermarked.groupBy(
            col("road"),
            window(col("event_timestamp"), WINDOW_DURATION),
        )
        .agg(
            count(lit(1)).alias("vehicle_count"),
            spark_round(avg(col("speed")), 1).alias("avg_speed"),
        )
        .filter(
            (col("avg_speed") < CONGESTION_SPEED_THRESHOLD)
            & (col("vehicle_count") > CONGESTION_COUNT_THRESHOLD)
        )
        .select(
            lit("CONGESTION").alias("alert_type"),
            lit("HIGH").alias("severity"),
            col("road"),
            col("vehicle_count"),
            col("avg_speed"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            current_timestamp().alias("detected_at"),
        )
    )


def build_high_speed_alerts_dataframe(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.filter(col("speed") > HIGH_SPEED_THRESHOLD)
        .select(
            lit("HIGH_SPEED").alias("alert_type"),
            when(col("speed") > CRITICAL_SPEED_THRESHOLD, lit("CRITICAL"))
            .otherwise(lit("WARNING"))
            .alias("severity"),
            col("event_id"),
            col("vehicle_id"),
            col("road"),
            col("vehicle_type"),
            col("speed"),
            col("event_timestamp"),
            current_timestamp().alias("detected_at"),
        )
    )


def build_standstill_alerts_dataframe(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.filter(
            (col("speed") < STANDSTILL_SPEED_THRESHOLD)
            & (col("vehicle_type") != "Bicycle")
        )
        .select(
            lit("NEAR_STANDSTILL").alias("alert_type"),
            lit("WARNING").alias("severity"),
            col("event_id"),
            col("vehicle_id"),
            col("road"),
            col("vehicle_type"),
            col("speed"),
            col("event_timestamp"),
            current_timestamp().alias("detected_at"),
        )
    )


def _start_dual_sinks(
    alert_df: DataFrame,
    checkpoint_base: str,
    subfolder_name: str,
    enable_kafka: bool = True,
) -> List[StreamingQuery]:
    queries: List[StreamingQuery] = []

    file_path = join_storage_path(ALERTS_PATH, subfolder_name)
    file_checkpoint = f"{checkpoint_base}_file"
    file_query = (
        alert_df.writeStream.format("json")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", file_checkpoint)
        .start(file_path)
    )
    queries.append(file_query)

    if enable_kafka and KAFKA_BOOTSTRAP:
        kafka_payload_df = alert_df.select(
            to_json(struct(*[col(c) for c in alert_df.columns])).alias("value")
        )
        kafka_checkpoint = f"{checkpoint_base}_kafka"
        kafka_query = (
            kafka_payload_df.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("topic", ALERT_TOPIC)
            .option("checkpointLocation", kafka_checkpoint)
            .outputMode("append")
            .start()
        )
        queries.append(kafka_query)

    return queries


def start_congestion_alerts(silver_df: DataFrame, enable_kafka: bool = True) -> List[StreamingQuery]:
    df = build_congestion_alerts_dataframe(silver_df)
    return _start_dual_sinks(df, ALERT_CONGESTION_CHECKPOINT, "congestion", enable_kafka)


def start_high_speed_alerts(silver_df: DataFrame, enable_kafka: bool = True) -> List[StreamingQuery]:
    df = build_high_speed_alerts_dataframe(silver_df)
    return _start_dual_sinks(df, ALERT_HIGHSPEED_CHECKPOINT, "high_speed", enable_kafka)


def start_standstill_alerts(silver_df: DataFrame, enable_kafka: bool = True) -> List[StreamingQuery]:
    df = build_standstill_alerts_dataframe(silver_df)
    return _start_dual_sinks(df, ALERT_STANDSTILL_CHECKPOINT, "standstill", enable_kafka)
