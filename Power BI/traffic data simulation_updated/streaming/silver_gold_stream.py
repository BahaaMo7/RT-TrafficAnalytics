from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    approx_count_distinct,
    avg,
    col,
    count,
    current_timestamp,
    date_format,
    from_json,
    lit,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    sum as spark_sum,
    to_timestamp,
    when,
    window,
)
from pyspark.sql.streaming import StreamingQuery

from streaming.schemas import TRAFFIC_EVENT_SCHEMA
from streaming.spark_config import (
    GOLD_CHECKPOINT,
    GOLD_PATH,
    SILVER_CHECKPOINT,
    SILVER_PATH,
    TRIGGER_INTERVAL,
    WATERMARK_DELAY,
    WINDOW_DURATION,
)


def build_silver_dataframe(raw_kafka_df: DataFrame) -> DataFrame:
    value_str = raw_kafka_df.select(col("value").cast("string").alias("value_str"))

    parsed = value_str.select(
        from_json(col("value_str"), TRAFFIC_EVENT_SCHEMA).alias("data")
    ).select(
        col("data.event_id").alias("event_id"),
        to_timestamp(col("data.timestamp")).alias("event_timestamp"),
        col("data.road").alias("road"),
        col("data.vehicle_id").alias("vehicle_id"),
        col("data.vehicle_type").alias("vehicle_type"),
        col("data.speed").alias("speed"),
        current_timestamp().alias("processed_at"),
    )

    valid = parsed.filter(
        col("event_id").isNotNull()
        & col("event_timestamp").isNotNull()
        & col("road").isNotNull()
        & col("speed").isNotNull()
    )
    return valid.withColumn("event_date", date_format(col("event_timestamp"), "yyyy-MM-dd"))


def start_silver_stream(silver_df: DataFrame) -> StreamingQuery:
    return (
        silver_df.writeStream.format("parquet")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .partitionBy("event_date")
        .start(SILVER_PATH)
    )


def build_gold_dataframe(silver_df: DataFrame) -> DataFrame:
    watermarked = silver_df.withWatermark("event_timestamp", WATERMARK_DELAY)

    return (
        watermarked.groupBy(
            col("road"),
            window(col("event_timestamp"), WINDOW_DURATION),
        )
        .agg(
            count(lit(1)).alias("vehicle_count"),
            spark_round(avg(col("speed")), 1).alias("avg_speed"),
            spark_round(spark_min(col("speed")), 1).alias("min_speed"),
            spark_round(spark_max(col("speed")), 1).alias("max_speed"),
            approx_count_distinct(col("vehicle_id")).alias("unique_vehicles"),
            spark_sum(when(col("vehicle_type") == "Car", 1).otherwise(0)).alias("car_count"),
            spark_sum(when(col("vehicle_type") == "Truck", 1).otherwise(0)).alias("truck_count"),
            spark_sum(when(col("vehicle_type") == "Bus", 1).otherwise(0)).alias("bus_count"),
            spark_sum(when(col("vehicle_type") == "Motorcycle", 1).otherwise(0)).alias("motorcycle_count"),
            spark_sum(when(col("vehicle_type") == "Bicycle", 1).otherwise(0)).alias("bicycle_count"),
        )
        .select(
            col("road"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("vehicle_count"),
            col("avg_speed"),
            col("min_speed"),
            col("max_speed"),
            col("unique_vehicles"),
            col("car_count"),
            col("truck_count"),
            col("bus_count"),
            col("motorcycle_count"),
            col("bicycle_count"),
            date_format(col("window.start"), "yyyy-MM-dd").alias("window_date"),
        )
    )


def start_gold_stream(silver_df: DataFrame) -> StreamingQuery:
    gold_df = build_gold_dataframe(silver_df)

    return (
        gold_df.writeStream.format("parquet")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", GOLD_CHECKPOINT)
        .partitionBy("window_date")
        .start(GOLD_PATH)
    )
