from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, date_format
from pyspark.sql.streaming import StreamingQuery

from streaming.spark_config import (
    BRONZE_CHECKPOINT,
    BRONZE_PATH,
    TRIGGER_INTERVAL,
)


def build_bronze_dataframe(raw_kafka_df: DataFrame) -> DataFrame:
    return (
        raw_kafka_df.select(
            col("value").cast("string").alias("raw_value"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            current_timestamp().alias("processed_at"),
            date_format(current_timestamp(), "yyyy-MM-dd").alias("ingest_date"),
        )
    )


def start_bronze_stream(raw_kafka_df: DataFrame) -> StreamingQuery:
    bronze_df = build_bronze_dataframe(raw_kafka_df)

    return (
        bronze_df.writeStream.format("json")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .partitionBy("ingest_date")
        .start(BRONZE_PATH)
    )
