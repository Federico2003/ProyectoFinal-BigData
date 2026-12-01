"""Streaming-only transformations. Schemas and business logic come from Part I (pipeline.py)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline import TRANSACTION_SCHEMA  # same schema as the Part I batch job

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def parse_kafka(raw: DataFrame) -> DataFrame:
    """Kafka record (binary value) -> Part I transaction columns + Kafka metadata."""
    return (
        raw.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .withColumn("data", F.from_json("raw_value", TRANSACTION_SCHEMA))
        .select("raw_value", "kafka_partition", "kafka_offset", "kafka_ts", "data.*")
    )


def tag_invalid(tx: DataFrame) -> DataFrame:
    """Same rules as clean_transactions() in Part I, but invalid rows are tagged, not dropped."""
    cleaned = (
        tx.withColumn("event_ts", F.to_timestamp("event_ts", TS_FORMAT))
        .withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .fillna({"discount_pct": 0.0, "payment_method": "unknown"})
    )
    reason = (
        F.when(F.col("transaction_id").isNull(), "malformed_or_missing_id")
        .when(F.col("customer_id").isNull(), "missing_customer_id")
        .when(F.col("product_id").isNull(), "missing_product_id")
        .when(F.col("event_ts").isNull(), "bad_event_ts")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "bad_quantity")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "bad_unit_price")
    )
    return cleaned.withColumn("reject_reason", reason)  # null = valid row


def category_sales_by_minute(sales: DataFrame) -> DataFrame:
    """Streaming version of daily_category_sales(): 1-minute windows instead of days."""
    return (
        sales.withWatermark("event_ts", "2 minutes")
        .dropDuplicatesWithinWatermark(["transaction_id"])
        .groupBy(F.window("event_ts", "1 minute"), "category")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.sum("net_amount"), 2).alias("revenue"),
            F.round(F.sum("profit"), 2).alias("profit"),
            F.round(F.avg("net_amount"), 2).alias("avg_ticket"),
            F.approx_count_distinct("customer_id").alias("unique_customers"),
        )
    )
