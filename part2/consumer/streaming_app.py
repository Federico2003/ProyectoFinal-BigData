"""Part II consumer: Kafka -> Spark Structured Streaming -> MongoDB.

Reuses the Part I logic (schemas, derive_columns, enrich, completed_sales) from pipeline.py.
"""
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[2]))  # repo root -> pipeline.py (Part I)
sys.path.insert(0, str(HERE.parent))      # consumer/ modules

try:  # local runs read part2/.env; on EMR the variables come from the environment
    from dotenv import load_dotenv
    load_dotenv(HERE.parents[1] / ".env")
except ImportError:
    pass

from pyspark.sql import SparkSession

from pipeline import CUSTOMER_SCHEMA, PRODUCT_SCHEMA, completed_sales, derive_columns, enrich
from mongo_sink import upsert_category_windows, upsert_rejected, upsert_transactions
from transformations import category_sales_by_minute, parse_kafka, tag_invalid


def read_dimensions(spark: SparkSession, dims_path: str):
    """Static dimension tables, cached once and joined to every micro-batch."""
    customers = (spark.read.schema(CUSTOMER_SCHEMA).option("header", True)
                 .csv(f"{dims_path}/customers/").cache())
    products = (spark.read.schema(PRODUCT_SCHEMA).option("header", True)
                .csv(f"{dims_path}/products/").cache())
    print(f"Dimensions loaded: {customers.count():,} customers, {products.count():,} products")
    return customers, products


def main():
    spark = (
        SparkSession.builder.appName("ecommerce-structured-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    ckpt = os.environ.get("CHECKPOINT_DIR", "./checkpoints").rstrip("/")
    trigger = f"{os.environ.get('TRIGGER_SECONDS', '10')} seconds"
    customers, products = read_dimensions(spark, os.environ.get("DIMS_PATH", "./data").rstrip("/"))

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        .option("subscribe", os.environ.get("KAFKA_TOPIC", "transactions"))
        .option("startingOffsets", "earliest")     # only used the very first run
        .option("maxOffsetsPerTrigger", 5000)      # back-pressure per micro-batch
        .option("failOnDataLoss", "false")
        .load()
    )

    tagged = tag_invalid(parse_kafka(raw))
    valid = tagged.filter("reject_reason IS NULL").drop("reject_reason")
    enriched = enrich(derive_columns(valid), customers, products)   # Part I functions
    rejected = tagged.filter("reject_reason IS NOT NULL")

    def start(df, name, fn, mode):
        return (df.writeStream.queryName(name).foreachBatch(fn).outputMode(mode)
                .option("checkpointLocation", f"{ckpt}/{name}")
                .trigger(processingTime=trigger).start())

    queries = [
        start(enriched, "transactions_enriched", upsert_transactions, "append"),
        start(category_sales_by_minute(completed_sales(enriched)),
              "category_sales_by_minute", upsert_category_windows, "update"),
        start(rejected, "transactions_rejected", upsert_rejected, "append"),
    ]
    print("Started:", ", ".join(q.name for q in queries))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
