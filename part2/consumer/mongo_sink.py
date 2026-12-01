"""foreachBatch writers: idempotent upserts into MongoDB with the mongo-spark-connector."""
import os
from urllib.parse import quote_plus

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def mongo_uri() -> str:
    """Built from environment variables; never hard-coded."""
    if os.environ.get("MONGO_URI"):                      # e.g. Atlas: mongodb+srv://...
        return os.environ["MONGO_URI"]
    user = quote_plus(os.environ["MONGO_APP_USER"])
    pwd = quote_plus(os.environ["MONGO_APP_PASSWORD"])
    host = os.environ.get("MONGO_HOST", "localhost:27017")
    db = os.environ["MONGO_APP_DB"]
    return f"mongodb://{user}:{pwd}@{host}/?authSource={db}"


def write_to_mongo(df: DataFrame, collection: str) -> None:
    (
        df.write.format("mongodb")
        .mode("append")
        .option("connection.uri", mongo_uri())
        .option("database", os.environ["MONGO_APP_DB"])
        .option("collection", collection)
        .option("operationType", "replace")     # full-document upsert
        .option("idFieldList", "_id")           # match key
        .option("upsertDocument", "true")       # insert when the _id does not exist yet
        .option("ignoreNullValues", "true")     # nulls are not written (validator-friendly)
        .option("ordered", "false")
        .option("writeConcern.w", "majority")
        .option("writeConcern.journal", "true")
        .option("writeConcern.wTimeoutMS", "10000")
        .save()
    )


def _stamp(df: DataFrame, batch_id: int) -> DataFrame:
    return df.withColumn("batch_id", F.lit(batch_id)).withColumn("ingested_at", F.current_timestamp())


def upsert_transactions(batch_df: DataFrame, batch_id: int) -> None:
    """Query 1: enriched transactions, _id = transaction_id."""
    if batch_df.isEmpty():
        return
    out = (
        _stamp(batch_df, batch_id)
        .dropDuplicates(["transaction_id"])            # duplicates inside the micro-batch
        .withColumn("_id", F.col("transaction_id"))    # duplicates across batches -> upsert
        .drop("raw_value")
    )
    write_to_mongo(out, "transactions_enriched")


def upsert_category_windows(batch_df: DataFrame, batch_id: int) -> None:
    """Query 2: each updated window replaces its previous version."""
    if batch_df.isEmpty():
        return
    out = (
        batch_df.withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
        .withColumn("_id", F.concat_ws("|", F.date_format("window_start", "yyyy-MM-dd'T'HH:mm'Z'"), "category"))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("updated_at", F.current_timestamp())
    )
    write_to_mongo(out, "category_sales_by_minute")


def upsert_rejected(batch_df: DataFrame, batch_id: int) -> None:
    """Query 3: rejected messages with their reason, _id = partition-offset."""
    if batch_df.isEmpty():
        return
    out = _stamp(batch_df, batch_id).select(
        F.concat_ws("-", "kafka_partition", "kafka_offset").alias("_id"),
        "raw_value", "reject_reason", "kafka_partition", "kafka_offset", "kafka_ts",
        "batch_id", "ingested_at",
    )
    write_to_mongo(out, "transactions_rejected")
