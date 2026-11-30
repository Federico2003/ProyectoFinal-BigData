#!/usr/bin/env python3
"""
Pipeline batch de e-commerce en Spark (Proyecto Final, Parte I - AWS EMR).

Lee los datos crudos de S3, los limpia, crea columnas nuevas, une las tablas,
calcula agregaciones y guarda el resultado en Parquet particionado.

Modos (--mode):
  preview   Sección 2: corre las transformaciones y muestra resultados, sin escribir nada
  persist   Sección 3: escribe los resultados en S3 como Parquet particionado
  validate  Sección 4: vuelve a leer el Parquet para comprobar que quedó bien

Uso:
  spark-submit pipeline.py --input s3://big-data-pf/raw --output s3://big-data-pf/output --mode preview
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

# ---------------------------------------------------------------------------
# Esquemas explícitos de las tres tablas (más rápido que dejar que Spark los infiera)
# ---------------------------------------------------------------------------
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("event_ts", StringType()),        # se convierte a timestamp en la limpieza
    StructField("customer_id", LongType()),
    StructField("product_id", LongType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("discount_pct", DoubleType()),
    StructField("currency", StringType()),
    StructField("payment_method", StringType()),
    StructField("channel", StringType()),
    StructField("device_type", StringType()),
    StructField("status", StringType()),
    StructField("shipping_city", StringType()),
    StructField("shipping_state", StringType()),
    StructField("shipping_country", StringType()),
    StructField("session_id", StringType()),
    StructField("ip_address", StringType()),
])

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", LongType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("gender", StringType()),
    StructField("birth_date", DateType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("country", StringType()),
    StructField("signup_date", DateType()),
    StructField("loyalty_tier", StringType()),
])

PRODUCT_SCHEMA = StructType([
    StructField("product_id", LongType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("subcategory", StringType()),
    StructField("brand", StringType()),
    StructField("unit_price", DoubleType()),
    StructField("unit_cost", DoubleType()),
    StructField("weight_kg", DoubleType()),
    StructField("created_at", DateType()),
])

REFERENCE_DATE = "2026-01-01"  # fecha fija para calcular la edad de los clientes


# ---------------------------------------------------------------------------
# Lectura de los datos crudos desde S3
# ---------------------------------------------------------------------------
def read_sources(spark: SparkSession, input_path: str):
    tx = (spark.read.schema(TRANSACTION_SCHEMA)
          .option("mode", "PERMISSIVE")                      # no se detiene si hay líneas rotas
          .json(f"{input_path}/transactions/"))
    customers = (spark.read.schema(CUSTOMER_SCHEMA).option("header", True)
                 .csv(f"{input_path}/customers/"))
    products = (spark.read.schema(PRODUCT_SCHEMA).option("header", True)
                .csv(f"{input_path}/products/"))
    return tx, customers, products


# ---------------------------------------------------------------------------
# Transformaciones (todas son lazy: no se ejecutan hasta que hay una acción)
# ---------------------------------------------------------------------------
def clean_transactions(tx: DataFrame) -> DataFrame:
    # Limpieza: quita duplicados, nulls y valores inválidos, y normaliza el texto
    return (tx
            .dropDuplicates(["transaction_id"])
            .withColumn("event_ts", F.to_timestamp("event_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))
            .withColumn("status", F.lower(F.trim(F.col("status"))))
            .fillna({"discount_pct": 0.0, "payment_method": "unknown"})
            .filter(F.col("transaction_id").isNotNull()
                    & F.col("customer_id").isNotNull()
                    & F.col("product_id").isNotNull()
                    & F.col("event_ts").isNotNull()
                    & (F.col("quantity") > 0)
                    & F.col("unit_price").isNotNull() & (F.col("unit_price") > 0)))


def derive_columns(tx: DataFrame) -> DataFrame:
    # Columnas derivadas: fecha, hora, día de la semana y montos (bruto, descuento, neto)
    gross = F.col("quantity") * F.col("unit_price")
    return (tx
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("event_month", F.date_format("event_ts", "yyyy-MM"))
            .withColumn("event_hour", F.hour("event_ts"))
            .withColumn("day_of_week", F.date_format("event_ts", "E"))
            .withColumn("is_weekend", F.dayofweek("event_ts").isin(1, 7))
            .withColumn("gross_amount", F.round(gross, 2))
            .withColumn("discount_amount", F.round(gross * F.col("discount_pct"), 2))
            .withColumn("net_amount", F.round(gross * (1 - F.col("discount_pct")), 2)))


def enrich(tx: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    # Joins con productos y clientes, y columnas que necesitan esos datos (ganancia, edad, grupo de edad)
    prod = products.select("product_id", "category", "subcategory", "brand",
                           F.col("unit_cost"))
    cust = (customers
            .dropDuplicates(["customer_id"])
            .select("customer_id", "gender", "loyalty_tier",
                    F.col("country").alias("customer_country"),
                    F.floor(F.months_between(F.lit(REFERENCE_DATE), F.col("birth_date")) / 12)
                    .cast("int").alias("customer_age")))
    return (tx
            .join(F.broadcast(prod), "product_id", "inner")   # productos es chica: se manda a todos los nodos
            .join(cust, "customer_id", "inner")
            .withColumn("profit", F.round(F.col("net_amount") - F.col("quantity") * F.col("unit_cost"), 2))
            .withColumn("age_group",
                        F.when(F.col("customer_age") < 25, "18-24")
                         .when(F.col("customer_age") < 35, "25-34")
                         .when(F.col("customer_age") < 50, "35-49")
                         .when(F.col("customer_age") < 65, "50-64")
                         .otherwise("65+"))
            .withColumn("is_international", F.col("customer_country") != F.col("shipping_country"))
            .drop("unit_cost"))


def completed_sales(enriched: DataFrame) -> DataFrame:
    # Filtro: solo las compras completadas cuentan como venta
    return enriched.filter(F.col("status") == "completed")


def daily_category_sales(sales: DataFrame) -> DataFrame:
    # Agregación: órdenes, unidades, ingreso, ganancia y ticket promedio por día y categoría
    return (sales.groupBy("event_date", "category")
            .agg(F.countDistinct("transaction_id").alias("orders"),
                 F.sum("quantity").alias("units"),
                 F.round(F.sum("net_amount"), 2).alias("revenue"),
                 F.round(F.sum("profit"), 2).alias("profit"),
                 F.round(F.avg("net_amount"), 2).alias("avg_ticket"),
                 F.countDistinct("customer_id").alias("unique_customers")))


def segment_summary(sales: DataFrame) -> DataFrame:
    # Agregación por segmento de cliente (nivel de lealtad x edad x canal), ordenada por ingreso
    return (sales.groupBy("loyalty_tier", "age_group", "channel")
            .agg(F.count("*").alias("orders"),
                 F.round(F.sum("net_amount"), 2).alias("revenue"),
                 F.round(F.avg("net_amount"), 2).alias("avg_ticket"),
                 F.round(F.avg("discount_pct") * 100, 2).alias("avg_discount_pct"))
            .orderBy(F.desc("revenue")))


def top_products(sales: DataFrame, n: int = 100) -> DataFrame:
    # Top 100 productos por ingreso
    return (sales.groupBy("product_id", "category", "brand")
            .agg(F.sum("quantity").alias("units"),
                 F.round(F.sum("net_amount"), 2).alias("revenue"))
            .orderBy(F.desc("revenue"))
            .limit(n))


def build_pipeline(spark: SparkSession, input_path: str) -> dict:
    # Encadena todas las transformaciones y regresa los DataFrames resultantes
    tx, customers, products = read_sources(spark, input_path)
    enriched = enrich(derive_columns(clean_transactions(tx)), customers, products)
    sales = completed_sales(enriched)
    return {
        "raw": tx,
        "enriched": enriched,
        "daily_category_sales": daily_category_sales(sales),
        "segment_summary": segment_summary(sales),
        "top_products": top_products(sales),
    }


# ---------------------------------------------------------------------------
# Modos de ejecución
# ---------------------------------------------------------------------------
def run_preview(dfs: dict):
    # Solo lectura: muestra esquema, plan, conteos y ejemplos (evidencia de la sección 2)
    raw, enriched = dfs["raw"], dfs["enriched"]
    print("=== Enriched schema ===")
    enriched.printSchema()
    print("=== Physical plan (enriched) ===")
    enriched.explain(mode="formatted")
    raw_count = raw.count()
    clean_count = enriched.count()
    print(f"Raw transactions:      {raw_count:,}")
    print(f"After cleaning + join: {clean_count:,}  (removed {raw_count - clean_count:,})")
    enriched.show(10, truncate=False)
    print("=== Daily category sales ===")
    dfs["daily_category_sales"].orderBy("event_date", "category").show(20)
    print("=== Customer segments ===")
    dfs["segment_summary"].show(20)
    print("=== Top products ===")
    dfs["top_products"].show(20)


def run_persist(dfs: dict, output: str):
    # Escribe cada resultado en S3 como Parquet particionado (sección 3)
    (dfs["enriched"]
     .repartition("event_date")            # un archivo grande por fecha en vez de muchos chicos
     .write.mode("overwrite")
     .partitionBy("event_date")
     .parquet(f"{output}/transactions_enriched"))

    (dfs["daily_category_sales"]
     .repartition("category")
     .write.mode("overwrite")
     .partitionBy("category")
     .parquet(f"{output}/daily_category_sales"))

    (dfs["segment_summary"].coalesce(1)
     .write.mode("overwrite")
     .partitionBy("loyalty_tier")
     .parquet(f"{output}/segment_summary"))

    (dfs["top_products"].coalesce(1)
     .write.mode("overwrite")
     .partitionBy("category")
     .parquet(f"{output}/top_products"))
    print(f"Output written to {output}")


def run_validate(spark: SparkSession, output: str):
    # Vuelve a leer el Parquet de S3 y muestra datos para comprobar que se guardó bien (sección 4)
    enriched = spark.read.parquet(f"{output}/transactions_enriched")
    print(f"transactions_enriched rows: {enriched.count():,}")
    enriched.show(10, truncate=False)
    daily = spark.read.parquet(f"{output}/daily_category_sales")
    daily.orderBy(F.desc("revenue")).show(20)
    # Consulta de un solo día: Spark solo lee la carpeta de esa fecha (partition pruning)
    enriched.filter(F.col("event_date") == "2025-11-28").groupBy("category") \
        .agg(F.round(F.sum("net_amount"), 2).alias("revenue")).orderBy(F.desc("revenue")).show()


def main():
    # Lee los argumentos, crea la sesión de Spark y corre el modo elegido
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="e.g. s3://bucket/raw")
    ap.add_argument("--output", required=True, help="e.g. s3://bucket/output")
    ap.add_argument("--mode", choices=["preview", "persist", "validate"], default="preview")
    a = ap.parse_args()

    spark = (SparkSession.builder
             .appName(f"ecommerce-pipeline-{a.mode}")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.sources.partitionOverwriteMode", "static")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if a.mode == "validate":
        run_validate(spark, a.output.rstrip("/"))
    else:
        dfs = build_pipeline(spark, a.input.rstrip("/"))
        if a.mode == "preview":
            run_preview(dfs)
        else:
            run_persist(dfs, a.output.rstrip("/"))
    spark.stop()


if __name__ == "__main__":
    main()
