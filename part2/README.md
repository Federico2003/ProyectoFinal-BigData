# Part II — Structured Streaming with PySpark (Kafka → Spark → MongoDB)

Streams the Part I e-commerce transactions into Kafka and processes them with Spark Structured
Streaming, reusing the Part I code: `GENERADOR_ECOMMERCE.py` (producer) and `pipeline.py`
(schemas, `derive_columns`, `enrich`, `completed_sales`). Results are upserted into MongoDB.

All commands run from `part2/` with the virtual environment active.

## 1. Setup
```bash
python3 -m venv .venv && source .venv/bin/activate   # macOS: python3.11 -m venv .venv
pip install -r requirements.txt
cp .env.example .env          # then change the passwords
```
Requires Docker Desktop, Java 17 and Python 3.10-3.12. On Windows, run everything inside WSL2 (Ubuntu).

## 2. Dimension tables (customers, products)
The consumer joins every event with the Part I dimensions. Generate a small local copy with the
Part I generator (same seed, so product prices and categories are consistent):
```bash
python ../GENERADOR_ECOMMERCE.py --local-dir ./data --target-gb 0.02 \
  --customers 50000 --products 2000 --workers 1
```
`N_CUSTOMERS` / `N_PRODUCTS` in `.env` must match these numbers.

## 3. Infrastructure
```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic transactions --partitions 3 --replication-factor 1
```

## 4. Consumer
```bash
spark-submit --master "local[*]" --driver-memory 4g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.mongodb.spark:mongo-spark-connector_2.12:10.5.0 \
  consumer/streaming_app.py
```
Spark UI: http://localhost:4040 (Structured Streaming tab).

## 5. Producer
```bash
python producer/producer.py --source generator --rate 50
python producer/producer.py --source replay --path data/transactions/part-000-00000.jsonl --rate 100
python producer/producer.py --dry-run --max-events 3      # print events without Kafka
```

## 6. Validate the sink
```bash
python validation/validate_sink.py
```
MongoDB Compass: `mongodb://spark_app:<password>@localhost:27017/?authSource=streaming_db`

## MongoDB collections
| Collection | `_id` | Content |
| --- | --- | --- |
| `transactions_enriched` | `transaction_id` | Clean, enriched transaction (Part I columns + Kafka metadata) |
| `category_sales_by_minute` | `<window_start>\|<category>` | Orders, units, revenue, profit, avg ticket, unique customers per 1-minute window |
| `transactions_rejected` | `<partition>-<offset>` | Raw message and rejection reason |
