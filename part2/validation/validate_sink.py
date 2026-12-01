"""Validates the MongoDB sink with aggregation pipelines (Section 4 evidence)."""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
uri = os.environ.get("MONGO_URI") or (
    f"mongodb://{quote_plus(os.environ['MONGO_APP_USER'])}:{quote_plus(os.environ['MONGO_APP_PASSWORD'])}"
    f"@{os.environ.get('MONGO_HOST', 'localhost:27017')}/?authSource={os.environ['MONGO_APP_DB']}"
)
db = MongoClient(uri)[os.environ["MONGO_APP_DB"]]

for name in ["transactions_enriched", "category_sales_by_minute", "transactions_rejected"]:
    print(f"{name}: {db[name].count_documents({}):,} documents")

since = datetime.now(timezone.utc) - timedelta(minutes=15)
print("\nRevenue and profit by category, completed sales, last 15 minutes:")
for row in db.transactions_enriched.aggregate([
    {"$match": {"status": "completed", "event_ts": {"$gte": since}}},
    {"$group": {"_id": "$category", "orders": {"$sum": 1},
                "revenue": {"$sum": "$net_amount"}, "profit": {"$sum": "$profit"},
                "avg_ticket": {"$avg": "$net_amount"}}},
    {"$sort": {"revenue": -1}},
]):
    print(f"  {row['_id']:<12} orders={row['orders']:>6} revenue={row['revenue']:>12,.2f} "
          f"profit={row['profit']:>11,.2f} avg_ticket={row['avg_ticket']:>8,.2f}")

print("\nRejected messages by reason:")
for row in db.transactions_rejected.aggregate([
    {"$group": {"_id": "$reject_reason", "count": {"$sum": 1}}}, {"$sort": {"count": -1}}]):
    print(f"  {row['_id']:<24} {row['count']:,}")
