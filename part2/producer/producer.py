"""Part II producer: streams Part I transactions into a Kafka topic, one JSON event per message.

Two sources:
  --source generator  new events from GENERADOR_ECOMMERCE.py (same make_event/dirty as Part I)
  --source replay     lines from a Part I file (s3://big-data-pf/raw/transactions/part-*.jsonl)
In both cases event_ts is set to the current time so the consumer's time windows are live.
"""
import argparse
import json
import os
import random
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[2]))  # repo root -> GENERADOR_ECOMMERCE.py (Part I)

from GENERADOR_ECOMMERCE import (DIRTY_RATE, DUPLICATE_RATE, build_pools, dirty,  # noqa: E402
                                 make_event, product_catalog)

try:
    from dotenv import load_dotenv
    load_dotenv(HERE.parents[1] / ".env")
except ImportError:
    pass

TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"               # same format as Part I
VALID_TS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def live_ts(rng: random.Random, late_prob: float) -> str:
    ts = datetime.now(timezone.utc)
    if rng.random() < late_prob:                 # late event -> exercises the watermark
        ts -= timedelta(seconds=rng.randint(30, 600))
    return ts.strftime(TS_FORMAT)


def generator_events(a):
    """Same generator as Part I. --customers/--products/--seed must match the dimension files."""
    rng = random.Random(time.time_ns())
    pools = build_pools(a.seed)
    catalog = product_catalog(a.products, a.seed)
    prev = None
    while True:
        if prev is not None and rng.random() < DUPLICATE_RATE:
            yield dict(prev)                     # exact duplicate, as in Part I
            continue
        ev = make_event(rng, pools, catalog, a.customers, datetime.now(timezone.utc), 1)
        ev["event_ts"] = live_ts(rng, a.late_prob)
        if rng.random() < DIRTY_RATE:
            ev = dirty(rng, ev)                  # ~1% nulls / invalid values, as in Part I
        prev = ev
        yield ev


def replay_events(a):
    """Replays a Part I JSONL file; dirty rows and duplicates are already in the data."""
    rng = random.Random(time.time_ns())
    with open(a.path, encoding="utf-8") as f:
        for line in f:
            ev = json.loads(line)
            if isinstance(ev.get("event_ts"), str) and VALID_TS.match(ev["event_ts"]):
                ev["source_event_ts"] = ev["event_ts"]   # keep the original 2025 timestamp
                ev["event_ts"] = live_ts(rng, a.late_prob)
            yield ev


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["generator", "replay"], default="generator")
    ap.add_argument("--path", help="Part I JSONL file (with --source replay)")
    ap.add_argument("--rate", type=float, default=50, help="events per second")
    ap.add_argument("--max-events", type=int, default=0, help="0 = run until Ctrl+C")
    ap.add_argument("--late-prob", type=float, default=0.05)
    ap.add_argument("--customers", type=int, default=int(os.environ.get("N_CUSTOMERS", 50_000)))
    ap.add_argument("--products", type=int, default=int(os.environ.get("N_PRODUCTS", 2_000)))
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run", action="store_true", help="print events instead of sending them")
    a = ap.parse_args()

    events = generator_events(a) if a.source == "generator" else replay_events(a)

    if a.dry_run:
        for i, ev in enumerate(events):
            print(json.dumps(ev, ensure_ascii=False))
            if i + 1 >= (a.max_events or 5):
                return

    from confluent_kafka import Producer
    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "acks": "all",                 # wait for the broker to persist the message
        "enable.idempotence": True,    # no duplicates caused by retries
        "linger.ms": 20,
        "compression.type": "lz4",
        "client.id": "ecommerce-producer",
    })
    topic = os.environ.get("KAFKA_TOPIC", "transactions")
    stats = {"ok": 0, "err": 0}

    def on_delivery(err, msg):
        stats["err" if err else "ok"] += 1

    interval, sent = 1.0 / a.rate, 0
    try:
        for ev in events:
            producer.produce(topic, key=str(ev.get("customer_id")),
                             value=json.dumps(ev, ensure_ascii=False).encode("utf-8"),
                             on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            if sent % 500 == 0:
                print(f"sent={sent} delivered={stats['ok']} errors={stats['err']}", flush=True)
            if a.max_events and sent >= a.max_events:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        print(f"DONE sent={sent} delivered={stats['ok']} errors={stats['err']}")


if __name__ == "__main__":
    main()
