#!/usr/bin/env python3
"""
Generador de datos sintéticos de e-commerce con Faker (Proyecto Final, Parte I).

Genera tres datasets y los sube a S3 (o los deja en una carpeta local):
  customers/customers.csv     -> tabla de clientes (dimensión)
  products/products.csv       -> catálogo de productos (dimensión)
  transactions/part-*.jsonl   -> eventos de compra, un JSON por línea (tabla de hechos)

Uso:
  python3 GENERADOR_ECOMMERCE.py --bucket big-data-pf --prefix raw --target-gb 33 --workers 2
  python3 GENERADOR_ECOMMERCE.py --local-dir ./sample --target-gb 0.05 --customers 20000 --products 2000
"""

import argparse
import csv
import json
import multiprocessing as mp
import os
import random
import tempfile
import time
import uuid
from datetime import date, datetime, timedelta, timezone

from faker import Faker

# ---------------------------------------------------------------------------
# Catálogos fijos: categorías, rangos de precio y valores posibles de cada campo.
# Los *_WEIGHTS indican qué tan frecuente es cada valor.
# ---------------------------------------------------------------------------
CATEGORIES = {
    "electronics": ["smartphones", "laptops", "audio", "tv", "accessories", "gaming"],
    "home": ["kitchen", "furniture", "decor", "bedding", "appliances"],
    "fashion": ["men", "women", "kids", "shoes", "bags"],
    "beauty": ["skincare", "makeup", "haircare", "fragrance"],
    "sports": ["fitness", "cycling", "outdoor", "team_sports"],
    "books": ["fiction", "non_fiction", "education", "comics"],
    "toys": ["educational", "dolls", "building", "outdoor_toys"],
    "grocery": ["snacks", "beverages", "pantry", "organic"],
}
PRICE_RANGE = {  # precio mínimo y máximo (USD) por categoría
    "electronics": (15, 2500), "home": (8, 1500), "fashion": (6, 400), "beauty": (4, 180),
    "sports": (7, 900), "books": (3, 80), "toys": (5, 250), "grocery": (1, 60),
}
CATEGORY_WEIGHTS = [18, 14, 20, 10, 9, 8, 7, 14]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "oxxo", "bank_transfer", "gift_card"]
PAYMENT_WEIGHTS = [40, 25, 15, 8, 7, 5]
CHANNELS = ["web", "mobile_app", "marketplace", "store"]
CHANNEL_WEIGHTS = [38, 42, 12, 8]
DEVICES = {"web": ["desktop", "tablet"], "mobile_app": ["android", "ios"],
           "marketplace": ["desktop", "android", "ios"], "store": ["pos"]}
STATUSES = ["completed", "cancelled", "returned", "pending"]
STATUS_WEIGHTS = [86, 6, 5, 3]
LOYALTY_TIERS = ["bronze", "silver", "gold", "platinum"]
LOYALTY_WEIGHTS = [55, 27, 13, 5]
COUNTRIES = ["MX", "US", "CO", "ES", "AR", "CL"]
COUNTRY_WEIGHTS = [55, 20, 8, 7, 5, 5]
FAKER_LOCALE = {"MX": "es_MX", "US": "en_US", "CO": "es_CO", "ES": "es_ES", "AR": "es_AR", "CL": "es_CL"}

# Porcentaje de registros "sucios" a propósito, para que Spark tenga algo que limpiar
DIRTY_RATE = 0.01       # ~1% con nulls o valores inválidos
DUPLICATE_RATE = 0.005  # ~0.5% duplicados exactos

CUSTOMER_HEADER = ["customer_id", "first_name", "last_name", "email", "gender", "birth_date",
                   "city", "state", "country", "signup_date", "loyalty_tier"]
PRODUCT_HEADER = ["product_id", "product_name", "category", "subcategory", "brand",
                  "unit_price", "unit_cost", "weight_kg", "created_at"]


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def build_pools(seed, size=3000):
    # Genera una sola vez listas de nombres, ciudades, marcas e IPs con Faker.
    # Después se eligen al azar de estas listas, que es mucho más rápido que llamar a Faker por fila.
    pools = {}
    for i, (country, locale) in enumerate(FAKER_LOCALE.items()):
        fk = Faker(locale)
        fk.seed_instance(seed + 100 * (i + 1))
        pools[country] = {
            "first_m": [fk.first_name_male() for _ in range(size // 3)],
            "first_f": [fk.first_name_female() for _ in range(size // 3)],
            "last": [fk.last_name() for _ in range(size)],
            "loc": [(fk.city(), fk.state() if hasattr(fk, "state") else fk.city())
                    for _ in range(size // 3)],
        }
    fk = Faker("en_US")
    fk.seed_instance(seed)
    pools["brands"] = list({fk.company().split(",")[0].split(" ")[0] for _ in range(size)})
    pools["words"] = [fk.word().capitalize() for _ in range(size)]
    pools["ips"] = [fk.ipv4_public() for _ in range(size * 10)]
    pools["domains"] = ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com", "icloud.com"]
    return pools


def product_catalog(n_products, seed):
    # Asigna categoría y precio a cada product_id con una semilla fija,
    # así todos los procesos usan los mismos precios.
    rng = random.Random(seed)
    cats = list(CATEGORIES)
    catalog = []
    for _ in range(n_products):
        cat = rng.choices(cats, CATEGORY_WEIGHTS)[0]
        lo, hi = PRICE_RANGE[cat]
        price = round(lo * (hi / lo) ** rng.random(), 2)  # muchos productos baratos, pocos caros
        catalog.append((cat, price))
    return catalog


class Sink:
    # Escribe cada archivo en disco, lo sube a S3 con boto3 y borra la copia local.
    # Las credenciales salen del rol de la instancia EC2 (no hay llaves en el código).

    def __init__(self, bucket, prefix, local_dir):
        self.bucket, self.prefix, self.local_dir = bucket, prefix.strip("/"), local_dir
        self.s3 = None
        if bucket:
            import boto3
            self.s3 = boto3.client("s3")

    def path_for(self, rel):
        base = self.local_dir or tempfile.gettempdir()
        p = os.path.join(base, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        return p

    def publish(self, local_path, rel):
        size = os.path.getsize(local_path)
        if self.s3:
            key = f"{self.prefix}/{rel}" if self.prefix else rel
            self.s3.upload_file(local_path, self.bucket, key)
            os.remove(local_path)
        return size

    def existing_size(self, rel):
        # Revisa si el archivo ya existe (para --resume)
        if self.s3:
            key = f"{self.prefix}/{rel}" if self.prefix else rel
            try:
                return self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"]
            except self.s3.exceptions.ClientError:
                return None
        p = os.path.join(self.local_dir, rel)
        return os.path.getsize(p) if os.path.exists(p) else None


# ---------------------------------------------------------------------------
# Tablas de dimensión: clientes y productos
# ---------------------------------------------------------------------------
def write_customers(sink, n, seed):
    # Genera n clientes con nombre, email, edad, ciudad y nivel de lealtad
    rng = random.Random(seed + 1)
    pools = build_pools(seed)
    rel = "customers/customers.csv"
    path = sink.path_for(rel)
    today = date(2026, 1, 1)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CUSTOMER_HEADER)
        for cid in range(1, n + 1):
            country = rng.choices(COUNTRIES, COUNTRY_WEIGHTS)[0]
            p = pools[country]
            gender = rng.choice(["F", "M"])
            first = rng.choice(p["first_f"] if gender == "F" else p["first_m"])
            last = rng.choice(p["last"])
            city, state = rng.choice(p["loc"])
            email = f"{first}.{last}{cid}@{rng.choice(pools['domains'])}".lower().replace(" ", "")
            birth = today - timedelta(days=rng.randint(18 * 365, 80 * 365))
            signup = today - timedelta(days=rng.randint(0, 6 * 365))
            tier = rng.choices(LOYALTY_TIERS, LOYALTY_WEIGHTS)[0]
            w.writerow([cid, first, last, email, gender, birth.isoformat(), city, state,
                        country, signup.isoformat(), tier])
    return sink.publish(path, rel)


def write_products(sink, n, seed):
    # Genera n productos con nombre, categoría, marca, precio y costo
    rng = random.Random(seed + 2)
    pools = build_pools(seed)
    catalog = product_catalog(n, seed)
    rel = "products/products.csv"
    path = sink.path_for(rel)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(PRODUCT_HEADER)
        for pid, (cat, price) in enumerate(catalog, start=1):
            sub = rng.choice(CATEGORIES[cat])
            brand = rng.choice(pools["brands"])
            name = f"{brand} {rng.choice(pools['words'])} {sub.replace('_', ' ').title()} {rng.randint(100, 999)}"
            cost = round(price * rng.uniform(0.45, 0.8), 2)
            weight = round(rng.uniform(0.05, 25.0), 2)
            created = date(2020, 1, 1) + timedelta(days=rng.randint(0, 5 * 365))
            w.writerow([pid, name, cat, sub, brand, price, cost, weight, created.isoformat()])
    return sink.publish(path, rel)


# ---------------------------------------------------------------------------
# Tabla de hechos: eventos de compra
# ---------------------------------------------------------------------------
def make_event(rng, pools, catalog, n_customers, start_ts, span_seconds):
    # Crea un evento de compra. Es el mismo JSON que mandará el productor de Kafka en la Parte II.
    product_id = rng.randint(1, len(catalog))
    _, list_price = catalog[product_id - 1]
    channel = rng.choices(CHANNELS, CHANNEL_WEIGHTS)[0]
    country = rng.choices(COUNTRIES, COUNTRY_WEIGHTS)[0]
    city, state = rng.choice(pools[country]["loc"])
    ts = start_ts + timedelta(seconds=rng.randrange(span_seconds))
    return {
        "transaction_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "customer_id": rng.randint(1, n_customers),
        "product_id": product_id,
        "quantity": rng.choices([1, 2, 3, 4, 5, 6, 10], [60, 20, 8, 5, 3, 2, 2])[0],
        "unit_price": round(list_price * rng.uniform(0.95, 1.05), 2),
        "discount_pct": rng.choices([0.0, 0.05, 0.10, 0.15, 0.20, 0.30], [55, 15, 12, 8, 6, 4])[0],
        "currency": "USD",
        "payment_method": rng.choices(PAYMENT_METHODS, PAYMENT_WEIGHTS)[0],
        "channel": channel,
        "device_type": rng.choice(DEVICES[channel]),
        "status": rng.choices(STATUSES, STATUS_WEIGHTS)[0],
        "shipping_city": city,
        "shipping_state": state,
        "shipping_country": country,
        "session_id": "%016x" % rng.getrandbits(64),
        "ip_address": rng.choice(pools["ips"]),
    }


def dirty(rng, ev):
    # Mete un error al evento: un null, cantidad negativa, fecha inválida o texto mal formateado
    kind = rng.randrange(6)
    if kind == 0:
        ev["customer_id"] = None
    elif kind == 1:
        ev["quantity"] = rng.choice([0, -1, -3])
    elif kind == 2:
        ev["event_ts"] = rng.choice(["N/A", "", "2025-13-45T99:99:99Z"])
    elif kind == 3:
        ev["unit_price"] = None
    elif kind == 4:
        ev["payment_method"] = rng.choice(["  CREDIT_CARD ", "PayPal", None])
    else:
        ev["discount_pct"] = None
    return ev


def fact_worker(args):
    # Cada proceso escribe su parte de las transacciones en archivos de ~256 MB hasta llegar a su meta
    (worker_id, bytes_target, file_bytes, bucket, prefix, local_dir,
     n_customers, n_products, seed, start, days, resume) = args
    pools = build_pools(seed)
    catalog = product_catalog(n_products, seed)
    sink = Sink(bucket, prefix, local_dir)
    start_ts = datetime.combine(start, datetime.min.time(), tzinfo=timezone.utc)
    span = days * 86400
    written, part, rows = 0, 0, 0
    dumps = json.dumps
    while written < bytes_target:
        rel = f"transactions/part-{worker_id:03d}-{part:05d}.jsonl"
        # Semilla propia por archivo: si se reanuda, regenera exactamente los archivos que faltan
        rng = random.Random(seed * 1_000_000 + worker_id * 10_000 + part)
        done = sink.existing_size(rel) if resume else None
        if done:
            written += done
            part += 1
            print(f"[worker {worker_id}] {rel} already exists, skipped", flush=True)
            continue
        path = sink.path_for(rel)
        size, prev = 0, None
        with open(path, "w", encoding="utf-8") as f:
            while size < file_bytes and written + size < bytes_target:
                if prev is not None and rng.random() < DUPLICATE_RATE:
                    line = prev  # duplicado exacto del evento anterior
                else:
                    ev = make_event(rng, pools, catalog, n_customers, start_ts, span)
                    if rng.random() < DIRTY_RATE:
                        ev = dirty(rng, ev)
                    line = dumps(ev, ensure_ascii=False) + "\n"
                f.write(line)
                size += len(line.encode("utf-8"))
                rows += 1
                prev = line
        written += sink.publish(path, rel)
        part += 1
        print(f"[worker {worker_id}] {rel} done - {written / 1e9:.2f}/{bytes_target / 1e9:.2f} GB",
              flush=True)
    return written, rows


# ---------------------------------------------------------------------------
# Programa principal
# ---------------------------------------------------------------------------
def main():
    # Argumentos de línea de comandos
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", help="S3 bucket name (omit to keep files locally)")
    ap.add_argument("--prefix", default="raw", help="S3 key prefix (default: raw)")
    ap.add_argument("--local-dir", help="Local output directory (used when --bucket is omitted)")
    ap.add_argument("--target-gb", type=float, default=33.0, help="Total raw size in GB (default 33 = 30.7 GiB)")
    ap.add_argument("--customers", type=int, default=5_000_000)
    ap.add_argument("--products", type=int, default=200_000)
    ap.add_argument("--workers", type=int, default=max(1, os.cpu_count() or 1))
    ap.add_argument("--file-mb", type=int, default=256, help="Size of each fact file (default 256 MB)")
    ap.add_argument("--start-date", default="2025-01-01")
    ap.add_argument("--days", type=int, default=365)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--resume", action="store_true",
                    help="Skip files that already exist (re-run with the SAME arguments after an interruption)")
    a = ap.parse_args()

    if not a.bucket and not a.local_dir:
        ap.error("use --bucket for S3 or --local-dir for a local test")

    # 1) Clientes y productos (se saltan si ya existen y se usa --resume)
    t0 = time.time()
    sink = Sink(a.bucket, a.prefix, a.local_dir)
    total = 0
    for rel, label, n, fn in [("customers/customers.csv", "customers", a.customers, write_customers),
                              ("products/products.csv", "products", a.products, write_products)]:
        done = sink.existing_size(rel) if a.resume else None
        if done:
            print(f"{rel} already exists, skipped", flush=True)
            total += done
        else:
            print(f"Generating {n:,} {label} ...", flush=True)
            total += fn(sink, n, a.seed)

    # 2) Transacciones en paralelo hasta completar el tamaño objetivo
    remaining = max(0, int(a.target_gb * 1e9) - total)
    per_worker = remaining // a.workers + 1
    start = date.fromisoformat(a.start_date)
    jobs = [(i, per_worker, a.file_mb * 1024 * 1024, a.bucket, a.prefix, a.local_dir,
             a.customers, a.products, a.seed, start, a.days, a.resume) for i in range(a.workers)]
    print(f"Generating ~{remaining / 1e9:.2f} GB of transactions with {a.workers} workers ...", flush=True)
    with mp.Pool(a.workers) as pool:
        results = pool.map(fact_worker, jobs)

    # 3) Resumen final
    fact_bytes = sum(r[0] for r in results)
    fact_rows = sum(r[1] for r in results)
    total += fact_bytes
    where = f"s3://{a.bucket}/{a.prefix}/" if a.bucket else os.path.abspath(a.local_dir)
    print("\n=== Summary ===")
    print(f"Output:        {where}")
    print(f"Customers:     {a.customers:,}")
    print(f"Products:      {a.products:,}")
    print(f"Transactions:  {fact_bytes / 1e9:.2f} GB ({fact_rows:,} lines generated in this run)")
    print(f"Total size:    {total / 1e9:.2f} GB")
    print(f"Elapsed:       {(time.time() - t0) / 60:.1f} min")


if __name__ == "__main__":
    main()
