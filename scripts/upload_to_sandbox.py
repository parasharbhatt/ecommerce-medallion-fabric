import os
import sys
import json
import random
import numpy as np
import pandas as pd
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient

load_dotenv()

CONN_STR = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
CONTAINER = os.getenv("AZURE_STORAGE_CONTAINER", "raw-ecommerce")

def generate_multi_year_data(incremental=False):
    np.random.seed(42 if not incremental else 99)
    random.seed(42 if not incremental else 99)
    now_utc = datetime.now(timezone.utc)

    # 1. Products (25 items across 5 categories)
    categories = ["Electronics", "Apparel", "Home & Kitchen", "Fitness", "Beauty"]
    products = [
        {
            "product_id": f"PROD-{i:03d}",
            "product_name": f"Item {i:03d}",
            "category": categories[i % len(categories)],
            "unit_price": round(random.uniform(15.0, 299.0), 2),
            "updated_at": (now_utc - timedelta(days=800)).strftime("%Y-%m-%dT%H:%M:%SZ")
        }
        for i in range(1, 26)
    ]

    # 2. Customers (200 customers across 4 regions)
    regions = ["North America", "Europe", "Asia Pacific", "Latin America"]
    customers = [
        {
            "customer_id": f"CUST-{i:04d}",
            "customer_name": f"Customer {i:04d}",
            "region": random.choice(regions),
            "tier": random.choice(["Standard", "Plus", "VIP"]),
            "updated_at": (now_utc - timedelta(days=random.randint(30, 1050))).strftime("%Y-%m-%dT%H:%M:%SZ")
        }
        for i in range(1, 201)
    ]

    # 3. Orders & Clickstream (Jan 1, 2024 -> Today, OR last 45 mins if --incremental)
    num_orders = 150 if incremental else 6000
    start_dt = (now_utc - timedelta(minutes=45)) if incremental else datetime(2024, 1, 1, tzinfo=timezone.utc)
    span_seconds = int((now_utc - start_dt).total_seconds())

    orders, clickstream = [], []
    statuses = ["completed", "completed", "completed", "completed", "returned", "cancelled"]

    for i in range(1, num_orders + 1):
        prefix = "INC" if incremental else "ORD"
        order_id = f"{prefix}-{i:06d}"
        cust = random.choice(customers)
        prod = random.choice(products)
        qty = random.randint(1, 5)
        order_ts = start_dt + timedelta(seconds=random.randint(0, max(1, span_seconds)))
        ts_str = order_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        status = random.choice(statuses)

        # Inject null customer_id every 75th row for Silver layer null handling
        cust_id_val = None if (i % 75 == 0) else cust["customer_id"]

        orders.append({
            "order_id": order_id,
            "customer_id": cust_id_val,
            "product_id": prod["product_id"],
            "qty": qty,
            "price": f"{prod['unit_price']:.2f}",
            "status": status,
            "updated_at": ts_str
        })

        # Inject duplicate order every 100th row for Silver layer deduplication
        if i % 100 == 0:
            orders.append({
                "order_id": order_id,
                "customer_id": cust["customer_id"],
                "product_id": prod["product_id"],
                "qty": qty,
                "price": f"{prod['unit_price']:.2f}",
                "status": "completed",
                "updated_at": (order_ts + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
            })

        sess_id = f"SESS-{order_id}"
        clickstream.append({
            "session_id": sess_id,
            "customer_id": cust["customer_id"],
            "event": "page_view",
            "device": random.choice(["Mobile", "Desktop", "Tablet"]),
            "updated_at": (order_ts - timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
        })
        if status == "completed":
            clickstream.append({
                "session_id": sess_id,
                "customer_id": cust["customer_id"],
                "event": "purchase",
                "device": random.choice(["Mobile", "Desktop", "Tablet"]),
                "updated_at": ts_str
            })

    return pd.DataFrame(products), pd.DataFrame(customers), pd.DataFrame(orders), clickstream

def upload_to_sandbox(incremental=False):
    if not CONN_STR:
        raise ValueError("Missing AZURE_STORAGE_CONNECTION_STRING in .env")

    client = BlobServiceClient.from_connection_string(CONN_STR)
    container_client = client.get_container_client(CONTAINER)
    if not container_client.exists():
        container_client.create_container()

    df_prod, df_cust, df_ord, events = generate_multi_year_data(incremental)
    batch_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    container_client.upload_blob(f"products/products_{batch_tag}.csv", df_prod.to_csv(index=False), overwrite=True)
    container_client.upload_blob(f"customers/customers_{batch_tag}.csv", df_cust.to_csv(index=False), overwrite=True)
    container_client.upload_blob(f"orders/orders_{batch_tag}.csv", df_ord.to_csv(index=False), overwrite=True)
    container_client.upload_blob(
        f"clickstream/events_{batch_tag}.json",
        "\n".join(json.dumps(e) for e in events),
        overwrite=True
    )
    mode = "INCREMENTAL" if incremental else "FULL MULTI-YEAR (2024-2026)"
    print(f"[{mode}] Uploaded {len(df_ord)} orders, {len(df_cust)} customers, {len(df_prod)} products, {len(events)} events.")

if __name__ == "__main__":
    upload_to_sandbox(incremental="--incremental" in sys.argv)
