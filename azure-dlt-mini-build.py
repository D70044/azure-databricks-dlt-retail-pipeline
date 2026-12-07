"""
Azure Databricks + Unity Catalog + Delta Live Tables (DLT) mini-build.

Personal portfolio project for Nikhil D cruz, built from public documentation
with small deterministic simulated data. This is NOT employer work and does not
use any real customer, order, or company data.

The script uses only Python's standard library. It mimics the medallion logic
that the companion Databricks pipeline implements with Delta Live Tables:

  bronze  : append every raw order event exactly as it lands
  silver  : apply expectation-style rules, count drops by rule, dedupe orders
  gold    : daily revenue and top products from revenue-bearing silver orders
  dim     : customer CDC events applied as an SCD Type 1 upsert/delete

Run:  python3 azure-dlt-mini-build.py
"""

from collections import Counter, defaultdict


# ---------------------------------------------------------------------------
# Simulated source data
# ---------------------------------------------------------------------------

PRODUCTS = {
    "P100": {"name": "Wireless Mouse", "unit_price": 25.00},
    "P200": {"name": "Mechanical Keyboard", "unit_price": 75.00},
    "P300": {"name": "USB-C Hub", "unit_price": 45.00},
    "P400": {"name": "Noise-Cancelling Headphones", "unit_price": 120.00},
}

VALID_STATUSES = {"paid", "shipped", "delivered", "cancelled"}
REVENUE_STATUSES = {"paid", "shipped", "delivered"}

# event_seq is the source change order. A repeated event and a later repeated
# order version are intentionally included to exercise business-key dedupe.
RAW_ORDERS = [
    {"event_id": "E001", "event_seq": 1, "order_id": "O1001", "customer_id": "C001", "product_id": "P100", "quantity": 2, "amount": 50.00, "status": "paid", "order_date": "2026-01-05", "ingested_at": "2026-01-05T09:05:00"},
    {"event_id": "E002", "event_seq": 2, "order_id": "O1002", "customer_id": "C002", "product_id": "P200", "quantity": 1, "amount": 75.00, "status": "paid", "order_date": "2026-01-05", "ingested_at": "2026-01-05T10:10:00"},
    {"event_id": "E001", "event_seq": 1, "order_id": "O1001", "customer_id": "C001", "product_id": "P100", "quantity": 2, "amount": 50.00, "status": "paid", "order_date": "2026-01-05", "ingested_at": "2026-01-05T09:05:00"},
    {"event_id": "E003", "event_seq": 3, "order_id": "O1003", "customer_id": "C003", "product_id": "P300", "quantity": 2, "amount": 90.00, "status": "shipped", "order_date": "2026-01-05", "ingested_at": "2026-01-05T12:00:00"},
    {"event_id": "E004", "event_seq": 4, "order_id": "O1004", "customer_id": "C001", "product_id": "P400", "quantity": 1, "amount": 120.00, "status": "delivered", "order_date": "2026-01-06", "ingested_at": "2026-01-06T08:30:00"},
    {"event_id": "E005", "event_seq": 5, "order_id": "O1005", "customer_id": "C004", "product_id": "P100", "quantity": 1, "amount": 25.00, "status": "paid", "order_date": "2026-01-06", "ingested_at": "2026-01-06T11:45:00"},
    {"event_id": "E006", "event_seq": 6, "order_id": "O1006", "customer_id": "C002", "product_id": "P300", "quantity": 1, "amount": 45.00, "status": "cancelled", "order_date": "2026-01-06", "ingested_at": "2026-01-06T13:00:00"},
    {"event_id": "E007", "event_seq": 7, "order_id": None, "customer_id": "C005", "product_id": "P100", "quantity": 1, "amount": 25.00, "status": "paid", "order_date": "2026-01-06", "ingested_at": "2026-01-06T14:00:00"},
    {"event_id": "E008", "event_seq": 8, "order_id": "O1008", "customer_id": "C005", "product_id": "P200", "quantity": 1, "amount": -75.00, "status": "paid", "order_date": "2026-01-06", "ingested_at": "2026-01-06T15:00:00"},
    {"event_id": "E009", "event_seq": 9, "order_id": "O1009", "customer_id": "C006", "product_id": "P999", "quantity": 1, "amount": 999.00, "status": "paid", "order_date": "2026-01-06", "ingested_at": "2026-01-06T16:00:00"},
    {"event_id": "E010", "event_seq": 10, "order_id": "O1010", "customer_id": "C006", "product_id": "P100", "quantity": 3, "amount": 75.00, "status": "mystery", "order_date": "2026-01-06", "ingested_at": "2026-01-06T17:00:00"},
    {"event_id": "E011", "event_seq": 11, "order_id": "O1004", "customer_id": "C001", "product_id": "P400", "quantity": 1, "amount": 120.00, "status": "delivered", "order_date": "2026-01-06", "ingested_at": "2026-01-07T08:00:00"},
    {"event_id": "E012", "event_seq": 12, "order_id": "O1011", "customer_id": "C003", "product_id": "P200", "quantity": 2, "amount": 150.00, "status": "paid", "order_date": "2026-01-07", "ingested_at": "2026-01-07T09:00:00"},
    {"event_id": "E013", "event_seq": 13, "order_id": "O1012", "customer_id": "C004", "product_id": "P400", "quantity": 1, "amount": 120.00, "status": "paid", "order_date": "2026-01-07", "ingested_at": "2026-01-09T07:30:00"},  # late-arriving event
    {"event_id": "E014", "event_seq": 14, "order_id": "O1013", "customer_id": "C005", "product_id": "P300", "quantity": 4, "amount": 180.00, "status": "shipped", "order_date": "2026-01-07", "ingested_at": "2026-01-07T18:00:00"},
]

# Customer change-data-capture feed. SCD Type 1 keeps only the current view:
# updates overwrite the prior row and deletes remove the row.
CUSTOMER_CDC = [
    {"cdc_seq": 1, "operation": "INSERT", "customer_id": "C001", "customer_name": "Aisha Khan", "email": "aisha@example.com", "city": "Austin", "segment": "consumer"},
    {"cdc_seq": 2, "operation": "INSERT", "customer_id": "C002", "customer_name": "Mateo Ruiz", "email": "mateo@example.com", "city": "Denver", "segment": "consumer"},
    {"cdc_seq": 3, "operation": "INSERT", "customer_id": "C003", "customer_name": "Priya Nair", "email": "priya@example.com", "city": "Chicago", "segment": "business"},
    {"cdc_seq": 4, "operation": "UPDATE", "customer_id": "C001", "customer_name": "Aisha Khan", "email": "aisha.khan@example.com", "city": "Dallas", "segment": "consumer"},
    {"cdc_seq": 5, "operation": "INSERT", "customer_id": "C004", "customer_name": "Jordan Lee", "email": "jordan@example.com", "city": "Seattle", "segment": "business"},
    {"cdc_seq": 6, "operation": "DELETE", "customer_id": "C002", "customer_name": None, "email": None, "city": None, "segment": None},
    {"cdc_seq": 7, "operation": "UPDATE", "customer_id": "C003", "customer_name": "Priya Nair", "email": "priya@example.com", "city": "Seattle", "segment": "business"},
]


# ---------------------------------------------------------------------------
# Pipeline simulation
# ---------------------------------------------------------------------------

def expectation_failure(row):
    """Return the first failed silver rule, mirroring DLT expectation checks."""
    if not row["order_id"]:
        return "valid_order_id"
    if row["amount"] is None or row["amount"] <= 0:
        return "positive_amount"
    if row["product_id"] not in PRODUCTS:
        return "known_product"
    if row["status"] not in VALID_STATUSES:
        return "known_status"
    return None


def build_bronze(raw_orders):
    """Bronze is append-only: copy every landed event, including bad rows."""
    return [dict(row) for row in raw_orders]


def build_silver(bronze):
    """Apply expectation-style filtering first, then dedupe by order_id."""
    dropped_by_rule = Counter()
    candidates = []

    for row in bronze:
        failure = expectation_failure(row)
        if failure:
            dropped_by_rule[failure] += 1
        else:
            candidates.append(row)

    latest_by_order = {}
    for row in candidates:
        order_id = row["order_id"]
        if order_id not in latest_by_order or row["event_seq"] > latest_by_order[order_id]["event_seq"]:
            latest_by_order[order_id] = row

    silver = [latest_by_order[order_id] for order_id in sorted(latest_by_order)]
    duplicates_dropped = len(candidates) - len(silver)
    return silver, dropped_by_rule, duplicates_dropped


def apply_customer_cdc(cdc_events):
    """Apply CDC in sequence as SCD Type 1 (current-state) changes."""
    customers = {}
    operation_counts = Counter()

    for event in sorted(cdc_events, key=lambda item: item["cdc_seq"]):
        operation = event["operation"]
        operation_counts[operation] += 1
        customer_id = event["customer_id"]
        if operation in {"INSERT", "UPDATE"}:
            customers[customer_id] = {
                "customer_id": customer_id,
                "customer_name": event["customer_name"],
                "email": event["email"],
                "city": event["city"],
                "segment": event["segment"],
            }
        elif operation == "DELETE":
            customers.pop(customer_id, None)
        else:
            raise ValueError(f"Unsupported CDC operation: {operation}")

    return customers, operation_counts


def build_gold(silver):
    """Aggregate revenue-bearing orders into daily revenue and product rank."""
    daily_revenue = defaultdict(float)
    product_revenue = defaultdict(float)
    product_units = Counter()

    for row in silver:
        if row["status"] not in REVENUE_STATUSES:
            continue
        daily_revenue[row["order_date"]] += row["amount"]
        product_revenue[row["product_id"]] += row["amount"]
        product_units[row["product_id"]] += row["quantity"]

    top_products = sorted(
        (
            {
                "product_id": product_id,
                "product_name": PRODUCTS[product_id]["name"],
                "revenue": round(product_revenue[product_id], 2),
                "units": product_units[product_id],
            }
            for product_id in product_revenue
        ),
        key=lambda item: (-item["revenue"], item["product_id"]),
    )
    daily_revenue = {day: round(total, 2) for day, total in sorted(daily_revenue.items())}
    return daily_revenue, top_products


def reference_results():
    """Independently recompute expected outputs directly from the source data.

    This intentionally uses compact source-level expressions rather than the
    pipeline functions above, so the self-checks compare two code paths.
    """
    valid = []
    reference_drops = Counter()
    for row in RAW_ORDERS:
        if not row["order_id"]:
            reference_drops["valid_order_id"] += 1
        elif row["amount"] <= 0:
            reference_drops["positive_amount"] += 1
        elif row["product_id"] not in PRODUCTS:
            reference_drops["known_product"] += 1
        elif row["status"] not in VALID_STATUSES:
            reference_drops["known_status"] += 1
        else:
            valid.append(row)

    reference_silver = {}
    for row in valid:
        current = reference_silver.get(row["order_id"])
        if current is None or row["event_seq"] > current["event_seq"]:
            reference_silver[row["order_id"]] = row

    reference_daily = {}
    reference_products = {}
    for row in reference_silver.values():
        if row["status"] in REVENUE_STATUSES:
            reference_daily[row["order_date"]] = round(
                reference_daily.get(row["order_date"], 0.0) + row["amount"], 2
            )
            revenue, units = reference_products.get(row["product_id"], (0.0, 0))
            reference_products[row["product_id"]] = (round(revenue + row["amount"], 2), units + row["quantity"])

    reference_top = sorted(
        (
            {
                "product_id": product_id,
                "product_name": PRODUCTS[product_id]["name"],
                "revenue": revenue,
                "units": units,
            }
            for product_id, (revenue, units) in reference_products.items()
        ),
        key=lambda item: (-item["revenue"], item["product_id"]),
    )

    reference_customers = {}
    for event in sorted(CUSTOMER_CDC, key=lambda item: item["cdc_seq"]):
        if event["operation"] == "DELETE":
            reference_customers.pop(event["customer_id"], None)
        else:
            reference_customers[event["customer_id"]] = {
                key: event[key]
                for key in ("customer_id", "customer_name", "email", "city", "segment")
            }

    return {
        "drops": reference_drops,
        "silver_count": len(reference_silver),
        "duplicate_count": len(valid) - len(reference_silver),
        "daily_revenue": reference_daily,
        "top_products": reference_top,
        "customers": reference_customers,
    }


def main():
    bronze = build_bronze(RAW_ORDERS)
    silver, dropped_by_rule, duplicates_dropped = build_silver(bronze)
    customers, cdc_counts = apply_customer_cdc(CUSTOMER_CDC)
    daily_revenue, top_products = build_gold(silver)
    expected = reference_results()

    late_events = [
        row for row in silver
        if row["ingested_at"][:10] > row["order_date"]
    ]
    total_revenue = round(sum(daily_revenue.values()), 2)
    expected_total_revenue = round(sum(expected["daily_revenue"].values()), 2)

    print("RUN bronze_orders_raw =", len(bronze))
    print("RUN silver_expectation_drops =", dict(sorted(dropped_by_rule.items())))
    print("RUN silver_duplicates_dropped =", duplicates_dropped)
    print("RUN silver_orders_clean =", len(silver))
    print("RUN late_arriving_orders_kept =", len(late_events))
    print("RUN customer_cdc_events =", len(CUSTOMER_CDC))
    print("RUN customer_cdc_operations =", dict(sorted(cdc_counts.items())))
    print("RUN customers_current_scd1 =", len(customers))
    print("RUN gold_daily_revenue =", daily_revenue)
    print("RUN gold_total_revenue =", f"{total_revenue:.2f}")
    print("RUN gold_top_products =", top_products)
    print("RUN gold_top_product =", top_products[0])

    checks = [
        ("bronze appends every raw order", len(bronze) == len(RAW_ORDERS)),
        ("expectation drops match reference", dropped_by_rule == expected["drops"]),
        ("duplicate orders match reference", duplicates_dropped == expected["duplicate_count"]),
        ("silver count matches reference", len(silver) == expected["silver_count"]),
        ("silver order IDs are unique", len({row['order_id'] for row in silver}) == len(silver)),
        ("all silver amounts are positive", all(row["amount"] > 0 for row in silver)),
        ("all silver products are known", all(row["product_id"] in PRODUCTS for row in silver)),
        ("all silver statuses are known", all(row["status"] in VALID_STATUSES for row in silver)),
        ("customer SCD1 result matches reference", customers == expected["customers"]),
        ("deleted customer is absent in SCD1", "C002" not in customers),
        ("updated customer email is current", customers["C001"]["email"] == "aisha.khan@example.com"),
        ("daily revenue matches reference", daily_revenue == expected["daily_revenue"]),
        ("top products match reference", top_products == expected["top_products"]),
        ("total revenue reconciles to daily revenue", total_revenue == expected_total_revenue),
    ]

    print("\nSELF-CHECKS")
    failures = 0
    for name, passed in checks:
        print(f"CHECK {name}: {'PASS' if passed else 'FAIL'}")
        failures += 0 if passed else 1

    print(f"\nFINAL RESULT: {'PASS' if failures == 0 else 'FAIL'} ({len(checks) - failures}/{len(checks)} checks passed)")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
