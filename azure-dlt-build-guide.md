# Build Guide — Azure Databricks Retail Orders with Unity Catalog + Delta Live Tables

**For Nikhil D cruz — portfolio piece 10**

> **Project label:** Personal portfolio project built from public documentation with simulated data. Not employer work and not real customer/order data.

## What you will build

In your existing **Databricks Free Edition** workspace (Unity Catalog catalog **`main`**), you will create:

- schemas `landing`, `bronze`, `silver`, and `gold`;
- Unity Catalog volume `main.landing.raw_files`;
- a Lakeflow Declarative Pipeline (Delta Live Tables / DLT) from `azure-dlt-pipeline.py`;
- bronze, silver, and gold retail-order datasets;
- gold daily revenue, top products, and customer summary outputs.

**Pipeline mode:** Serverless if offered, **Triggered** (not Continuous).

**Expected verified result from the local mini-build:**

- 15 raw orders;
- 4 expectation drops — 1 each for `valid_order_id`, `positive_amount`, `known_product`, and `known_status`;
- 2 duplicate order versions dropped;
- 9 clean silver orders;
- 7 customer CDC events → 3 current SCD Type 1 customers;
- daily revenue: 2026-01-05 = 215.00, 2026-01-06 = 145.00, 2026-01-07 = 450.00;
- total revenue = **810.00**;
- top product = **P300 — USB-C Hub, revenue 270.00, units 6**.

---

## Step 0 — Prepare the three sample CSV files

Create these three files on your computer with **exactly** these names and contents.

### File 1: `orders.csv`

```csv
event_id,event_seq,order_id,customer_id,product_id,quantity,amount,status,order_date,ingested_at
E001,1,O1001,C001,P100,2,50.00,paid,2026-01-05,2026-01-05T09:05:00
E002,2,O1002,C002,P200,1,75.00,paid,2026-01-05,2026-01-05T10:10:00
E001,1,O1001,C001,P100,2,50.00,paid,2026-01-05,2026-01-05T09:05:00
E003,3,O1003,C003,P300,2,90.00,shipped,2026-01-05,2026-01-05T12:00:00
E004,4,O1004,C001,P400,1,120.00,delivered,2026-01-06,2026-01-06T08:30:00
E005,5,O1005,C004,P100,1,25.00,paid,2026-01-06,2026-01-06T11:45:00
E006,6,O1006,C002,P300,1,45.00,cancelled,2026-01-06,2026-01-06T13:00:00
E007,7,,C005,P100,1,25.00,paid,2026-01-06,2026-01-06T14:00:00
E008,8,O1008,C005,P200,1,-75.00,paid,2026-01-06,2026-01-06T15:00:00
E009,9,O1009,C006,P999,1,999.00,paid,2026-01-06,2026-01-06T16:00:00
E010,10,O1010,C006,P100,3,75.00,mystery,2026-01-06,2026-01-06T17:00:00
E011,11,O1004,C001,P400,1,120.00,delivered,2026-01-06,2026-01-07T08:00:00
E012,12,O1011,C003,P200,2,150.00,paid,2026-01-07,2026-01-07T09:00:00
E013,13,O1012,C004,P400,1,120.00,paid,2026-01-07,2026-01-09T07:30:00
E014,14,O1013,C005,P300,4,180.00,shipped,2026-01-07,2026-01-07T18:00:00
```

Do not remove the blank `order_id` in the `E007` row. That bad row is intentional.

### File 2: `customers_cdc.csv`

```csv
cdc_seq,operation,customer_id,customer_name,email,city,segment
1,INSERT,C001,Aisha Khan,aisha@example.com,Austin,consumer
2,INSERT,C002,Mateo Ruiz,mateo@example.com,Denver,consumer
3,INSERT,C003,Priya Nair,priya@example.com,Chicago,business
4,UPDATE,C001,Aisha Khan,aisha.khan@example.com,Dallas,consumer
5,INSERT,C004,Jordan Lee,jordan@example.com,Seattle,business
6,DELETE,C002,,,,
7,UPDATE,C003,Priya Nair,priya@example.com,Seattle,business
```

The blank attributes in the DELETE row are intentional.

### File 3: `products.csv`

```csv
product_id,product_name,unit_price
P100,Wireless Mouse,25.00
P200,Mechanical Keyboard,75.00
P300,USB-C Hub,45.00
P400,Noise-Cancelling Headphones,120.00
```

**Checkpoint 0:** You have three files named exactly `orders.csv`, `customers_cdc.csv`, and `products.csv`.

---

## Step 1 — Create the schemas and volume

Open a SQL notebook or the SQL editor in Databricks and run:

```sql
USE CATALOG main;

CREATE SCHEMA IF NOT EXISTS main.landing;
CREATE SCHEMA IF NOT EXISTS main.bronze;
CREATE SCHEMA IF NOT EXISTS main.silver;
CREATE SCHEMA IF NOT EXISTS main.gold;

CREATE VOLUME IF NOT EXISTS main.landing.raw_files;
```

Expected objects:

```text
main.landing.raw_files
main.bronze
main.silver
main.gold
```

> Use catalog `main`, not `retail`. The design document uses `retail` as the production-style name, but your Free Edition workspace build stays in its default catalog, `main`. Do not spend time trying to create a new catalog if Free Edition does not offer it.

**📸 Screenshot checkpoint 1:** The Catalog Explorer tree showing `main` with the `landing`, `bronze`, `silver`, and `gold` schemas.

---

## Step 2 — Upload the CSV files to the volume

1. Open **Catalog**.
2. Navigate to **main → landing → raw_files**.
3. Use **Upload to this volume** (the exact button wording may vary slightly).
4. Upload:
   - `orders.csv`
   - `customers_cdc.csv`
   - `products.csv`
5. Confirm the volume paths are:

```text
/Volumes/main/landing/raw_files/orders.csv
/Volumes/main/landing/raw_files/customers_cdc.csv
/Volumes/main/landing/raw_files/products.csv
```

**📸 Screenshot checkpoint 2:** The `raw_files` volume showing all three CSV files.

---

## Step 3 — Add the DLT source file to your Workspace

1. In Databricks, open **Workspace**.
2. Go to your own user folder.
3. Import or upload **`azure-dlt-pipeline.py`** as a Workspace file.
4. Open it once and confirm the top of the file says **Retail orders pipeline** and the volume path is:

```python
VOLUME_PATH = "/Volumes/main/landing/raw_files"
```

Do not run this file as a normal notebook job. It is pipeline source code; the Lakeflow/DLT runtime supplies the `dlt` module and Spark session when the pipeline runs.

**Checkpoint 3:** `azure-dlt-pipeline.py` is visible in your Workspace folder.

---

## Step 4 — Create the Lakeflow Declarative Pipeline (DLT)

1. In the left navigation, open **Data Engineering** (in some Free Edition layouts this is under **Jobs & Pipelines**).
2. Open **Pipelines**.
3. Click **Create pipeline**. If the UI says **Lakeflow Declarative Pipeline**, that is the current name for the DLT pipeline experience.
4. Configure:

| Setting | Value |
|---|---|
| Pipeline name | `retail_orders_dlt` |
| Product edition | The default available in Free Edition |
| Pipeline mode | **Triggered** |
| Compute | **Serverless** if the option is shown |
| Catalog | `main` |
| Target/default schema | `bronze` |
| Source code | Select `azure-dlt-pipeline.py` from your Workspace folder |

5. Leave continuous mode **off**.
6. Do not add secrets or extra configuration keys for this build.
7. Click **Create**.

Why the default schema is `bronze`: the pipeline source names its datasets with two-part names — for example `silver.orders_clean` and `gold.daily_revenue` — so the silver and gold outputs are directed to their own schemas under catalog `main`. The default schema covers the bronze datasets and the pipeline's starting target.

> If your Free Edition screen uses slightly different labels, match the meaning, not the exact wording: destination catalog `main`, one pipeline source file, serverless where available, and a manually triggered update.

**📸 Screenshot checkpoint 3:** The pipeline settings page before the first run, showing the pipeline name, catalog `main`, and the selected source file.

---

## Step 5 — Run the pipeline once

1. Open the `retail_orders_dlt` pipeline.
2. Click **Start** or **Run** for one update.
3. Wait for the update to finish.
4. Open the pipeline graph.

Expected graph flow:

```text
orders_raw ───────────────► orders_clean ───────────────► daily_revenue
products ─────────────────► orders_clean ───────────────► top_products
customers_cdc_raw ────────► customers (APPLY CHANGES) ──► customer_summary
orders_clean + customers ───────────────────────────────► customer_summary
```

Possible first-run issues and what they mean:

- **Volume path not found:** recheck Step 2 paths character-for-character.
- **Schema or catalog error:** confirm the pipeline destination catalog is `main` and that Step 1 completed.
- **`dlt` import error:** the file was probably run as a normal notebook instead of as pipeline source. Create/run it through Pipelines.
- **Expectation failure on `order_date_present`:** do not change the rule to make the run pass. Check that `orders.csv` is the exact file from Step 0.

**📸 Screenshot checkpoint 4:** The successful pipeline graph with all datasets complete.

---

## Step 6 — Check the DLT expectation results

In the pipeline run view, open the data-quality / expectations information for `orders_clean` (the UI may place it in the run details, the dataset details panel, or an **Expectations** tab).

Expected dropped-row counts:

| Expectation | Expected dropped rows |
|---|---:|
| `valid_order_id` | 1 |
| `positive_amount` | 1 |
| `known_product` | 1 |
| `known_status` | 1 |
| `positive_quantity` | 0 in the sample data |
| `order_date_present` (`expect_or_fail`) | 0 failures |

The four sample-data drops plus two duplicate order versions explain the move from 15 bronze orders to 9 silver orders.

**📸 Screenshot checkpoint 5:** The `orders_clean` expectation metrics, if your Free Edition pipeline view exposes them. If the metrics panel is not available in Free Edition, use the Step 7 row-count queries as your verification evidence and note that difference honestly.

---

## Step 7 — Verify bronze, silver, and customer CDC

Run these queries in a SQL notebook or SQL editor:

```sql
SELECT COUNT(*) AS bronze_orders
FROM main.bronze.orders_raw;
-- Expected: 15

SELECT COUNT(*) AS silver_orders
FROM main.silver.orders_clean;
-- Expected: 9

SELECT COUNT(*) AS current_customers
FROM main.silver.customers;
-- Expected: 3

SELECT customer_id, customer_name, email, city, segment
FROM main.silver.customers
ORDER BY customer_id;
```

Expected current customers after SCD Type 1:

| customer_id | customer_name | email | city | segment |
|---|---|---|---|---|
| C001 | Aisha Khan | aisha.khan@example.com | Dallas | consumer |
| C003 | Priya Nair | priya@example.com | Seattle | business |
| C004 | Jordan Lee | jordan@example.com | Seattle | business |

Checks visible in that result:

- `C001` has the updated email and Dallas city;
- `C002` is absent because the CDC feed deleted it;
- `C003` has the updated Seattle city.

Optional duplicate check:

```sql
SELECT order_id, COUNT(*) AS rows_per_order
FROM main.silver.orders_clean
GROUP BY order_id
HAVING COUNT(*) > 1;
-- Expected: no rows
```

**📸 Screenshot checkpoint 6:** The `silver.customers` result showing the three current customers.

---

## Step 8 — Verify the gold tables

### Daily revenue

```sql
SELECT order_date, revenue, orders, units
FROM main.gold.daily_revenue
ORDER BY order_date;
```

Expected:

| order_date | revenue | orders | units |
|---|---:|---:|---:|
| 2026-01-05 | 215.00 | 3 | 5 |
| 2026-01-06 | 145.00 | 2 | 2 |
| 2026-01-07 | 450.00 | 3 | 7 |

Total check:

```sql
SELECT SUM(revenue) AS total_revenue
FROM main.gold.daily_revenue;
-- Expected: 810.00
```

The cancelled order `O1006` is present in silver but correctly contributes nothing to gold revenue.

### Top products

```sql
SELECT product_id, product_name, revenue, units, orders
FROM main.gold.top_products
ORDER BY revenue DESC, product_id;
```

Expected:

| product_id | product_name | revenue | units | orders |
|---|---|---:|---:|---:|
| P300 | USB-C Hub | 270.00 | 6 | 2 |
| P400 | Noise-Cancelling Headphones | 240.00 | 2 | 2 |
| P200 | Mechanical Keyboard | 225.00 | 3 | 2 |
| P100 | Wireless Mouse | 75.00 | 3 | 2 |

### Customer summary

```sql
SELECT *
FROM main.gold.customer_summary
ORDER BY monetary_value DESC;
```

Use this as a shape check: the output should contain recency, frequency, and monetary fields. Do not quote a customer-summary number publicly until you have read it from your actual Databricks result.

**📸 Screenshot checkpoint 7:** The `gold.daily_revenue` result showing 215.00 / 145.00 / 450.00.

**📸 Screenshot checkpoint 8:** The `gold.top_products` result showing USB-C Hub first at 270.00.

---

## Step 9 — Capture the Unity Catalog evidence

1. Open **Catalog Explorer**.
2. Navigate to **main → gold → daily_revenue**.
3. Capture the table details and, if available, open the **Lineage** tab.
4. Repeat for `main.silver.orders_clean` if time allows.

Useful final evidence set:

1. volume with the three CSV files;
2. successful DLT pipeline graph;
3. expectation metrics or the verification-query results;
4. `silver.customers` with 3 current rows;
5. `gold.daily_revenue` with the three expected rows;
6. `gold.top_products` with USB-C Hub first;
7. Unity Catalog lineage view, if Free Edition exposes it for these objects.

---

## Step 10 — Final reconciliation checklist

Before calling the live build complete, confirm each line:

```text
[ ] main.bronze.orders_raw has 15 rows
[ ] 4 orders dropped by expectations (1 per failed sample rule)
[ ] 2 duplicate order versions dropped
[ ] main.silver.orders_clean has 9 rows and no duplicate order_id
[ ] main.silver.customers has 3 rows; C002 is absent
[ ] Gold daily revenue is 215.00 + 145.00 + 450.00 = 810.00
[ ] Top product is P300 USB-C Hub: 270.00 revenue, 6 units
[ ] Pipeline graph completed successfully in Triggered mode
[ ] Screenshots saved for the volume, pipeline graph, and gold outputs
```

If a Databricks number differs from this list, do not edit the expected values to match. Stop, compare the uploaded CSV with Step 0, inspect the expectation metrics, and find which stage diverged first: bronze count, expectation drops, duplicate count, silver count, then gold.

---

## What to do after the build

- Keep the pipeline in **Triggered** mode; rerun it manually only when you add a new sample file or change the source code.
- Use the gold daily-revenue or top-products screenshot with the LinkedIn post in `linkedin-companion-post-azure-dlt.md`.
- Put the code/repository link in the **first comment**, not in the post text, if you publish the code.
- When describing the project, keep the label attached: **personal project, built from public documentation, simulated data**.
