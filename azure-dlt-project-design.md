# Azure Databricks Retail Orders — Unity Catalog + Delta Live Tables (DLT)

**Portfolio piece 10 for Nikhil D cruz**

> **Project label:** This is a personal portfolio project built from public Databricks documentation with small, deterministic, simulated data. It is not employer work, does not use real customer or order data, and does not represent a production system at any company.

## 1. Business problem

An online retailer receives order events and customer changes from storefront and operational systems. The files look simple, but the data arriving in the lake is not analytics-ready:

- the same order can be delivered more than once;
- order versions can arrive after the business date they belong to;
- rows can have a missing order ID, a negative amount, an unknown product, or an unknown order status;
- customer records change over time and can also be deleted;
- cancelled orders must not be counted as revenue.

Business users still need numbers they can trust every day:

1. **Daily revenue** — how much revenue was earned on each order date?
2. **Top products** — which products produced the most revenue and units?
3. **Customer behaviour** — who bought recently, how often, and for how much?

The project solves this with a declarative medallion pipeline on Azure Databricks:

- **Bronze** preserves every raw order event.
- **Silver** applies explicit data-quality expectations, removes duplicate orders, and applies customer CDC as SCD Type 1.
- **Gold** publishes daily revenue, top products, and an RFM-lite customer summary.

The important design principle is accounting: every bronze order must be traceable to exactly one outcome — a clean silver order, an expectation drop, or a duplicate drop.

---

## 2. Architecture

```text
Simulated source CSV files
  orders.csv
  customers_cdc.csv
  products.csv
          |
          v
Unity Catalog Volume
  main.landing.raw_files              (Free Edition build)
  retail.landing.raw_files            (named production-style catalog)
          |
          | Auto Loader / cloudFiles (streaming CSV reads)
          v
BRONZE — Delta Live Tables streaming tables / view
  bronze.orders_raw                   append-only raw order events
  bronze.products                     product reference data
  bronze.customers_cdc_raw            sequenced customer CDC events
          |
          | DLT Expectations + business-key dedupe
          | APPLY CHANGES for customer CDC
          v
SILVER — trusted current-state data
  silver.orders_clean                 one row per order_id
  silver.orders_invalid               diagnostic view of failed rows
  silver.customers                    current customer state, SCD Type 1
          |
          | batch aggregations (materialized views in Unity Catalog)
          v
GOLD — business-facing outputs
  gold.daily_revenue
  gold.top_products
  gold.customer_summary               RFM-lite
          |
          v
Databricks SQL / Power BI / dashboards / ad-hoc analysis
```

### Why Delta Live Tables / Lakeflow Declarative Pipelines?

Delta Live Tables is now part of the Lakeflow Declarative Pipelines naming, but the Python module and programming model used in this project are still the familiar `dlt` model. The pipeline is declarative:

- each function declares a dataset and its upstream dependency;
- Lakeflow builds the dependency graph;
- streaming tables and materialized views are refreshed in the right order;
- expectations are declared beside the dataset they protect;
- pipeline configuration controls the target catalog/schema, execution mode, and compute.

That is a useful contrast with a hand-written notebook framework: the code states **what each table should be**, while the pipeline runtime manages orchestration inside the pipeline.

---

## 3. Source data

All sample data is simulated. The same three files are used by the local mini-build and the Databricks build guide.

### 3.1 `orders.csv`

One row is an order event. The file deliberately contains duplicates and bad rows.

| Column | Type | Meaning |
|---|---|---|
| `event_id` | STRING | Source event identifier |
| `event_seq` | INT | Source event sequence |
| `order_id` | STRING | Business key for an order |
| `customer_id` | STRING | Customer who placed the order |
| `product_id` | STRING | Product identifier |
| `quantity` | INT | Units ordered |
| `amount` | DECIMAL(10,2) | Order amount |
| `status` | STRING | `paid`, `shipped`, `delivered`, or `cancelled` for valid rows |
| `order_date` | DATE | Business date used by gold revenue |
| `ingested_at` | TIMESTAMP | When the simulated source event landed |

Messiness intentionally included:

- one exact duplicate delivery of order `O1001`;
- one later duplicate version of order `O1004`;
- one row with a null `order_id`;
- one row with amount `-75.00`;
- one row with unknown product `P999`;
- one row with unknown status `mystery`;
- records that arrive after their `order_date`, including order `O1012`.

### 3.2 `customers_cdc.csv`

A small change-data-capture feed with `INSERT`, `UPDATE`, and `DELETE` operations.

| Column | Type | Meaning |
|---|---|---|
| `cdc_seq` | INT | Ordering column for APPLY CHANGES |
| `operation` | STRING | `INSERT`, `UPDATE`, or `DELETE` |
| `customer_id` | STRING | CDC key |
| `customer_name` | STRING | Current-state attribute |
| `email` | STRING | Simulated email address |
| `city` | STRING | Current city |
| `segment` | STRING | `consumer` or `business` |

The feed contains 7 events: 4 inserts, 2 updates, and 1 delete. SCD Type 1 should therefore finish with 3 current customers.

### 3.3 `products.csv`

| Column | Type | Meaning |
|---|---|---|
| `product_id` | STRING | Product key |
| `product_name` | STRING | Display name |
| `unit_price` | DECIMAL(10,2) | Catalogue price |

Products are `P100` Wireless Mouse, `P200` Mechanical Keyboard, `P300` USB-C Hub, and `P400` Noise-Cancelling Headphones.

---

## 4. Medallion design

## 4.1 Bronze — preserve the landing data

### `bronze.orders_raw`

- Reads `orders.csv` from the Unity Catalog volume with Auto Loader (`cloudFiles`) as a stream.
- Appends raw events without applying business filters.
- Adds pipeline metadata such as `_pipeline_ingested_at` and `_source_file`.
- Keeps duplicates and bad rows so the source delivery can be audited and replayed.

Bronze is not the place to silently fix data. If bronze filtered bad rows, the pipeline could no longer prove what arrived.

### `bronze.products`

- Loads the small product file as reference data.
- Used by silver to validate that an order's `product_id` is known and to attach `product_name`.

### `bronze.customers_cdc_raw`

- Streams the CDC file without changing operation order.
- Preserves `cdc_seq`, which APPLY CHANGES later uses as its sequence column.

## 4.2 Silver — enforce the contract

### `silver.orders_clean`

Silver performs three distinct jobs:

1. **Expectation filtering** — invalid rows are dropped by named rules.
2. **Product enrichment/validation** — orders are joined to products; an unmatched product fails `known_product`.
3. **Deduplication** — the output keeps one row per `order_id`.

Revenue logic does **not** belong in the expectation layer. A cancelled order is a valid business record, so it stays in silver. Gold decides that cancelled orders are not revenue.

### Expectations used

| Expectation | Rule | Behaviour | Purpose |
|---|---|---|---|
| `valid_order_id` | `order_id IS NOT NULL AND order_id <> ''` | `expect_or_drop` | An order without its business key cannot be reconciled |
| `positive_amount` | `amount > 0` | `expect_or_drop` | Negative order amounts are invalid in this source contract |
| `positive_quantity` | `quantity > 0` | `expect_or_drop` | Quantity must be a real purchased amount |
| `known_product` | `product_name IS NOT NULL` after product join | `expect_or_drop` | Prevents unknown SKUs entering trusted data |
| `known_status` | `status IN ('paid', 'shipped', 'delivered', 'cancelled')` | `expect_or_drop` | Rejects unmapped source statuses |
| `order_date_present` | `order_date IS NOT NULL` | `expect_or_fail` | Daily revenue cannot be built safely without a business date |

Python form used in `azure-dlt-pipeline.py`:

```python
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id <> ''")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect_or_drop("positive_quantity", "quantity > 0")
@dlt.expect_or_drop("known_product", "product_name IS NOT NULL")
@dlt.expect_or_drop(
    "known_status",
    "status IN ('paid', 'shipped', 'delivered', 'cancelled')",
)
@dlt.expect_or_fail("order_date_present", "order_date IS NOT NULL")
```

The three expectation styles have different jobs:

- `@dlt.expect(...)` records a quality metric but retains the row — useful for warnings.
- `@dlt.expect_or_drop(...)` drops and meters the row — useful for rows that violate a source contract but should not stop the whole refresh.
- `@dlt.expect_or_fail(...)` fails the pipeline update — reserved for a condition that makes downstream output unsafe to publish.

#### Important quarantine nuance

`expect_or_drop` drops a row from the target dataset; it does not automatically write that row to a separate quarantine table. The pipeline therefore also defines `silver.orders_invalid` as a diagnostic view over bronze using the negated silver predicates. That makes failed rows inspectable in this learning project.

A regulated production design could instead:

- persist invalid records to a governed Delta quarantine table;
- attach the failed rule name and source-file metadata;
- set a retention period and restricted grants;
- alert on quarantine volume;
- replay corrected source files from bronze.

### `silver.customers` — CDC with APPLY CHANGES

Customer changes are not a simple append. The target must represent the customer's **current** state.

The pipeline creates a streaming table and applies the CDC stream into it:

```python
dlt.create_streaming_table("silver.customers")

dlt.apply_changes(
    target="silver.customers",
    source="bronze.customers_cdc_raw",
    keys=["customer_id"],
    sequence_by=col("cdc_seq"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation"],
    stored_as_scd_type=1,
)
```

Semantics:

- key: `customer_id`;
- ordering: `cdc_seq`;
- `INSERT` and `UPDATE` upsert the current row;
- `DELETE` removes the current row when `operation = 'DELETE'`;
- `operation` is a control column and is not stored in the target;
- SCD Type 1 keeps no history.

If the business later needs address or segment history, the same feed can be stored as SCD Type 2 instead, with effective start/end timestamps and a current-row flag. That is deliberately out of scope here because the stated requirement is a current customer dimension.

## 4.3 Gold — publish answers, not raw detail

Gold reads silver as batch data (`dlt.read`), so Lakeflow publishes these datasets as materialized views in Unity Catalog and refreshes them with the pipeline.

### `gold.daily_revenue`

Grain: one row per `order_date`.

Measures:

- `revenue` — sum of `amount`;
- `orders` — distinct `order_id` count;
- `units` — sum of `quantity`.

Filter: only `paid`, `shipped`, and `delivered` orders. Cancelled orders remain valid in silver but contribute no revenue.

### `gold.top_products`

Grain: one row per product.

Measures:

- revenue;
- units;
- distinct orders.

Sorted by revenue descending. This answers which products drive revenue, not merely which products appear most often.

### `gold.customer_summary` — RFM-lite

Grain: one row per customer with at least one revenue-bearing order, joined to the current customer dimension where available.

Fields:

- `last_order_date`;
- `recency_days` — days between the customer's last order date and the latest order date present in the dataset;
- `frequency_orders` — distinct revenue-bearing orders;
- `monetary_value` — total revenue-bearing amount;
- `units_purchased`;
- current customer attributes from `silver.customers`.

This is deliberately called **RFM-lite**: recency is relative to the dataset's maximum order date, not a live wall-clock timestamp, which keeps the portfolio build deterministic and testable.

---

## 5. Unity Catalog design

## 5.1 Catalog strategy

The production-style design names the catalog **`retail`**:

```text
retail
├── landing
│   └── raw_files                 VOLUME
├── bronze
│   ├── orders_raw                STREAMING TABLE
│   ├── products                  MATERIALIZED VIEW
│   └── customers_cdc_raw         VIEW
├── silver
│   ├── orders_clean              STREAMING TABLE
│   ├── orders_invalid            VIEW
│   └── customers                 STREAMING TABLE (SCD 1)
└── gold
    ├── daily_revenue             MATERIALIZED VIEW
    ├── top_products              MATERIALIZED VIEW
    └── customer_summary          MATERIALIZED VIEW
```

### Free Edition mapping — read this before building

Databricks Free Edition workspaces are Unity Catalog-enabled and provide a default catalog. In Nikhil D cruz's existing Free Edition workspace, that catalog is **`main`**, as already used by his metadata-driven Databricks framework project.

Therefore the hands-on build uses:

```text
main
├── landing.raw_files
├── bronze.*
├── silver.*
└── gold.*
```

Do **not** try to force a new `retail` catalog if the Free Edition workspace does not allow catalog creation. The medallion design is identical; only the catalog name changes. If a paid Azure Databricks workspace allows a dedicated catalog, the same pipeline can be retargeted to `retail`.

The pipeline destination is configured with:

- **Catalog:** `main`
- **Default schema:** `bronze`
- Individual dataset names in the source use two-part names such as `silver.orders_clean` and `gold.daily_revenue`, so each layer is published to its intended schema under the selected catalog.

## 5.2 Volume

The landing volume is:

```text
Catalog: main
Schema:  landing
Volume:  raw_files
Path:    /Volumes/main/landing/raw_files/
```

Files:

```text
/Volumes/main/landing/raw_files/orders.csv
/Volumes/main/landing/raw_files/customers_cdc.csv
/Volumes/main/landing/raw_files/products.csv
```

A Unity Catalog volume is appropriate for this Free Edition build because the sources are small files and the volume gives governed file access without configuring external storage credentials.

In production on Azure, the equivalent design would usually place larger source files in **ADLS Gen2**, registered through a Unity Catalog storage credential and external location, while retaining the same bronze/silver/gold table design.

## 5.3 Naming rules

- Catalog and schema names are lower-case and business-oriented.
- Bronze names describe the source object: `orders_raw`, `customers_cdc_raw`.
- Silver names describe the trusted entity: `orders_clean`, `customers`.
- Gold names describe the business output: `daily_revenue`, `top_products`, `customer_summary`.
- No environment name is embedded in a table name; the catalog/workspace provides environment separation.
- Delta table names do not need a `tbl_` prefix or a file-format suffix.

## 5.4 Grants and ownership

Unity Catalog separates **ownership** from **privileges**. The pipeline/service principal should own or have sufficient privileges on the objects it creates and refreshes. Analysts should receive read access only to the layers they need — normally gold, not raw customer data.

Illustrative grants for the production-style `retail` catalog:

```sql
-- Data engineers can use the catalog and inspect the governed layers.
GRANT USE CATALOG ON CATALOG retail TO `data_engineers`;
GRANT USE SCHEMA ON SCHEMA retail.bronze TO `data_engineers`;
GRANT USE SCHEMA ON SCHEMA retail.silver TO `data_engineers`;
GRANT USE SCHEMA ON SCHEMA retail.gold TO `data_engineers`;
GRANT SELECT ON SCHEMA retail.gold TO `data_engineers`;

-- Analysts receive the serving layer only.
GRANT USE CATALOG ON CATALOG retail TO `retail_analysts`;
GRANT USE SCHEMA ON SCHEMA retail.gold TO `retail_analysts`;
GRANT SELECT ON TABLE retail.gold.daily_revenue TO `retail_analysts`;
GRANT SELECT ON TABLE retail.gold.top_products TO `retail_analysts`;

-- A pipeline identity needs controlled access to land source files.
GRANT USE SCHEMA ON SCHEMA retail.landing TO `retail_pipeline`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME retail.landing.raw_files
  TO `retail_pipeline`;
```

For the Free Edition build, replace `retail` with `main` and use only groups/users that actually exist in the workspace. Do not grant broad `ALL PRIVILEGES` just to make a learning build work; if a permission error occurs, grant the specific missing privilege and record it.

Security notes:

- Customer email is PII in a real system, even though every address in this project is simulated.
- Keep `silver.customers` restricted; publish only the customer attributes the use case needs.
- Unity Catalog supports governance features such as column masks and row filters in appropriately configured workspaces; use them before exposing real customer-level data.
- Secrets never belong in pipeline code or table properties.

## 5.5 Lineage and audit

Unity Catalog and the pipeline runtime provide several complementary evidence trails:

- **Catalog Explorer lineage** shows upstream and downstream objects for tables and views, including the path from bronze through silver to gold where lineage is captured.
- **DLT pipeline graph** shows dataset dependencies and the success/failure state of each node.
- **Pipeline event log / data-quality metrics** records expectation pass/drop/fail counts for a run.
- **Delta table history** (`DESCRIBE HISTORY`) shows table versions and operations for Delta tables.
- **Query history and audit logs**, where enabled for the workspace/account, provide who ran what and when. Exact system-table availability can vary by workspace configuration and edition.
- **Volume file metadata** and the bronze `_source_file` column connect a raw row back to the landed file that produced it.

For the portfolio build, the most useful screenshots are therefore the pipeline graph, the expectation metrics, the gold tables in Catalog Explorer, and a lineage view if the Free Edition workspace exposes it.

---

## 6. DLT implementation choices

## 6.1 Python is the primary syntax

The deployable source is in **`azure-dlt-pipeline.py`** and uses:

```python
import dlt

@dlt.table(...)
def orders_clean():
    ...
```

Python is chosen because this project needs:

- Auto Loader setup with explicit schemas;
- a streaming/static product join;
- streaming deduplication;
- APPLY CHANGES for CDC;
- RFM-style date logic in gold.

## 6.2 SQL alternative

The same ideas can be expressed in SQL DLT syntax. For example:

```sql
CREATE STREAMING TABLE silver.orders_clean (
  CONSTRAINT valid_order_id
    EXPECT (order_id IS NOT NULL AND order_id <> '') ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount
    EXPECT (amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT known_status
    EXPECT (status IN ('paid', 'shipped', 'delivered', 'cancelled'))
    ON VIOLATION DROP ROW,
  CONSTRAINT order_date_present
    EXPECT (order_date IS NOT NULL) ON VIOLATION FAIL UPDATE
)
AS
SELECT *
FROM STREAM(bronze.orders_raw);
```

And the CDC target can be expressed as:

```sql
CREATE STREAMING TABLE silver.customers;

APPLY CHANGES INTO silver.customers
FROM STREAM(bronze.customers_cdc_raw)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY cdc_seq
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 1;
```

Only one implementation should be deployed for a given target table. The project ships Python as the primary source; the SQL above is an alternative illustration, not a second pipeline to run over the same tables.

## 6.3 Streaming tables vs materialized views

| Dataset type | Used for | Reason |
|---|---|---|
| Streaming table | `bronze.orders_raw`, `silver.orders_clean`, `silver.customers` | Incremental append/CDC processing and continuously maintainable current outputs |
| View | `bronze.customers_cdc_raw`, `silver.orders_invalid` | A defined transformation over source data without a separate serving table contract |
| Materialized view | `bronze.products`, `gold.*` | Batch reference data and aggregate outputs refreshed by the pipeline |

In Unity Catalog, a DLT dataset backed by a streaming input is published as a streaming table; a dataset backed by a batch query is published as a materialized view.

## 6.4 Triggered vs continuous execution

| Mode | Behaviour | Fit |
|---|---|---|
| **Triggered** | Runs one update when started, processes available data, then stops | Best for this Free Edition portfolio build and for hourly/daily production reporting |
| **Continuous** | Keeps the pipeline running and processes new data as it arrives | Only justified when the business needs near-real-time outputs and accepts always-on compute cost |

The build guide uses **triggered** mode. Daily revenue and product ranking do not need continuous execution.

## 6.5 Serverless compute

Lakeflow Declarative Pipelines can run on serverless compute, which removes cluster sizing and management from the pipeline definition. The Free Edition build should select serverless if the workspace presents that option.

Production cost and performance still need attention:

- serverless does not make inefficient data layouts free;
- very small files can create disproportionate processing overhead;
- continuous mode costs more than a short triggered update;
- pipeline edition, runtime channel, and data volume affect Databricks unit consumption.

---

## 7. Verified mini-build results

The local simulation in **`azure-dlt-mini-build.py`** implements the same rules with Python's standard library only. It was run before the Databricks guide and LinkedIn draft were finalized.

### Run output

```text
RUN bronze_orders_raw = 15
RUN silver_expectation_drops = {'known_product': 1, 'known_status': 1, 'positive_amount': 1, 'valid_order_id': 1}
RUN silver_duplicates_dropped = 2
RUN silver_orders_clean = 9
RUN late_arriving_orders_kept = 2
RUN customer_cdc_events = 7
RUN customer_cdc_operations = {'DELETE': 1, 'INSERT': 4, 'UPDATE': 2}
RUN customers_current_scd1 = 3
RUN gold_daily_revenue = {'2026-01-05': 215.0, '2026-01-06': 145.0, '2026-01-07': 450.0}
RUN gold_total_revenue = 810.00
RUN gold_top_products = [{'product_id': 'P300', 'product_name': 'USB-C Hub', 'revenue': 270.0, 'units': 6}, {'product_id': 'P400', 'product_name': 'Noise-Cancelling Headphones', 'revenue': 240.0, 'units': 2}, {'product_id': 'P200', 'product_name': 'Mechanical Keyboard', 'revenue': 225.0, 'units': 3}, {'product_id': 'P100', 'product_name': 'Wireless Mouse', 'revenue': 75.0, 'units': 3}]
RUN gold_top_product = {'product_id': 'P300', 'product_name': 'USB-C Hub', 'revenue': 270.0, 'units': 6}
FINAL RESULT: PASS (14/14 checks passed)
```

### Reconciliation

```text
Bronze orders                         15
Expectation drops                     -4
  valid_order_id                       1
  positive_amount                      1
  known_product                        1
  known_status                         1
Duplicate order versions              -2
Silver clean orders                    9
```

Gold revenue reconciliation:

| Order date | Revenue |
|---|---:|
| 2026-01-05 | 215.00 |
| 2026-01-06 | 145.00 |
| 2026-01-07 | 450.00 |
| **Total** | **810.00** |

Top products by revenue:

| Rank | Product | Revenue | Units |
|---:|---|---:|---:|
| 1 | P300 — USB-C Hub | 270.00 | 6 |
| 2 | P400 — Noise-Cancelling Headphones | 240.00 | 2 |
| 3 | P200 — Mechanical Keyboard | 225.00 | 3 |
| 4 | P100 — Wireless Mouse | 75.00 | 3 |

Customer CDC reconciliation:

```text
CDC events              7
  INSERT                4
  UPDATE                2
  DELETE                1
Current SCD 1 customers 3
```

The mini-build's 14 self-checks all passed. Its checks recompute the expected drops, silver count, CDC result, daily revenue, product ranking, and total from the source data through a separate reference code path.

> The Databricks run should be compared with these numbers, but a screenshot or actual Databricks result should still be captured during the live build. The mini-build proves the logic locally; it is not presented as a Databricks execution result.

---

## 8. Late data and replay behaviour

A late event is not automatically bad data. In this design:

- bronze appends it with its source `ingested_at` timestamp;
- silver keeps the business `order_date` from the event;
- gold groups by `order_date`, so a refreshed gold output places the revenue on the correct business day;
- the source file remains in the volume for replay.

Two silver records in the simulated result arrived after their order date and were retained. That behaviour is preferable to dropping data solely because it missed an arbitrary ingestion-day boundary.

Replay rule: because silver deduplicates on `order_id` and gold is derived from silver, replaying the same landed file should not double-count revenue. If a source can send **changed** versions of an order rather than simple duplicates, model orders as CDC too and use APPLY CHANGES with an explicit sequence column instead of relying on streaming `dropDuplicates`.

---

## 9. Orchestration and production add-ons

The DLT pipeline manages dependencies **inside** the pipeline. Production orchestration manages everything around it.

### Databricks Workflows

Use Workflows when the surrounding jobs are also in Databricks:

- run the DLT pipeline as a pipeline task;
- schedule it daily or trigger it after upstream tasks;
- add data-quality or notification tasks;
- pass the environment/catalog as job parameters;
- alert on failure.

### Azure Data Factory

Use Azure Data Factory when orchestration must coordinate wider Azure or enterprise systems:

- wait for files or upstream Azure services;
- call a Databricks pipeline activity/job;
- coordinate Synapse, Azure SQL, or other non-Databricks steps;
- centralize cross-platform scheduling and monitoring.

Do not use both tools to schedule the same pipeline run. Choose one control plane and make the dependency explicit.

### Azure Key Vault and secrets

- Store API keys, service credentials, and connection secrets in Azure Key Vault.
- Expose them to Databricks through an Azure Key Vault-backed secret scope where required.
- Reference secrets in configuration; never hard-code them in `azure-dlt-pipeline.py`, notebooks, table properties, or Git.
- The sample CSV design needs no secret. Secrets become relevant when real source systems, webhooks, or external databases are added.

### ADLS Gen2

For production-scale Azure storage:

- land files in ADLS Gen2 containers by source and date;
- register the location in Unity Catalog with a storage credential and external location;
- keep Unity Catalog as the governance layer over tables and files;
- apply lifecycle rules to raw data;
- compact/optimize Delta tables based on query patterns and file sizes.

### Serving

- **Databricks SQL** is the natural first serving layer for gold tables because it reads the same Unity Catalog objects and respects their grants.
- **Power BI** can connect to Databricks SQL warehouses / Azure Databricks for dashboards over `gold.daily_revenue`, `gold.top_products`, and approved customer aggregates.
- **Azure Synapse** is optional, not required. Consider it only if an organisation already standardizes on Synapse for downstream consumption or needs a specific integration. Adding Synapse just to copy the same gold tables creates another security, freshness, and reconciliation boundary.

### Monitoring and operations

Production operation should add:

- pipeline failure alerts;
- expectation-drop thresholds, not just pass/fail;
- freshness checks on the latest `order_date` and source file;
- bronze-to-silver reconciliation counts by run;
- gold total reconciliation back to silver;
- cost review by pipeline and execution mode;
- data-retention rules for raw files, invalid records, and Delta table history.

---

## 10. Cost notes

- **Free Edition build:** intended for learning and portfolio work within the Free Edition workspace limits. The sample data is tiny.
- **Triggered mode:** generally the economical default for daily reporting because compute stops after the update.
- **Continuous mode:** buys lower latency with always-on compute; it is not justified by this use case.
- **Serverless DLT:** removes cluster management but production usage is still metered. Pipeline edition, update frequency, data volume, and inefficient small-file patterns affect cost.
- **ADLS Gen2:** storage itself is only part of the bill; transactions, replication choices, lifecycle tiering, and downstream reads also matter.
- **Power BI / Synapse:** licensing and compute are separate from the Databricks pipeline cost.

The correct production question is not “Is DLT expensive?” but “What freshness does the business need, and what is the cheapest execution mode that safely meets it?” For daily retail revenue, a scheduled triggered update is the starting point.

---

## 11. Limitations and honest boundaries

- This is a personal project with simulated data, not a production retail platform.
- The local mini-build proves the transformation logic in Python; it does not prove cloud performance or scale.
- DLT `dropDuplicates` is appropriate for the duplicate deliveries in the sample. A real order-change feed with competing versions should use CDC/APPLY CHANGES semantics.
- `expect_or_drop` is a filtering and metering mechanism, not a complete quarantine platform. The diagnostic view is included so dropped rows remain inspectable in the portfolio build.
- SCD Type 1 intentionally discards customer history. It should not be used where audit history is a requirement.
- Free Edition features, quotas, and available pipeline options can differ from a paid Azure Databricks workspace.

---

## 12. Files in this project package

| File | Purpose |
|---|---|
| `azure-dlt-project-design.md` | This design document |
| `azure-dlt-pipeline.py` | Lakeflow Declarative Pipelines / DLT Python source for Databricks |
| `azure-dlt-mini-build.py` | Local standard-library simulation with self-checks |
| `azure-dlt-build-guide.md` | Step-by-step Databricks Free Edition build and verification guide |
| `linkedin-companion-post-azure-dlt.md` | Ready-to-paste LinkedIn draft using the verified mini-build numbers |

## 13. Interview explanation in one minute

“I built a personal Azure Databricks retail-orders project with Unity Catalog and Delta Live Tables. Raw order and customer-CDC files land in a Unity Catalog volume. Bronze keeps every event, silver uses DLT Expectations to drop named bad rows, deduplicates orders, and applies customer CDC with APPLY CHANGES as SCD Type 1. Gold publishes daily revenue, top products, and an RFM-lite customer summary. In the verified local simulation, 15 raw orders became 9 clean orders after 4 expectation drops and 2 duplicate drops, producing $810.00 of revenue; the top product was the USB-C Hub at $270.00. The design keeps every number reconcilable back to bronze.”

That explanation is accurate only with the project label attached: **personal project, public documentation, simulated data**.
