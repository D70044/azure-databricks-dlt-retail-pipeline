# Azure Databricks Retail Pipeline — Unity Catalog + Delta Live Tables

End-to-end data engineering project built live in a Databricks workspace: an online-retail orders pipeline using **Unity Catalog**, **Delta Live Tables (Lakeflow Declarative Pipelines)**, and **Delta Lake** tables in a medallion (bronze → silver → gold) layout.

> Personal portfolio project built from public Databricks documentation with simulated data. Not employer work.
![Completed Delta Live Tables pipeline graph](Screenshot%202026-12-07%20170650.png)

## What it does

Raw retail data lands as CSV files in a Unity Catalog **volume**. A single declarative pipeline then:

- **Bronze** — streams the raw files into Delta tables (`orders_raw`, `customers_cdc_raw`, `products`)
- **Silver** — cleans orders with **DLT expectations** (invalid rows are dropped and also captured in an `orders_invalid` diagnostic table), deduplicates order versions, and applies customer CDC with **APPLY CHANGES INTO** as **SCD Type 1**
- **Gold** — publishes `daily_revenue`, `top_products`, and `customer_summary` for reporting

## Verified live results

The pipeline was run in the workspace and every output was checked against a local simulation of the same logic (`azure-dlt-mini-build.py`, 14 self-checks):

| Check | Expected | Live result |
|---|---|---|
| Bronze orders | 15 raw rows | 15 ✅ |
| Expectation drops | 4 (bad ID, negative amount, unknown product, unknown status) | 4 ✅ |
| Silver clean orders | 9 (after 2 duplicate versions dropped) | 9 ✅ |
| Customer CDC | 7 events (4 insert, 2 update, 1 delete) → 3 current customers | 3 ✅ |
| Gold revenue 2026-01-05 | $215.00 (3 orders, 5 units) | $215.00 ✅ |
| Gold revenue 2026-01-06 | $145.00 (2 orders, 2 units) | $145.00 ✅ |
| Gold revenue 2026-01-07 | $450.00 (3 orders, 7 units) | $450.00 ✅ |
| Top product | P300 USB-C Hub, $270 (6 units) | $270 ✅ |

Current customers after SCD Type 1: C001 Aisha Khan (Dallas), C003 Priya Nair (Seattle), C004 Jordan Lee (Seattle); C002 correctly absent (deleted by CDC).

## Real build notes (things that actually happened)

- In the current Lakeflow editor, the pipeline source lives in `transformations/my_transformation.py`; the code in this repo (`azure-dlt-pipeline.py`) is that same source.
- This runtime rejects **views with schema-qualified (multipart) names**, so the two diagnostic/bronze datasets are declared as tables instead of views.
- A pre-existing table with the same name as a pipeline target (`main.silver.customers` from an earlier project) blocks materialization — the pipeline owns its target tables.

## Files

- `azure-dlt-pipeline.py` — the DLT pipeline source (expectations, dedupe, APPLY CHANGES SCD 1, gold aggregates)
- `azure-dlt-project-design.md` — full design: architecture, Unity Catalog layout, production add-ons (ADLS Gen2, Key Vault, orchestration)
- `azure-dlt-build-guide.md` — step-by-step build guide for a Databricks Free Edition workspace
- `azure-dlt-mini-build.py` — local simulation of the pipeline logic with self-checks (standard library only)
- `data/` — the three simulated source files (`orders.csv`, `customers_cdc.csv`, `products.csv`)

## Stack

Databricks (Free Edition) · Unity Catalog · Delta Live Tables / Lakeflow Declarative Pipelines · Delta Lake · PySpark · SQL
