"""
Retail orders pipeline — Azure Databricks Lakeflow Declarative Pipelines
(Delta Live Tables / DLT), Unity Catalog, Python (`import dlt`) syntax.

Personal portfolio project for Nikhil D cruz, built from public documentation
with simulated data. This is NOT employer work and does not use real customer,
order, or company data.

Target environment: Databricks Free Edition workspace.
Pipeline destination catalog: main
Pipeline default schema: bronze (individual datasets below use two-part
names to publish into the bronze, silver, and gold schemas).

Unity Catalog objects used or produced:
  Source volume : main.landing.raw_files
                  /Volumes/main/landing/raw_files/orders.csv
                  /Volumes/main/landing/raw_files/customers_cdc.csv
                  /Volumes/main/landing/raw_files/products.csv
  Bronze        : main.bronze.orders_raw
                  main.bronze.products
                  main.bronze.customers_cdc_raw
  Silver        : main.silver.orders_clean
                  main.silver.orders_invalid (diagnostic table)
                  main.silver.customers (SCD Type 1 target)
  Gold          : main.gold.daily_revenue
                  main.gold.top_products
                  main.gold.customer_summary

This file is Databricks pipeline source code. It is not expected to run in a
plain local Python interpreter because the `dlt` module and Spark session are
provided by the Lakeflow Declarative Pipelines runtime.
"""

import dlt
from pyspark.sql.functions import col, count, countDistinct, current_timestamp, datediff, expr, max as spark_max, sum as spark_sum
from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType, StructField, StructType, TimestampType


VOLUME_PATH = "/Volumes/main/landing/raw_files"

ORDERS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_seq", IntegerType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("amount", DecimalType(10, 2), True),
    StructField("status", StringType(), True),
    StructField("order_date", DateType(), True),
    StructField("ingested_at", TimestampType(), True),
])

CUSTOMER_CDC_SCHEMA = StructType([
    StructField("cdc_seq", IntegerType(), False),
    StructField("operation", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("city", StringType(), True),
    StructField("segment", StringType(), True),
])

PRODUCT_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("unit_price", DecimalType(10, 2), False),
])


def read_csv_stream(path, schema):
    """Read an append-only CSV drop from the Unity Catalog volume with Auto Loader."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(schema)
        .load(path)
    )


# ---------------------------------------------------------------------------
# BRONZE — raw, append-only landing data in main.bronze
# ---------------------------------------------------------------------------

@dlt.table(
    name="bronze.orders_raw",
    comment="Append-only raw retail order events landed in the Unity Catalog volume. Personal project; simulated data.",
    table_properties={"quality": "bronze"},
)
def orders_raw():
    return (
        read_csv_stream(f"{VOLUME_PATH}/orders.csv", ORDERS_SCHEMA)
        .withColumn("_pipeline_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))
    )


@dlt.table(
    name="bronze.products",
    comment="Static simulated product dimension loaded from the Unity Catalog volume.",
    table_properties={"quality": "bronze"},
)
def products():
    # A batch DataFrame returned from a DLT function is published as a
    # materialized view in Unity Catalog.
    return (
        spark.read
        .format("csv")
        .option("header", "true")
        .schema(PRODUCT_SCHEMA)
        .load(f"{VOLUME_PATH}/products.csv")
    )


@dlt.table(
    name="bronze.customers_cdc_raw",
    comment="Raw customer change-data-capture events, sequenced by cdc_seq.",
    table_properties={"quality": "bronze"},
)
def customers_cdc_raw():
    return read_csv_stream(f"{VOLUME_PATH}/customers_cdc.csv", CUSTOMER_CDC_SCHEMA)


# ---------------------------------------------------------------------------
# SILVER — cleaned orders with DLT Expectations in main.silver
#
# Expectation behaviour used here:
#   @dlt.expect_or_drop  -> keep the pipeline running, drop and meter bad rows
#   @dlt.expect_or_fail  -> stop the update if a critical invariant breaks
#   @dlt.expect          -> retain the row but record a warning metric
#
# Dropped-row counts for each named expectation are available in the pipeline
# event log / data quality view after a run.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver.orders_clean",
    comment="Clean, deduplicated retail orders. One current row per order_id.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id <> ''")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect_or_drop("positive_quantity", "quantity > 0")
@dlt.expect_or_drop("known_product", "product_name IS NOT NULL")
@dlt.expect_or_drop("known_status", "status IN ('paid', 'shipped', 'delivered', 'cancelled')")
@dlt.expect_or_fail("order_date_present", "order_date IS NOT NULL")
def orders_clean():
    orders = dlt.read_stream("bronze.orders_raw")
    products = dlt.read("bronze.products")

    enriched = (
        orders
        .join(products, on="product_id", how="left")
        .select(
            "event_id",
            "event_seq",
            "order_id",
            "customer_id",
            "product_id",
            "product_name",
            "quantity",
            "amount",
            "status",
            "order_date",
            "ingested_at",
        )
    )

    # Streaming dropDuplicates keeps one row per business key in the output.
    # The sample duplicate rows agree on the business fields; in a production
    # CDC design, prefer APPLY CHANGES when an explicit sequence column must
    # decide which version wins.
    return enriched.dropDuplicates(["order_id"])


@dlt.table(
    name="silver.orders_invalid",
    comment="Diagnostic table of bronze order rows that fail one or more silver expectations. Use for investigation; it is not a serving table.",
    table_properties={"quality": "silver"},
)
def orders_invalid():
    # This batch view reads the current bronze snapshot so the rows removed by
    # expect_or_drop can still be inspected. A regulated production design can
    # persist an equivalent invalid-record table with Delta and retention rules.
    products = dlt.read("bronze.products")
    return (
        dlt.read("bronze.orders_raw")
        .join(products, on="product_id", how="left")
        .filter(
            "order_id IS NULL OR order_id = '' "
            "OR amount IS NULL OR amount <= 0 "
            "OR quantity IS NULL OR quantity <= 0 "
            "OR product_name IS NULL "
            "OR status NOT IN ('paid', 'shipped', 'delivered', 'cancelled') "
            "OR order_date IS NULL"
        )
    )


# ---------------------------------------------------------------------------
# SILVER — customer CDC applied as SCD Type 1 in main.silver
#
# APPLY CHANGES consumes the sequenced CDC stream, upserts INSERT/UPDATE rows
# by customer_id, and removes a row when the delete predicate is true. SCD
# Type 1 deliberately keeps only the current customer state (no history).
# ---------------------------------------------------------------------------

dlt.create_streaming_table(
    name="silver.customers",
    comment="Current-state customer dimension produced from CDC with SCD Type 1 semantics.",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver.customers",
    source="bronze.customers_cdc_raw",
    keys=["customer_id"],
    sequence_by=col("cdc_seq"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation"],
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# GOLD — business-facing aggregates in main.gold
#
# These functions read silver as batch data (dlt.read), so Lakeflow publishes
# them as materialized views in Unity Catalog and refreshes them as part of
# the same pipeline update.
# ---------------------------------------------------------------------------

@dlt.table(
    name="gold.daily_revenue",
    comment="Daily revenue from paid, shipped, or delivered silver orders.",
    table_properties={"quality": "gold"},
)
@dlt.expect_or_fail("daily_revenue_non_negative", "revenue >= 0")
def daily_revenue():
    return (
        dlt.read("silver.orders_clean")
        .filter(col("status").isin("paid", "shipped", "delivered"))
        .groupBy("order_date")
        .agg(
            spark_sum("amount").alias("revenue"),
            countDistinct("order_id").alias("orders"),
            spark_sum("quantity").alias("units"),
        )
        .orderBy("order_date")
    )


@dlt.table(
    name="gold.top_products",
    comment="Products ranked by revenue from paid, shipped, or delivered silver orders.",
    table_properties={"quality": "gold"},
)
def top_products():
    return (
        dlt.read("silver.orders_clean")
        .filter(col("status").isin("paid", "shipped", "delivered"))
        .groupBy("product_id", "product_name")
        .agg(
            spark_sum("amount").alias("revenue"),
            spark_sum("quantity").alias("units"),
            countDistinct("order_id").alias("orders"),
        )
        .orderBy(col("revenue").desc(), col("product_id"))
    )


@dlt.table(
    name="gold.customer_summary",
    comment="RFM-lite customer summary: recency in days from the latest order date in the dataset, frequency, and monetary value.",
    table_properties={"quality": "gold"},
)
def customer_summary():
    orders = (
        dlt.read("silver.orders_clean")
        .filter(col("status").isin("paid", "shipped", "delivered"))
    )
    dataset_max = orders.select(spark_max("order_date").alias("dataset_max_order_date"))

    behaviour = (
        orders
        .groupBy("customer_id")
        .agg(
            spark_max("order_date").alias("last_order_date"),
            countDistinct("order_id").alias("frequency_orders"),
            spark_sum("amount").alias("monetary_value"),
            spark_sum("quantity").alias("units_purchased"),
        )
        .crossJoin(dataset_max)
        .withColumn(
            "recency_days",
            datediff(col("dataset_max_order_date"), col("last_order_date")),
        )
        .drop("dataset_max_order_date")
    )

    return behaviour.join(dlt.read("silver.customers"), on="customer_id", how="left")
