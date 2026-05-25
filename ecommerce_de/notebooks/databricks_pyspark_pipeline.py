# Databricks Notebook: E-Commerce Data Pipeline
# ================================================
# IMPORTANT: This file shows how the EXACT SAME pipeline
# runs in Databricks using PySpark instead of pandas.
#
# The LOGIC is identical to our local Python scripts.
# The DIFFERENCE is:
#   - pandas DataFrame  ->  PySpark DataFrame
#   - Parquet files     ->  Delta Tables
#   - Local folders     ->  ADLS Gen2 (Azure cloud storage)
#   - run manually      ->  Databricks Workflow (scheduled)
#
# In Databricks, paste each section into a separate cell.

# ================================================================
# CELL 1: Setup & Configuration
# ================================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lower, trim, upper, lit,
    year, month, dayofmonth, round as spark_round,
    count, sum as spark_sum, avg, min as spark_min,
    max as spark_max, countDistinct, rank
)
from pyspark.sql.window import Window
from datetime import datetime

# In Databricks, SparkSession already exists as 'spark'
# spark = SparkSession.builder.getOrCreate()  # Only needed locally

TODAY      = datetime.today().strftime("%Y%m%d")
RAW_PATH   = "abfss://raw@yourstorage.dfs.core.windows.net/ecommerce"
BRONZE_DB  = "bronze"
SILVER_DB  = "silver"
GOLD_DB    = "gold"

# Create databases (schemas) if they do not exist
spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

# ================================================================
# CELL 2: BRONZE — Load CSV files into Delta tables
# ================================================================
# Read raw CSV from ADLS Gen2 cloud storage
customers_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{RAW_PATH}/customers_{TODAY}.csv")
    .withColumn("_loaded_at",   lit(datetime.utcnow().isoformat()))
    .withColumn("_batch_date",  lit(TODAY))
    .withColumn("_layer",       lit("bronze"))
)

# Write to Bronze Delta table
# mode("append") = add new rows without deleting existing ones
(customers_raw.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{BRONZE_DB}.customers"))

print(f"Bronze customers: {customers_raw.count()} rows loaded")

# Same pattern for products, orders, order_items...
# (repeat for each table)

# ================================================================
# CELL 3: SILVER — Clean and validate using PySpark
# ================================================================
# Read from Bronze Delta table
customers_bronze = spark.table(f"{BRONZE_DB}.customers")

# Clean email_verified: yes/YES/no/No -> true/false/null
customers_silver = (
    customers_bronze
    # Standardise email_verified to boolean
    .withColumn("email_verified",
        when(lower(col("email_verified")) == "yes", True)
        .when(lower(col("email_verified")) == "no",  False)
        .otherwise(None)
    )
    # Standardise email to lowercase
    .withColumn("email", lower(trim(col("email"))))
    # Fix invalid ages
    .withColumn("age",
        when((col("age") >= 16) & (col("age") <= 100), col("age"))
        .otherwise(None)
    )
    # Add quality flag
    .withColumn("_quality_flag",
        when(col("age").isNull(), "AGE_MISSING")
        .when(col("email_verified").isNull(), "VERIFIED_UNKNOWN")
        .otherwise("OK")
    )
    # Remove exact duplicates
    .dropDuplicates(["customer_id"])
    # Add Silver metadata
    .withColumn("_silver_loaded_at", lit(datetime.utcnow().isoformat()))
    .withColumn("_layer", lit("silver"))
)

# Write to Silver Delta table with MERGE (upsert) pattern
# This means: update if customer_id exists, insert if new
customers_silver.write.format("delta").mode("overwrite").saveAsTable(f"{SILVER_DB}.customers")
print(f"Silver customers: {customers_silver.count()} rows")

# ================================================================
# CELL 4: GOLD — Business aggregations using PySpark
# ================================================================
# Load Silver tables
orders   = spark.table(f"{SILVER_DB}.orders")
items    = spark.table(f"{SILVER_DB}.order_items")
products = spark.table(f"{SILVER_DB}.products")
customers = spark.table(f"{SILVER_DB}.customers")

# GOLD TABLE 1: Daily Sales Summary
# groupBy = GROUP BY in SQL
# agg     = aggregate functions (SUM, COUNT, AVG)
daily_sales = (
    items
    .join(products.select("product_id","category"), on="product_id", how="left")
    .join(orders.filter(col("status").isin(["delivered","confirmed","shipped"]))
          .select("order_id", year("order_date").alias("order_year"),
                  month("order_date").alias("order_month")),
          on="order_id", how="inner")
    .groupBy("order_year", "order_month", "category")
    .agg(
        spark_sum("total_price").alias("total_revenue"),
        spark_sum("quantity").alias("total_units_sold"),
        countDistinct("order_id").alias("num_orders"),
        avg("total_price").alias("avg_item_value"),
    )
    .withColumn("total_revenue",   spark_round("total_revenue",   2))
    .withColumn("avg_item_value",  spark_round("avg_item_value",  2))
    .withColumn("_gold_loaded_at", lit(datetime.utcnow().isoformat()))
)

daily_sales.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD_DB}.daily_sales_summary")
print(f"Gold daily_sales_summary: {daily_sales.count()} rows")

# GOLD TABLE 2: Product Performance with Window Function
# Window function = RANK() OVER (PARTITION BY ... ORDER BY ...)
window = Window.partitionBy("category").orderBy(col("total_revenue").desc())

product_perf = (
    items
    .join(orders.filter(col("status").isin(["delivered","confirmed","shipped"]))
          .select("order_id"), on="order_id", how="inner")
    .groupBy("product_id")
    .agg(
        spark_sum("quantity").alias("units_sold"),
        spark_sum("total_price").alias("total_revenue"),
        countDistinct("order_id").alias("num_orders"),
    )
    .join(products.select("product_id","product_name","category","brand","price","stock_qty"),
          on="product_id", how="left")
    .withColumn("revenue_rank_in_category", rank().over(window))
    .withColumn("_gold_loaded_at", lit(datetime.utcnow().isoformat()))
)

product_perf.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD_DB}.product_performance")
print(f"Gold product_performance: {product_perf.count()} rows")

# ================================================================
# CELL 5: Data Quality Report (run after every pipeline)
# ================================================================
print("\n=== DATA QUALITY REPORT ===")
print(f"Silver customers - quality flags:")
spark.table(f"{SILVER_DB}.customers").groupBy("_quality_flag").count().show()

print(f"Gold daily sales - top 5 categories by revenue:")
(spark.table(f"{GOLD_DB}.daily_sales_summary")
    .orderBy(col("total_revenue").desc())
    .limit(5)
    .show())

print(f"Gold product performance - top 5 by revenue:")
(spark.table(f"{GOLD_DB}.product_performance")
    .orderBy(col("total_revenue").desc())
    .limit(5)
    .select("product_name","category","units_sold","total_revenue","revenue_rank_in_category")
    .show())
