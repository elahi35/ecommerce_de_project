"""
gold_aggregator.py  — GOLD LAYER
==================================
WHAT IS THE GOLD LAYER?
  The business-ready layer. Clean Silver data is aggregated into
  summary tables that answer real business questions.

  Business teams, dashboards (Power BI), and reports read from Gold.
  They should NEVER query Bronze or Silver directly.

WHAT WE BUILD:
  1. daily_sales_summary     -> total sales per day per category
  2. customer_360            -> one row per customer with all their stats
  3. product_performance     -> how each product is selling
  4. order_funnel            -> how many orders at each status stage

IN DATABRICKS:
  These become Gold Delta tables.
  PySpark DataFrames with groupBy(), agg(), join() operations.
  Refreshed daily by a Databricks Workflow (scheduled job).
"""

import pandas as pd
import os
from datetime import datetime

SILVER_DIR = os.path.join(os.path.dirname(__file__), "../silver")
GOLD_DIR   = os.path.join(os.path.dirname(__file__), "../gold")
TODAY      = datetime.today().strftime("%Y%m%d")

os.makedirs(GOLD_DIR, exist_ok=True)


def load_silver(table):
    """Helper: load a Silver Parquet file into a DataFrame."""
    path = os.path.join(SILVER_DIR, table, f"{table}_{TODAY}.parquet")
    return pd.read_parquet(path)


# =================================================================
# GOLD TABLE 1: Daily Sales Summary
# Business question: How much did we sell today, broken down by category?
# =================================================================
def build_daily_sales_summary():
    print("  Building: daily_sales_summary...")

    orders  = load_silver("orders")
    items   = load_silver("order_items")
    products = load_silver("products")

    # Only count delivered and confirmed orders
    orders_active = orders[orders["status"].isin(["delivered", "confirmed", "shipped"])]

    # Join items -> products to get category
    items_with_cat = items.merge(
        products[["product_id", "category", "brand"]],
        on="product_id", how="left"
    )

    # Join with orders to get the order date
    full = items_with_cat.merge(
        orders_active[["order_id", "order_date", "order_year", "order_month"]],
        on="order_id", how="inner"
    )

    # Aggregate: revenue, quantity, order count by category per day
    summary = full.groupby(
        ["order_year", "order_month", "category"]
    ).agg(
        total_revenue   = ("total_price", "sum"),
        total_quantity  = ("quantity",    "sum"),
        num_orders      = ("order_id",    "nunique"),
        num_products    = ("product_id",  "nunique"),
        avg_order_value = ("total_price", "mean"),
    ).reset_index()

    summary["total_revenue"]   = summary["total_revenue"].round(2)
    summary["avg_order_value"] = summary["avg_order_value"].round(2)
    summary["_gold_loaded_at"] = datetime.utcnow().isoformat()
    summary["_batch_date"]     = TODAY

    out = os.path.join(GOLD_DIR, "daily_sales_summary.parquet")
    summary.to_parquet(out, index=False)
    print(f"  daily_sales_summary: {len(summary)} rows saved")
    return summary


# =================================================================
# GOLD TABLE 2: Customer 360
# Business question: Who are our best customers?
# =================================================================
def build_customer_360():
    print("  Building: customer_360...")

    customers = load_silver("customers")
    orders    = load_silver("orders")
    items     = load_silver("order_items")

    # Total spend per customer
    order_totals = orders[orders["status"] != "cancelled"].groupby("customer_id").agg(
        total_orders  = ("order_id",      "count"),
        total_spent   = ("total_amount",  "sum"),
        first_order   = ("order_date",    "min"),
        last_order    = ("order_date",    "max"),
        cancelled_orders = ("status", lambda x: (x == "cancelled").sum()),
    ).reset_index()

    # Merge customer info with their order history
    c360 = customers.merge(order_totals, on="customer_id", how="left")

    # Fill NaN for customers with no orders
    c360["total_orders"]     = c360["total_orders"].fillna(0).astype(int)
    c360["total_spent"]      = c360["total_spent"].fillna(0).round(2)

    # Segment customers: VIP / Regular / New / Inactive
    def segment(row):
        if row["total_orders"] == 0:         return "New"
        if row["total_spent"] > 50000:       return "VIP"
        if row["total_spent"] > 10000:       return "High Value"
        if row["total_orders"] > 5:          return "Regular"
        return "Occasional"

    c360["customer_segment"] = c360.apply(segment, axis=1)
    c360["_gold_loaded_at"]  = datetime.utcnow().isoformat()
    c360["_batch_date"]      = TODAY

    out = os.path.join(GOLD_DIR, "customer_360.parquet")
    c360.to_parquet(out, index=False)
    print(f"  customer_360: {len(c360)} rows saved")
    return c360


# =================================================================
# GOLD TABLE 3: Product Performance
# Business question: Which products are making us the most money?
# =================================================================
def build_product_performance():
    print("  Building: product_performance...")

    products = load_silver("products")
    items    = load_silver("order_items")
    orders   = load_silver("orders")

    # Only delivered/shipped orders
    valid_orders = orders[orders["status"].isin(["delivered","shipped","confirmed"])]["order_id"]
    items_valid  = items[items["order_id"].isin(valid_orders)]

    perf = items_valid.groupby("product_id").agg(
        units_sold     = ("quantity",    "sum"),
        total_revenue  = ("total_price", "sum"),
        num_orders     = ("order_id",    "nunique"),
        avg_unit_price = ("unit_price",  "mean"),
    ).reset_index()

    # Join product details
    perf = perf.merge(
        products[["product_id","product_name","category","brand","price","stock_qty"]],
        on="product_id", how="left"
    )

    perf["total_revenue"]  = perf["total_revenue"].round(2)
    perf["avg_unit_price"] = perf["avg_unit_price"].round(2)

    # Rank within category
    perf["revenue_rank_in_category"] = perf.groupby("category")["total_revenue"].rank(
        ascending=False, method="dense"
    ).astype(int)

    perf["_gold_loaded_at"] = datetime.utcnow().isoformat()
    perf["_batch_date"]     = TODAY

    out = os.path.join(GOLD_DIR, "product_performance.parquet")
    perf.to_parquet(out, index=False)
    print(f"  product_performance: {len(perf)} rows saved")
    return perf


# =================================================================
# GOLD TABLE 4: Order Funnel
# Business question: What % of orders are being delivered vs cancelled?
# =================================================================
def build_order_funnel():
    print("  Building: order_funnel...")

    orders = load_silver("orders")

    funnel = orders.groupby("status").agg(
        order_count   = ("order_id",       "count"),
        total_revenue = ("total_amount",   "sum"),
        avg_value     = ("total_amount",   "mean"),
    ).reset_index()

    total_orders = len(orders)
    funnel["pct_of_total"] = round((funnel["order_count"] / total_orders) * 100, 2)
    funnel["total_revenue"]= funnel["total_revenue"].round(2)
    funnel["avg_value"]    = funnel["avg_value"].round(2)
    funnel["_gold_loaded_at"] = datetime.utcnow().isoformat()
    funnel["_batch_date"]  = TODAY

    out = os.path.join(GOLD_DIR, "order_funnel.parquet")
    funnel.to_parquet(out, index=False)
    print(f"  order_funnel: {len(funnel)} status rows saved")
    return funnel


def run():
    print(f"\nGOLD LAYER AGGREGATION — Batch date: {TODAY}")
    print("=" * 50)
    build_daily_sales_summary()
    build_customer_360()
    build_product_performance()
    build_order_funnel()
    print("\nGold aggregation complete.")


if __name__ == "__main__":
    run()
