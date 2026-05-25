"""
silver_transformer.py  — SILVER LAYER
=======================================
WHAT IS THE SILVER LAYER?
  The cleaning and validation layer.
  We take the raw Bronze data and fix all the problems:
  - Remove duplicates
  - Fix NULL values
  - Standardise casing (yes/YES/Yes -> true/false)
  - Remove rows with invalid data (negative prices, bad ages)
  - Standardise column names and types
  - Add a data_quality_flag so bad rows are flagged but kept

WHAT WE DO FOR EACH TABLE:
  customers   -> fix age, email_verified, remove duplicates
  products    -> fix price_currency, discount_pct, filter inactive
  orders      -> fix total_amount, trim discount_code, parse dates
  order_items -> fix discount_applied, validate quantities

IN DATABRICKS:
  This becomes a PySpark notebook.
  We read from Bronze Delta table, apply transformations using
  PySpark DataFrame API, write to Silver Delta table.
  Everything runs distributed across the cluster.
"""

import pandas as pd
import numpy as np
import os
from datetime import datetime

BRONZE_DIR = os.path.join(os.path.dirname(__file__), "../bronze")
SILVER_DIR = os.path.join(os.path.dirname(__file__), "../silver")
TODAY      = datetime.today().strftime("%Y%m%d")


# =================================================================
# CUSTOMERS — Silver cleaning
# =================================================================
def clean_customers():
    print("  Cleaning customers...")
    path = os.path.join(BRONZE_DIR, f"customers/customers_{TODAY}.parquet")
    df = pd.read_parquet(path)

    original_count = len(df)

    # Fix 1: Standardise email_verified to boolean
    # Raw values: yes/YES/no/No/None -> True/False/None
    def parse_verified(val):
        if pd.isna(val):               return None
        if str(val).lower() == "yes":  return True
        if str(val).lower() == "no":   return False
        return None

    df["email_verified"] = df["email_verified"].apply(parse_verified)

    # Fix 2: Flag invalid ages (must be 16–100)
    df["age_valid"] = df["age"].apply(
        lambda x: True if pd.notna(x) and 16 <= x <= 100 else False
    )
    # Replace bad ages with None
    df["age"] = df["age"].apply(
        lambda x: x if pd.notna(x) and 16 <= x <= 100 else None
    )

    # Fix 3: Standardise email to lowercase
    df["email"] = df["email"].str.lower().str.strip()

    # Fix 4: Remove exact duplicates on customer_id
    df = df.drop_duplicates(subset=["customer_id"])

    # Fix 5: Add quality flag
    df["_quality_flag"] = "OK"
    df.loc[df["age"].isna(), "_quality_flag"] = "AGE_MISSING"
    df.loc[df["email_verified"].isna(), "_quality_flag"] = "VERIFIED_UNKNOWN"

    # Silver metadata
    df["_silver_loaded_at"] = datetime.utcnow().isoformat()
    df["_layer"] = "silver"

    # Save
    out = os.path.join(SILVER_DIR, "customers")
    os.makedirs(out, exist_ok=True)
    df.to_parquet(f"{out}/customers_{TODAY}.parquet", index=False)
    print(f"  Customers: {original_count} -> {len(df)} rows | Parquet saved")
    return len(df)


# =================================================================
# PRODUCTS — Silver cleaning
# =================================================================
def clean_products():
    print("  Cleaning products...")
    path = os.path.join(BRONZE_DIR, f"products/products_{TODAY}.parquet")
    df = pd.read_parquet(path)

    original_count = len(df)

    # Fix 1: Standardise price_currency to uppercase
    df["price_currency"] = df["price_currency"].str.upper().fillna("INR")

    # Fix 2: Fix discount_pct — must be 0–100, else set to 0
    df["discount_pct"] = pd.to_numeric(df["discount_pct"], errors="coerce")
    df["discount_pct"] = df["discount_pct"].apply(
        lambda x: x if pd.notna(x) and 0 <= x <= 100 else 0
    )

    # Fix 3: price must be positive
    df["_quality_flag"] = "OK"
    df.loc[df["price"] <= 0, "_quality_flag"] = "INVALID_PRICE"
    df = df[df["price"] > 0]    # Remove rows with bad prices

    # Fix 4: Calculate discounted price as a new derived column
    df["discounted_price"] = round(
        df["price"] * (1 - df["discount_pct"] / 100), 2
    )

    # Silver metadata
    df["_silver_loaded_at"] = datetime.utcnow().isoformat()
    df["_layer"] = "silver"

    out = os.path.join(SILVER_DIR, "products")
    os.makedirs(out, exist_ok=True)
    df.to_parquet(f"{out}/products_{TODAY}.parquet", index=False)
    print(f"  Products: {original_count} -> {len(df)} rows | Parquet saved")
    return len(df)


# =================================================================
# ORDERS — Silver cleaning
# =================================================================
def clean_orders():
    print("  Cleaning orders...")
    path = os.path.join(BRONZE_DIR, f"orders/orders_{TODAY}.parquet")
    df = pd.read_parquet(path)

    original_count = len(df)

    # Fix 1: Remove orders with NULL or negative total_amount
    df["_quality_flag"] = "OK"
    df.loc[df["total_amount"].isna(), "_quality_flag"]  = "AMOUNT_NULL"
    df.loc[df["total_amount"] < 0,   "_quality_flag"]  = "AMOUNT_NEGATIVE"
    df = df[df["total_amount"] > 0]   # Keep only valid amounts

    # Fix 2: Clean discount_code — strip whitespace, nullify empty strings
    df["discount_code"] = df["discount_code"].str.strip()
    df["discount_code"] = df["discount_code"].replace("", None)

    # Fix 3: Parse order_date to datetime
    df["order_date"]    = pd.to_datetime(df["order_date"],    errors="coerce")
    df["delivery_date"] = pd.to_datetime(df["delivery_date"], errors="coerce")

    # Fix 4: Add useful derived columns
    df["order_year"]  = df["order_date"].dt.year
    df["order_month"] = df["order_date"].dt.month
    df["order_day"]   = df["order_date"].dt.day

    # Fix 5: Standardise status to lowercase
    df["status"] = df["status"].str.lower().str.strip()

    # Remove duplicates on order_id
    df = df.drop_duplicates(subset=["order_id"])

    df["_silver_loaded_at"] = datetime.utcnow().isoformat()
    df["_layer"] = "silver"

    out = os.path.join(SILVER_DIR, "orders")
    os.makedirs(out, exist_ok=True)
    df.to_parquet(f"{out}/orders_{TODAY}.parquet", index=False)
    print(f"  Orders: {original_count} -> {len(df)} rows | Parquet saved")
    return len(df)


# =================================================================
# ORDER ITEMS — Silver cleaning
# =================================================================
def clean_order_items():
    print("  Cleaning order items...")
    path = os.path.join(BRONZE_DIR, f"order_items/order_items_{TODAY}.parquet")
    df = pd.read_parquet(path)

    original_count = len(df)

    # Fix 1: Fill null discounts with 0
    df["discount_applied"] = df["discount_applied"].fillna(0.0)

    # Fix 2: Quantity must be >= 1
    df["_quality_flag"] = "OK"
    df.loc[df["quantity"] < 1, "_quality_flag"] = "BAD_QUANTITY"
    df = df[df["quantity"] >= 1]

    # Fix 3: Recalculate total_price to verify it matches qty * unit_price
    df["expected_total"] = round(df["quantity"] * df["unit_price"] * (1 - df["discount_applied"]), 2)
    df["price_mismatch"]  = abs(df["total_price"] - df["expected_total"]) > 1.0

    df["_silver_loaded_at"] = datetime.utcnow().isoformat()
    df["_layer"] = "silver"

    out = os.path.join(SILVER_DIR, "order_items")
    os.makedirs(out, exist_ok=True)
    df.to_parquet(f"{out}/order_items_{TODAY}.parquet", index=False)
    print(f"  Order items: {original_count} -> {len(df)} rows | Parquet saved")
    return len(df)


def run():
    print(f"\nSILVER LAYER TRANSFORM — Batch date: {TODAY}")
    print("=" * 50)
    clean_customers()
    clean_products()
    clean_orders()
    clean_order_items()
    print("\nSilver transform complete.")


if __name__ == "__main__":
    run()
