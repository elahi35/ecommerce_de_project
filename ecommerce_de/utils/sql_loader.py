"""
utils/sql_loader.py
====================
WHAT THIS FILE DOES:
  Loads Silver-cleaned Parquet data into Microsoft SQL Server staging tables.
  This is the bridge between our Parquet files and SQL Server.

  Why do we need this?
  - Power BI connects to SQL Server (not Parquet files)
  - Business analysts use SQL Server for ad-hoc queries
  - The Gold SQL views need the staging tables populated

HOW TO USE:
  python utils/sql_loader.py
"""

import pandas as pd
import os
from datetime import datetime

try:
    import pyodbc
    HAS_PYODBC = True
except ImportError:
    HAS_PYODBC = False
    print("[INFO] pyodbc not available — SQL Server loading skipped")

SILVER_DIR = os.path.join(os.path.dirname(__file__), "../silver")
TODAY      = datetime.today().strftime("%Y%m%d")

# Update these with your SQL Server details
SQL_CONN = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=YOUR_SERVER_NAME;"
    "DATABASE=ecommerce_de;"
    "UID=YOUR_USERNAME;"
    "PWD=YOUR_PASSWORD;"
    "TrustServerCertificate=yes;"
)


def load_parquet_to_sql(table_name: str, sql_table: str, truncate: bool = True):
    """
    Reads a Silver Parquet file and inserts into SQL Server.

    Parameters:
      table_name: name of the Silver table (e.g. 'customers')
      sql_table:  SQL Server table name (e.g. 'staging.customers')
      truncate:   if True, delete old rows before inserting
    """
    if not HAS_PYODBC:
        print(f"  [SKIP] {table_name} — pyodbc not available")
        return 0

    path = os.path.join(SILVER_DIR, table_name, f"{table_name}_{TODAY}.parquet")
    if not os.path.exists(path):
        print(f"  [SKIP] {table_name} — Silver file not found")
        return 0

    print(f"  Loading {table_name} -> {sql_table}...")
    df = pd.read_parquet(path)

    # Add batch_date column
    df["batch_date"] = TODAY

    # Remove internal columns (those starting with _) — SQL tables don't need them
    df = df[[c for c in df.columns if not c.startswith("_")]]

    try:
        conn   = pyodbc.connect(SQL_CONN)
        cursor = conn.cursor()

        # Truncate old data before loading today's
        if truncate:
            cursor.execute(f"TRUNCATE TABLE {sql_table}")

        # Insert rows in batches of 1000 (faster than one-by-one)
        batch_size = 1000
        for start in range(0, len(df), batch_size):
            batch = df.iloc[start:start + batch_size]
            placeholders = ", ".join(["?" for _ in df.columns])
            columns      = ", ".join(df.columns)
            sql = f"INSERT INTO {sql_table} ({columns}) VALUES ({placeholders})"
            cursor.executemany(sql, batch.values.tolist())

        conn.commit()
        conn.close()
        print(f"  Loaded {len(df):,} rows into {sql_table}")
        return len(df)

    except Exception as e:
        print(f"  [ERROR] Failed to load {table_name}: {e}")
        return 0


def run():
    print(f"
SQL SERVER LOADER — Batch date: {TODAY}")
    print("=" * 50)
    load_parquet_to_sql("customers",   "staging.customers")
    load_parquet_to_sql("products",    "staging.products")
    load_parquet_to_sql("orders",      "staging.orders")
    load_parquet_to_sql("order_items", "staging.order_items")
    print("
SQL Server load complete.")


if __name__ == "__main__":
    run()
