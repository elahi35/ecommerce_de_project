"""
bronze_loader.py  — BRONZE LAYER
=================================
WHAT IS THE BRONZE LAYER?
  The very first stop for your raw data.
  We take the CSV files EXACTLY as they arrived — messy, wrong values,
  nulls, bad casing and all — and save them into Parquet files.

WHY PARQUET AND NOT CSV?
  Parquet is a compressed column-based format.
  - 5-10x smaller than CSV
  - 10-100x faster to read in Spark / PySpark
  - Keeps data types (CSV treats everything as text)

WHAT WE DO HERE:
  1. Read the raw CSV file
  2. Add metadata columns (loaded_at, source_file, batch_date)
  3. Save as Parquet in the bronze/ folder
  4. Log how many rows were loaded
  5. Mark that file as processed in SQL Server

IN DATABRICKS:
  This script becomes a Databricks notebook.
  The CSV files land in ADLS Gen2 (Azure cloud storage).
  We write Parquet to a Delta table in the Bronze layer.
"""

import pandas as pd
import os
from datetime import datetime
try:
    import pyodbc
    HAS_PYODBC = True
except ImportError:
    HAS_PYODBC = False
    print('[INFO] pyodbc not available - SQL Server logging disabled')

RAW_DIR    = os.path.join(os.path.dirname(__file__), "../raw_data")
BRONZE_DIR = os.path.join(os.path.dirname(__file__), "../bronze")
TODAY      = datetime.today().strftime("%Y%m%d")

# SQL Server connection — tracks which files were loaded
SQL_CONN = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=YOUR_SERVER;"
    "DATABASE=ecommerce_de;"
    "UID=YOUR_USER;"
    "PWD=YOUR_PASSWORD;"
    "TrustServerCertificate=yes;"
)

# The 4 tables we process every day
TABLES = ["customers", "products", "orders", "order_items"]


def load_to_bronze(table_name: str):
    """
    Reads one CSV file and saves it as Parquet in the bronze folder.
    Also adds metadata columns so we always know WHERE data came from.
    """
    csv_path = os.path.join(RAW_DIR, f"{table_name}_{TODAY}.csv")

    # Safety check — what if the file did not arrive today?
    if not os.path.exists(csv_path):
        print(f"  [SKIP] File not found: {csv_path}")
        return 0

    print(f"  Loading: {csv_path}")

    # Step 1: Read the CSV as-is — NO cleaning yet, that is Silver's job
    df = pd.read_csv(csv_path)

    # Step 2: Add metadata columns
    # These tell us: when was it loaded, from which file, which batch date
    df["_loaded_at"]    = datetime.utcnow().isoformat()   # when we loaded it
    df["_source_file"]  = os.path.basename(csv_path)      # which file
    df["_batch_date"]   = TODAY                            # which day's batch
    df["_layer"]        = "bronze"                         # which layer

    # Step 3: Save as Parquet
    out_dir = os.path.join(BRONZE_DIR, table_name)
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, f"{table_name}_{TODAY}.parquet")
    df.to_parquet(out_path, index=False)

    row_count = len(df)
    print(f"  Saved {row_count} rows -> {out_path}")

    # Step 4: Log to SQL Server audit table
    log_to_sql(table_name, csv_path, out_path, row_count)

    return row_count


def log_to_sql(table_name, source_file, output_file, row_count):
    """
    Saves a record to SQL Server so we can track what was loaded.
    This is your AUDIT TABLE — very important in production pipelines.
    """
    if not HAS_PYODBC:
        print(f"  [AUDIT] {table_name}: {row_count} rows (SQL Server not connected)")
        return
    try:
        conn = pyodbc.connect(SQL_CONN)
        conn.execute("""
            INSERT INTO pipeline_audit.bronze_load_log
                (table_name, source_file, output_file, row_count,
                 batch_date, loaded_at, status)
            VALUES (?, ?, ?, ?, ?, GETUTCDATE(), 'SUCCESS')
        """, table_name, source_file, output_file, row_count, TODAY)
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"  [WARN] Could not log to SQL Server: {e}")


def run():
    """Main entry point — loads all 4 tables."""
    print(f"\nBRONZE LAYER LOAD — Batch date: {TODAY}")
    print("=" * 50)
    total = 0
    for table in TABLES:
        total += load_to_bronze(table)
    print(f"\nTotal rows loaded to Bronze: {total}")
    print("Bronze load complete.")


if __name__ == "__main__":
    run()
