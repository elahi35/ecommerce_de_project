"""
run_pipeline.py  — MASTER PIPELINE RUNNER
==========================================
This is the file you run every day to execute the full pipeline.
Order: Raw Data -> Bronze -> Silver -> Gold -> Reports

In Databricks this becomes a Workflow with 4 tasks running in order.
In Airflow this becomes a DAG with 4 tasks.
Locally: just run this file.

HOW TO RUN:
  python run_pipeline.py
"""

import sys, os
from datetime import datetime

# Add project root to path so imports work
ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from bronze.bronze_loader        import run as bronze_run
from silver.silver_transformer   import run as silver_run
from gold.gold_aggregator        import run as gold_run

def main():
    start = datetime.utcnow()
    print("=" * 60)
    print("  E-COMMERCE DATA ENGINEERING PIPELINE")
    print(f"  Started at: {start.strftime('%Y-%m-%d %H:%M:%S')} UTC")
    print("=" * 60)

    try:
        print("\n[STEP 1/3] BRONZE — Load raw CSV files to Parquet...")
        bronze_run()

        print("\n[STEP 2/3] SILVER — Clean and validate data...")
        silver_run()

        print("\n[STEP 3/3] GOLD — Build business aggregations...")
        gold_run()

        end = datetime.utcnow()
        elapsed = (end - start).seconds
        print("\n" + "=" * 60)
        print(f"  PIPELINE COMPLETE in {elapsed} seconds")
        print("=" * 60)

    except Exception as e:
        print(f"\nPIPELINE FAILED: {e}")
        raise

if __name__ == "__main__":
    main()
