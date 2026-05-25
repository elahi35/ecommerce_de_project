"""
utils/data_quality.py
======================
Runs a full data quality check on every Silver table.
Produces a readable report showing quality flags, null counts, and numeric stats.

HOW TO RUN:
  python utils/data_quality.py
"""

import pandas as pd
import os
from datetime import datetime

SILVER_DIR = os.path.join(os.path.dirname(__file__), "../silver")
TODAY      = datetime.today().strftime("%Y%m%d")


def profile_dataframe(df, name):
    total = len(df)
    report = {"table": name, "total_rows": total, "columns": {}, "quality_flags": {}}

    for col in df.columns:
        null_count  = int(df[col].isna().sum())
        null_pct    = round(null_count / total * 100, 2) if total > 0 else 0
        col_info    = {"null_count": null_count, "null_pct": null_pct, "unique": int(df[col].nunique())}
        if pd.api.types.is_numeric_dtype(df[col]) and null_count < total:
            col_info["min"]  = round(float(df[col].min()), 2)
            col_info["max"]  = round(float(df[col].max()), 2)
            col_info["mean"] = round(float(df[col].mean()), 2)
        report["columns"][col] = col_info

    if "_quality_flag" in df.columns:
        report["quality_flags"] = df["_quality_flag"].value_counts().to_dict()
    return report


def print_report(report):
    sep = "=" * 60
    print("\n" + sep)
    print("  TABLE: " + report["table"].upper())
    print("  Total rows: " + str(report["total_rows"]))
    print(sep)

    if report["quality_flags"]:
        print("  Quality Flags:")
        for flag, count in report["quality_flags"].items():
            pct = round(count / report["total_rows"] * 100, 1)
            bar = "X" * int(pct / 2)
            print("    {:<25} {:>5} rows ({:>5}%) {}".format(flag, count, pct, bar))

    print("\n  Columns with NULL values:")
    has_nulls = False
    for col, info in report["columns"].items():
        if info["null_count"] > 0 and not col.startswith("_"):
            print("    {:<30} {:>5} nulls ({}%)".format(col, info["null_count"], info["null_pct"]))
            has_nulls = True
    if not has_nulls:
        print("    None -- all business columns are complete!")

    print("\n  Numeric column stats:")
    for col, info in report["columns"].items():
        if "min" in info and not col.startswith("_"):
            print("    {:<30} min={:>10}  max={:>10}  mean={:>10}".format(
                col, info["min"], info["max"], info["mean"]))


def run():
    tables = ["customers", "products", "orders", "order_items"]
    print("DATA QUALITY REPORT -- Silver Layer -- Batch: " + TODAY)
    all_reports = []
    for table in tables:
        path = os.path.join(SILVER_DIR, table, "{0}_{1}.parquet".format(table, TODAY))
        if not os.path.exists(path):
            print("  [SKIP] " + table + " -- file not found")
            continue
        df = pd.read_parquet(path)
        rep = profile_dataframe(df, table)
        print_report(rep)
        all_reports.append(rep)

    sep = "=" * 60
    print("\n" + sep)
    print("  SUMMARY")
    print(sep)
    print("  {:<20} {:>12} {:>10} {:>10}".format("Table", "Total Rows", "OK Rows", "Flagged"))
    print("  " + "-"*52)
    for r in all_reports:
        ok      = r["quality_flags"].get("OK", r["total_rows"])
        flagged = r["total_rows"] - ok
        print("  {:<20} {:>12,} {:>10,} {:>10,}".format(r["table"], r["total_rows"], ok, flagged))
    print("\nReport complete.")


if __name__ == "__main__":
    run()
