"""
utils/error_handler.py
=======================
WHAT THIS FILE DOES:
  Handles errors in the pipeline in a structured way.
  When something goes wrong:
  1. Logs the full error with context
  2. Saves the error to a CSV file (acts as a simple error log)
  3. In production — would also send an email or Slack alert

  In real pipelines, every failed row, failed file, and failed
  API call goes through an error handler like this.

HOW TO USE:
  from utils.error_handler import handle_error
  try:
      process_file(path)
  except Exception as e:
      handle_error("silver", "orders", str(e), {"file": path})
"""

import os
import csv
from datetime import datetime, timezone

ERROR_LOG_PATH = os.path.join(os.path.dirname(__file__), "../error_log.csv")

# Create error log file with headers if it does not exist
if not os.path.exists(ERROR_LOG_PATH):
    with open(ERROR_LOG_PATH, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "layer", "table", "error_message", "context", "status"])


def handle_error(layer: str, table: str, error_message: str,
                 context: dict = None, reraise: bool = True):
    """
    Logs an error and optionally re-raises it.

    Parameters:
      layer:         which pipeline layer failed (bronze/silver/gold)
      table:         which table was being processed
      error_message: the error text
      context:       any extra info (file name, row count, etc.)
      reraise:       if True — pipeline stops; if False — continues to next table
    """
    timestamp = datetime.now(timezone.utc).isoformat()
    ctx_str   = str(context) if context else ""

    # Print to console
    print(f"
[ERROR] {timestamp}")
    print(f"  Layer:   {layer}")
    print(f"  Table:   {table}")
    print(f"  Message: {error_message}")
    if context:
        for k, v in context.items():
            print(f"  {k}: {v}")

    # Write to CSV error log
    with open(ERROR_LOG_PATH, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([timestamp, layer, table, error_message, ctx_str, "FAILED"])

    # In production you would also send an alert here:
    # send_slack_alert(layer, table, error_message)
    # send_email_alert(layer, table, error_message)

    if reraise:
        raise Exception(f"[{layer}][{table}] {error_message}")


def log_success(layer: str, table: str, rows: int):
    """Logs a successful operation."""
    timestamp = datetime.now(timezone.utc).isoformat()
    with open(ERROR_LOG_PATH, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([timestamp, layer, table, "", f"rows={rows}", "SUCCESS"])
