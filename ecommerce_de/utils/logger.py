"""
utils/logger.py
===============
WHAT THIS FILE DOES:
  A structured logger that every part of the pipeline uses.
  Every log line includes: timestamp, layer, table, message.
  This means when something breaks at 3am, you can search the logs
  and find EXACTLY which table, which file, which step failed.

  This is called "structured logging" and it is industry standard
  in production data pipelines.

HOW TO USE:
  from utils.logger import get_logger
  log = get_logger("bronze", "customers")
  log.info("Starting load")
  log.error("File not found", extra={"file": "customers_20260524.csv"})
"""

import logging
import json
from datetime import datetime, timezone


class StructuredLogger:
    """
    Wraps Python's built-in logger to output clean JSON lines.
    JSON logs can be ingested by Azure Monitor, Datadog, Splunk etc.
    """

    def __init__(self, layer: str, table: str = ""):
        self.layer = layer
        self.table = table
        self._log  = logging.getLogger(f"{layer}.{table}")
        if not self._log.handlers:
            handler = logging.StreamHandler()
            handler.setLevel(logging.DEBUG)
            self._log.addHandler(handler)
            self._log.setLevel(logging.DEBUG)

    def _build(self, level: str, message: str, extra: dict = None) -> str:
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level":     level,
            "layer":     self.layer,
            "table":     self.table,
            "message":   message,
        }
        if extra:
            entry.update(extra)
        return json.dumps(entry)

    def info(self, message: str, **extra):
        self._log.info(self._build("INFO", message, extra or None))

    def warn(self, message: str, **extra):
        self._log.warning(self._build("WARN", message, extra or None))

    def error(self, message: str, **extra):
        self._log.error(self._build("ERROR", message, extra or None))

    def success(self, message: str, **extra):
        self._log.info(self._build("SUCCESS", message, extra or None))


def get_logger(layer: str, table: str = "") -> StructuredLogger:
    """Factory function — call this to get a logger."""
    return StructuredLogger(layer, table)


# ── EXAMPLE OUTPUT ────────────────────────────────────────────────────
# {"timestamp":"2026-05-24T12:30:00+00:00","level":"INFO","layer":"bronze",
#  "table":"customers","message":"Starting load","rows":200}
#
# {"timestamp":"2026-05-24T12:30:01+00:00","level":"ERROR","layer":"silver",
#  "table":"orders","message":"Negative total_amount","bad_rows":337}
