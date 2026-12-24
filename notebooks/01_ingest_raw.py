# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Land raw files
# MAGIC Probes each TLC dataset/month, downloads new or changed files into the raw Volume, and records every file in `bronze.ingestion_log`. Idempotent and resumable.

# COMMAND ----------

# Make src/ importable and set run parameters (END_MONTH=None means the current month; narrow START/END for test runs)
import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))

from collections import Counter
from nyctrips import bronze, ingest
from nyctrips.config import DATASETS, RAW_VOLUME, START_MONTH

START = START_MONTH
END_MONTH = None
MAX_DOWNLOADS = 9  # cap per run to protect Free Edition quota

# COMMAND ----------

# Create schemas, Volume, and log table if missing, then read what the log already knows
bronze.ensure_objects(spark)
log = bronze.make_logger(spark)
state = bronze.read_state(spark)
logged_bytes = {k: r.landed_bytes for k, r in state.items()}

# COMMAND ----------

# Land trip files: probe each dataset/month, download new or changed files, adopt files already present, log everything
this_month = ingest.current_month()
months = ingest.month_range(START, END_MONTH or this_month)
summary = ingest.land_all(RAW_VOLUME, DATASETS, months, logged_bytes, log, MAX_DOWNLOADS, this_month)

# COMMAND ----------

# Land the zone lookup, print the run summary, and fail the run loudly if any file errored
print("zones:", ingest.land_zones(RAW_VOLUME))
print(Counter(r["action"] for r in summary))
errors = [r for r in summary if r["action"] == "error"]
for r in errors:
    print("ERROR:", r["dataset"], r["month"])
assert not errors, f"{len(errors)} file(s) failed; see event='error' rows in {bronze.LOG_TABLE}"
