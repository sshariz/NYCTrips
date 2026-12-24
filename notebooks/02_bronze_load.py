# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Load Bronze
# MAGIC Loads landed files that are new or re-landed into Bronze Delta tables (raw columns + metadata). Month-level replace keeps reruns idempotent, and each load is reconciled to the raw file's row count.

# COMMAND ----------

# Make src/ importable and set run parameters (use the same START/END as notebook 01)
import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))

from collections import Counter
from nyctrips import bronze, ingest
from nyctrips.config import DATASETS, RAW_VOLUME, START_MONTH

START = START_MONTH
END_MONTH = None
MAX_LOADS = 9  # cap per run to protect Free Edition quota

# COMMAND ----------

# Load pending months into bronze.<dataset>_trips, reconcile row counts, log each result
bronze.ensure_objects(spark)
log = bronze.make_logger(spark)
state = bronze.read_state(spark)
months = ingest.month_range(START, END_MONTH or ingest.current_month())
summary = bronze.load_pending(spark, RAW_VOLUME, DATASETS, months, state, log, MAX_LOADS)

# COMMAND ----------

# Reload the zone lookup, print the run summary, and fail the run loudly if any month errored
print("taxi_zones rows:", bronze.load_zones(spark, RAW_VOLUME))
print(Counter(r["action"] for r in summary))
for r in summary:
    if r["action"] != "deferred":
        print(r)
errors = [r for r in summary if r["action"] == "error"]
assert not errors, f"{len(errors)} month(s) failed; see event='error' rows in {bronze.LOG_TABLE}"
