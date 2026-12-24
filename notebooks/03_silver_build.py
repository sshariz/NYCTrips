# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Build Silver
# MAGIC Builds `silver.airport_trips` (airport trips unified across Yellow, Green, and HVFHV) and `silver.airport_trips_quarantine` from Bronze. Idempotent per dataset-month, and every slice is reconciled: Bronze airport rows = valid + quarantined.

# COMMAND ----------

# Make src/ importable and set run parameters (narrow START/END for test runs; MAX_BUILDS caps work per run)
import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))

from collections import Counter
from nyctrips import bronze, ingest, silver
from nyctrips.config import DATASETS, START_MONTH

START = START_MONTH
END_MONTH = None
MAX_BUILDS = 9

# COMMAND ----------

# Build the zone dimension; it first asserts that zones 1/132/138 really are Newark/JFK/LaGuardia
bronze.ensure_objects(spark)
print("silver.taxi_zones rows:", silver.build_zones(spark))

# COMMAND ----------

# Build every slice that is loaded in Bronze but missing or stale in Silver; log each result
log = bronze.make_logger(spark)
state = silver.read_state(spark)
months = ingest.month_range(START, END_MONTH or ingest.current_month())
summary = silver.build_pending(spark, DATASETS, months, state, log, MAX_BUILDS)

# COMMAND ----------

# Print the run summary (airport share of each dataset, valid vs quarantined) and fail loudly on any error
print(Counter(r["action"] for r in summary))
for r in summary:
    if r["action"] == "built":
        share = r["eligible"] / r["bronze_rows"]
        print(f"{r['dataset']:7}{r['month']}  bronze={r['bronze_rows']:>11,}  airport={r['eligible']:>10,} "
              f"({share:.1%})  valid={r['valid']:>10,}  quarantined={r['quarantined']:>8,}")
    elif r["action"] == "error":
        print("ERROR:", r["dataset"], r["month"])
errors = [r for r in summary if r["action"] == "error"]
assert not errors, f"{len(errors)} slice(s) failed; see event='error' rows in {bronze.LOG_TABLE}"

# COMMAND ----------

# Validation view 1: valid vs quarantined rows per dataset-month
silver.slice_summary(spark).show()

# COMMAND ----------

# Validation view 2: quarantine counts by reason (a row with several reasons counts once per reason)
silver.quarantine_report(spark).show(truncate=False)
