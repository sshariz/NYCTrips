"""Bronze layer: control objects, ingestion log, monthly Delta loads with reconciliation."""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from nyctrips.config import CATALOG, LOG_TABLE
from nyctrips.ingest import needs_load, raw_path

LOG_SCHEMA = "event_ts timestamp, dataset string, month string, event string, bytes bigint, row_count bigint, detail string"


def ensure_objects(spark) -> None:
    """Create schemas, the raw Volume, and the ingestion log if missing (safe to rerun)."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.nyc_taxi")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.nyc_taxi.raw")
    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{layer}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA.replace(' string', ' STRING').replace(' timestamp', ' TIMESTAMP').replace(' bigint', ' BIGINT')})")


def make_logger(spark):
    """Return log(event, dataset, month, nbytes, rows, detail), which appends one event row to the ingestion log."""
    def log(event, dataset, month, nbytes=None, rows=None, detail=None):
        ts = datetime.now(timezone.utc).replace(tzinfo=None)
        df = spark.createDataFrame([(ts, dataset, month, event, nbytes, rows, detail)], LOG_SCHEMA)
        df.write.mode("append").saveAsTable(LOG_TABLE)
    return log


def read_state(spark) -> dict:
    """Latest landed size, landed time, and loaded time for each (dataset, month), derived from the log."""
    rows = spark.sql(f"""
        SELECT dataset, month,
               max_by(bytes, event_ts) FILTER (WHERE event = 'landed') AS landed_bytes,
               max(event_ts)           FILTER (WHERE event = 'landed') AS landed_ts,
               max(event_ts)           FILTER (WHERE event = 'loaded') AS loaded_ts
        FROM {LOG_TABLE}
        GROUP BY dataset, month
    """).collect()
    return {(r.dataset, r.month): r for r in rows}


def load_month(spark, vol: str, dataset: str, month: str) -> int:
    """Load one month's raw file into bronze.<dataset>_trips (replace-by-month), reconcile counts, return row count."""
    src = raw_path(vol, dataset, month)
    target = f"{CATALOG}.bronze.{dataset}_trips"
    df = (spark.read.parquet(src)
          .select("*",
                  F.col("_metadata.file_path").alias("_source_file"),
                  F.lit(month).alias("_source_month"),
                  F.current_timestamp().alias("_ingested_at")))
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"_source_month = '{month}'")
       .option("mergeSchema", "true")
       .saveAsTable(target))
    raw_n = spark.read.parquet(src).count()
    bronze_n = spark.table(target).filter(F.col("_source_month") == month).count()
    if raw_n != bronze_n:
        raise AssertionError(f"{target} {month}: raw={raw_n:,} bronze={bronze_n:,}")
    return bronze_n


def load_pending(spark, vol, datasets, months, state, log, max_loads) -> list[dict]:
    """Load every landed month that is new or re-landed; log each result; one failure doesn't stop the rest."""
    summary, loads = [], 0
    for month in months:
        for ds in datasets:
            s = state.get((ds, month))
            if not (s and needs_load(s.landed_ts, s.loaded_ts)):
                continue
            if loads >= max_loads:
                summary.append({"dataset": ds, "month": month, "action": "deferred"})
                continue
            try:
                n = load_month(spark, vol, ds, month)
                log("loaded", ds, month, None, n, None)
                summary.append({"dataset": ds, "month": month, "action": "loaded", "rows": n})
                loads += 1
            except Exception as e:
                log("error", ds, month, None, None, f"load: {e}"[:500])
                summary.append({"dataset": ds, "month": month, "action": "error"})
    return summary


def load_zones(spark, vol: str) -> int:
    """Fully reload the zone lookup into bronze.taxi_zones with an explicit schema; return its row count."""
    df = (spark.read.schema("LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
          .option("header", True).csv(f"{vol}/zones/taxi_zone_lookup.csv")
          .select("*", F.col("_metadata.file_path").alias("_source_file"),
                  F.current_timestamp().alias("_ingested_at")))
    df.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.bronze.taxi_zones")
    return spark.table(f"{CATALOG}.bronze.taxi_zones").count()