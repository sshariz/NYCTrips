"""Silver layer: airport trips unified across Yellow, Green, and HVFHV.

For one (dataset, month) slice, build_month() does this:

    Bronze slice -> keep rows touching an airport zone -> map to the unified columns
                 -> derive shared columns -> apply quality rules
                 -> valid rows   -> silver.airport_trips
                 -> rejected rows -> silver.airport_trips_quarantine (with reject_reasons)

Guarantees:
  * Idempotent: each slice is written with replaceWhere, so a rerun replaces only that slice.
  * Reconciled: Bronze airport-eligible rows == valid rows + quarantined rows, or the build fails.
  * Strict schema: mergeSchema is deliberately off, so unexpected column or type drift fails loudly.
  * Nothing is silently dropped: rule failures are quarantined with a reason; soft issues are flagged.
"""
from pyspark.sql import functions as F

from nyctrips.config import (
    AIRPORT_ZONES, BRONZE_TABLES, BRONZE_ZONES, HVFHV_OPERATORS, LOG_TABLE, MAX_DURATION_MIN,
    MAX_MPH, MONEY_COMPONENTS, PLACEHOLDER_ZONES, SILVER_COLUMNS, SILVER_QUARANTINE,
    SILVER_TRIPS, SILVER_ZONES,
)
from nyctrips.ingest import month_bounds, needs_load


# =============================================================================
# 1. Small expression helpers
# =============================================================================
def _sum0(*cols):
    """Sum columns, treating nulls as 0 (so one missing component doesn't null the whole sum)."""
    return sum(F.coalesce(F.col(c), F.lit(0.0)) for c in cols)


def _airport_code(zone_col: str):
    """Airport code (EWR/JFK/LGA) for a zone-ID column, or null if the zone isn't an airport.

    Built as CASE WHEN rather than a map lookup, so a missing key can never raise an error.
    """
    expr = None
    for zone_id, code in AIRPORT_ZONES.items():
        cond = F.col(zone_col) == zone_id
        expr = F.when(cond, code) if expr is None else expr.when(cond, code)
    return expr


def _is_eligible():
    """True when a Bronze row starts or ends at an airport zone. Column names match in all three datasets."""
    ids = list(AIRPORT_ZONES)
    return F.col("PULocationID").isin(ids) | F.col("DOLocationID").isin(ids)


def _operator_expr():
    """HVFHV operator name from the license number; unknown licenses become 'Other HVFHV'."""
    expr = None
    for code, name in HVFHV_OPERATORS.items():
        cond = F.col("hvfhs_license_num") == code
        expr = F.when(cond, name) if expr is None else expr.when(cond, name)
    return expr.otherwise("Other HVFHV")


def _speed_mph():
    """Implied speed. Null unless duration and distance are both positive, so no division by zero."""
    return F.expr(
        "CASE WHEN duration_min > 0 AND distance_mi > 0 "
        "THEN try_divide(distance_mi, duration_min / 60.0) END"
    )


def _slice_filter(dataset: str, month: str) -> str:
    """SQL predicate selecting one (dataset, month) slice of a Silver table."""
    return f"source_dataset = '{dataset}' AND source_month = '{month}'"


# =============================================================================
# 2. Column mappers: one per dataset, Bronze column -> canonical Silver column
#    Only columns the dataset actually has are mapped; conform() fills in the rest as typed nulls.
# =============================================================================
def _yellow_columns() -> dict:
    return {
        "operator": F.lit("Yellow taxi"),
        "pickup_ts": F.col("tpep_pickup_datetime"),
        "dropoff_ts": F.col("tpep_dropoff_datetime"),
        "pickup_zone_id": F.col("PULocationID"),
        "dropoff_zone_id": F.col("DOLocationID"),
        "distance_mi": F.col("trip_distance"),
        "passenger_count": F.col("passenger_count"),
        "fare_base": F.col("fare_amount"),
        "tolls": F.col("tolls_amount"),
        "airport_fee": F.col("Airport_fee"),  # capital A in the Yellow files
        "congestion_surcharge": F.col("congestion_surcharge"),
        "cbd_congestion_fee": F.col("cbd_congestion_fee"),
        "other_charges": _sum0("extra", "mta_tax", "improvement_surcharge"),
        "tip": F.col("tip_amount"),  # card tips only; cash tips are not recorded
        "payment_type": F.col("payment_type"),
        "rate_code": F.when(F.col("RatecodeID") != 99, F.col("RatecodeID")),  # 99 = unknown -> null
    }


def _green_columns() -> dict:
    # Same as Yellow, except: no airport_fee column, and ehail_fee (100% null) is dropped.
    return {
        "operator": F.lit("Green taxi"),
        "pickup_ts": F.col("lpep_pickup_datetime"),
        "dropoff_ts": F.col("lpep_dropoff_datetime"),
        "pickup_zone_id": F.col("PULocationID"),
        "dropoff_zone_id": F.col("DOLocationID"),
        "distance_mi": F.col("trip_distance"),
        "passenger_count": F.col("passenger_count"),
        "fare_base": F.col("fare_amount"),
        "tolls": F.col("tolls_amount"),
        "congestion_surcharge": F.col("congestion_surcharge"),
        "cbd_congestion_fee": F.col("cbd_congestion_fee"),
        "other_charges": _sum0("extra", "mta_tax", "improvement_surcharge"),
        "tip": F.col("tip_amount"),
        "payment_type": F.col("payment_type"),
        "rate_code": F.when(F.col("RatecodeID") != 99, F.col("RatecodeID")),
    }


def _hvfhv_columns() -> dict:
    return {
        "operator": _operator_expr(),
        "pickup_ts": F.col("pickup_datetime"),
        "dropoff_ts": F.col("dropoff_datetime"),
        "request_ts": F.col("request_datetime"),
        "on_scene_ts": F.col("on_scene_datetime"),
        "pickup_zone_id": F.col("PULocationID"),
        "dropoff_zone_id": F.col("DOLocationID"),
        "distance_mi": F.col("trip_miles"),
        "fare_base": F.col("base_passenger_fare"),  # pre-fee price, not a meter fare
        "tolls": F.col("tolls"),
        "airport_fee": F.col("airport_fee"),
        "congestion_surcharge": F.col("congestion_surcharge"),
        "cbd_congestion_fee": F.col("cbd_congestion_fee"),
        "other_charges": _sum0("bcf", "sales_tax"),  # Black Car Fund + NYS sales tax
        "tip": F.col("tips"),
        "driver_pay": F.col("driver_pay"),
        "dispatching_base_num": F.col("dispatching_base_num"),
        "originating_base_num": F.col("originating_base_num"),
        "shared_request_flag": F.col("shared_request_flag"),
        "shared_match_flag": F.col("shared_match_flag"),
    }


COLUMN_MAPPERS = {"yellow": _yellow_columns, "green": _green_columns, "fhvhv": _hvfhv_columns}


# =============================================================================
# 3. Unify: conform to one schema, then derive the shared columns
# =============================================================================
def conform(df):
    """Return df with exactly the canonical columns, in canonical order and types.

    Columns a dataset doesn't have (driver_pay for taxis, airport_fee for Green, ...) become typed nulls,
    so all three datasets share one schema. Derived columns also start as null placeholders here and
    are filled in by derive().
    """
    return df.select(*[
        (F.col(name) if name in df.columns else F.lit(None)).cast(dtype).alias(name)
        for name, dtype in SILVER_COLUMNS
    ])


def derive(df):
    """Compute the columns defined identically for every dataset (direction, duration, totals, flags)."""
    pickup_air, dropoff_air = _airport_code("pickup_zone_id"), _airport_code("dropoff_zone_id")
    return (
        df
        .withColumn("pickup_airport", pickup_air)
        .withColumn("dropoff_airport", dropoff_air)
        # The Bronze filter guarantees at least one end is an airport, so one branch always matches.
        .withColumn("direction",
                    F.when(pickup_air.isNotNull() & dropoff_air.isNotNull(), "airport_to_airport")
                     .when(pickup_air.isNotNull(), "from_airport")
                     .when(dropoff_air.isNotNull(), "to_airport"))
        # Wall-clock difference between the two timezone-less timestamps, so DST can't distort it.
        .withColumn("duration_min", F.expr("timestampdiff(SECOND, pickup_ts, dropoff_ts) / 60.0"))
        .withColumn("total_excl_tip", _sum0(*MONEY_COMPONENTS))
        # Flags: rows stay in Silver and are marked. Gold decides how to treat them.
        .withColumn("is_flex_fare", F.coalesce(F.col("payment_type") == 0, F.lit(False)))
        .withColumn("has_placeholder_zone",
                    F.coalesce(F.col("pickup_zone_id").isin(*PLACEHOLDER_ZONES)
                               | F.col("dropoff_zone_id").isin(*PLACEHOLDER_ZONES), F.lit(False)))
        .withColumn("zero_distance", F.coalesce(F.col("distance_mi") == 0, F.lit(False)))
        # Taxi tips exclude cash, so taxi tips are comparable to HVFHV tips only on credit-card trips.
        .withColumn("tip_comparable",
                    F.when(F.col("source_dataset") == "hvfhv", F.lit(True))
                     .otherwise(F.coalesce(F.col("payment_type") == 1, F.lit(False))))
        .withColumn("silver_loaded_at", F.current_timestamp())
    )


def unify(spark, dataset: str, month: str):
    """Airport-eligible rows of one Bronze slice, in the unified schema (before quality rules)."""
    bronze = spark.table(BRONZE_TABLES[dataset]).filter(F.col("_source_month") == month)
    mapped = bronze.filter(_is_eligible()).select(
        F.lit(dataset).alias("source_dataset"),
        F.lit(month).alias("source_month"),
        *[expr.alias(name) for name, expr in COLUMN_MAPPERS[dataset]().items()],
    )
    return derive(conform(mapped))


# =============================================================================
# 4. Quality rules: hard failures go to quarantine with reasons
# =============================================================================
def apply_rules(df, month: str):
    """Split unified rows into (valid, quarantine). A row can fail several rules at once.

    Rules (a null condition never rejects a row):
      out_of_month      pickup falls outside the month of the file it came from
      bad_timestamps    dropoff at or before pickup, or duration over MAX_DURATION_MIN
      negative_amount   fare_base < 0, or driver_pay < 0
      implausible_speed implied speed above MAX_MPH
    """
    start, end = month_bounds(month)
    reasons = F.array_compact(F.array(
        F.when((F.col("pickup_ts") < start) | (F.col("pickup_ts") >= end), F.lit("out_of_month")),
        F.when((F.col("dropoff_ts") <= F.col("pickup_ts")) | (F.col("duration_min") > MAX_DURATION_MIN),
               F.lit("bad_timestamps")),
        F.when((F.col("fare_base") < 0) | (F.col("driver_pay") < 0), F.lit("negative_amount")),
        F.when(_speed_mph() > MAX_MPH, F.lit("implausible_speed")),
    ))
    flagged = df.withColumn("reject_reasons", reasons)
    valid = flagged.filter(F.size("reject_reasons") == 0).drop("reject_reasons")
    quarantine = flagged.filter(F.size("reject_reasons") > 0)
    return valid, quarantine


# =============================================================================
# 5. Zone dimension
# =============================================================================
# Sanity check on the assumption behind AIRPORT_ZONES: these IDs must be these airports in the lookup.
EXPECTED_AIRPORT_NAMES = {1: "Newark", 132: "JFK", 138: "LaGuardia"}


def build_zones(spark) -> int:
    """Build silver.taxi_zones from the Bronze lookup, adding airport and placeholder flags. Returns row count."""
    zones = spark.table(BRONZE_ZONES)

    # Validate before using: the airport zone IDs must carry the expected names.
    names = {r["LocationID"]: r["Zone"] for r in zones.filter(F.col("LocationID").isin(list(AIRPORT_ZONES))).collect()}
    for zone_id, keyword in EXPECTED_AIRPORT_NAMES.items():
        assert keyword in (names.get(zone_id) or ""), f"zone {zone_id} is {names.get(zone_id)!r}, expected '{keyword}'"

    out = zones.select(
        F.col("LocationID").alias("location_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone"),
        _airport_code("LocationID").alias("airport_code"),
        F.col("LocationID").isin(list(AIRPORT_ZONES)).alias("is_airport"),
        F.col("LocationID").isin(list(PLACEHOLDER_ZONES)).alias("is_placeholder"),
    )
    out.write.format("delta").mode("overwrite").saveAsTable(SILVER_ZONES)

    result = spark.table(SILVER_ZONES)
    assert result.count() == zones.count(), "zone row count changed between Bronze and Silver"
    assert result.filter("is_airport").count() == len(AIRPORT_ZONES), "unexpected number of airport zones"
    return result.count()


# =============================================================================
# 6. Build one slice, with reconciliation
# =============================================================================
def _write_slice(df, table: str, dataset: str, month: str) -> None:
    """Replace one (dataset, month) slice of a Silver table (rerun-safe). No mergeSchema: drift must fail."""
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", _slice_filter(dataset, month))
       .saveAsTable(table))


def build_month(spark, dataset: str, month: str) -> dict:
    """Build one dataset-month into Silver and verify: Bronze eligible == valid + quarantined."""
    bronze = spark.table(BRONZE_TABLES[dataset]).filter(F.col("_source_month") == month)
    counts = bronze.agg(F.count("*").alias("total"),
                        F.sum(_is_eligible().cast("int")).alias("eligible")).first()
    bronze_rows, eligible = int(counts["total"]), int(counts["eligible"] or 0)
    if eligible == 0:
        raise AssertionError(f"{dataset} {month}: no airport-eligible rows in Bronze (is the slice loaded?)")

    valid, quarantine = apply_rules(unify(spark, dataset, month), month)
    _write_slice(valid, SILVER_TRIPS, dataset, month)
    _write_slice(quarantine, SILVER_QUARANTINE, dataset, month)

    # Count what was actually written, not what we intended to write.
    where = _slice_filter(dataset, month)
    valid_n = spark.table(SILVER_TRIPS).filter(where).count()
    quarantined_n = spark.table(SILVER_QUARANTINE).filter(where).count()
    if eligible != valid_n + quarantined_n:
        raise AssertionError(f"{dataset} {month}: eligible={eligible:,} but valid={valid_n:,} + quarantined={quarantined_n:,}")
    return {"bronze_rows": bronze_rows, "eligible": eligible, "valid": valid_n, "quarantined": quarantined_n}


# =============================================================================
# 7. Orchestration: which slices need building
# =============================================================================
def read_state(spark) -> dict:
    """Latest Bronze load time and Silver build time per (dataset, month), read from the ingestion log."""
    rows = spark.sql(f"""
        SELECT dataset, month,
               max(event_ts) FILTER (WHERE event = 'loaded')        AS bronze_ts,
               max(event_ts) FILTER (WHERE event = 'silver_loaded') AS silver_ts
        FROM {LOG_TABLE}
        GROUP BY dataset, month
    """).collect()
    return {(r.dataset, r.month): r for r in rows}


def build_pending(spark, datasets, months, state, log, max_builds) -> list:
    """Build every slice that is loaded in Bronze but missing from Silver, or older than its Bronze load.

    One failing slice is logged and skipped; the others continue. max_builds caps work per run (quota).
    """
    summary, builds = [], 0
    for month in months:
        for ds in datasets:
            s = state.get((ds, month))
            # Reuses the Bronze rule: work is needed if the input is newer than the last output.
            if not (s and needs_load(s.bronze_ts, s.silver_ts)):
                continue
            if builds >= max_builds:
                summary.append({"dataset": ds, "month": month, "action": "deferred"})
                continue
            try:
                result = build_month(spark, ds, month)
                log("silver_loaded", ds, month, None, result["valid"],
                    f"eligible={result['eligible']}; quarantined={result['quarantined']}")
                summary.append({"dataset": ds, "month": month, "action": "built", **result})
                builds += 1
            except Exception as e:
                log("error", ds, month, None, None, f"silver: {e}"[:500])
                summary.append({"dataset": ds, "month": month, "action": "error"})
    return summary


# =============================================================================
# 8. Reports and diagnostics
# =============================================================================
def slice_summary(spark):
    """Valid and quarantined row counts per (dataset, month), side by side."""
    keys = ["source_dataset", "source_month"]
    valid = spark.table(SILVER_TRIPS).groupBy(*keys).count().withColumnRenamed("count", "valid")
    quar = spark.table(SILVER_QUARANTINE).groupBy(*keys).count().withColumnRenamed("count", "quarantined")
    return valid.join(quar, keys, "full_outer").na.fill(0, ["valid", "quarantined"]).orderBy(*keys)


def quarantine_report(spark):
    """Quarantined rows by reason. A row with several reasons is counted once per reason."""
    return (spark.table(SILVER_QUARANTINE)
            .select("source_dataset", "source_month", F.explode("reject_reasons").alias("reason"))
            .groupBy("source_dataset", "source_month", "reason").count()
            .orderBy("source_dataset", "source_month", F.desc("count")))


def speed_profile(unified, thresholds=(60, 80, 100, 120, 150)):
    """Rows exceeding each speed threshold, to choose MAX_MPH from data (run on unify() output)."""
    speed = _speed_mph()
    return unified.agg(F.count("*").alias("rows"),
                       *[F.sum((speed > t).cast("int")).alias(f"over_{t}mph") for t in thresholds])


def duplicate_report(spark, dataset: str, month: str) -> dict:
    """Exact-duplicate rows within one Silver slice (ignoring the build timestamp). Reported, never removed."""
    t = spark.table(SILVER_TRIPS).filter(_slice_filter(dataset, month)).drop("silver_loaded_at")
    rows, distinct = t.count(), t.distinct().count()
    return {"rows": rows, "distinct_rows": distinct, "exact_duplicates": rows - distinct}