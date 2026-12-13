# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze load
# MAGIC Loads one month of raw files from the Volume into Bronze Delta tables (raw columns + metadata). Idempotent: rerunning a month replaces it.

# COMMAND ----------

# Config: month to load and Volume location (change MONTH to load another month)
from pyspark.sql import functions as F

MONTH = "2025-01"
VOL = "/Volumes/workspace/nyc_taxi/raw"

# COMMAND ----------

# Create the bronze/silver/gold schemas if they don't exist
for layer in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{layer}")

# COMMAND ----------

# Define the loader: raw columns + 3 metadata columns, replacing only the target month
def load_bronze(dataset: str, month: str, target: str) -> None:
    src = f"{VOL}/{dataset}/{dataset}_tripdata_{month}.parquet"
    df = (spark.read.parquet(src)
          .select("*",
                  F.col("_metadata.file_path").alias("_source_file"),
                  F.lit(month).alias("_source_month"),
                  F.current_timestamp().alias("_ingested_at")))
    (df.write.format("delta")
       .mode("overwrite")
       .option("replaceWhere", f"_source_month = '{month}'")
       .saveAsTable(target))

# COMMAND ----------

# Load the three trip datasets into bronze.<dataset>_trips
for ds in ["yellow", "green", "fhvhv"]:
    load_bronze(ds, MONTH, f"workspace.bronze.{ds}_trips")

# COMMAND ----------

# Load the zone lookup into bronze.taxi_zones (reference table, full overwrite, explicit schema)
zones = (spark.read
         .schema("LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
         .option("header", True)
         .csv(f"{VOL}/zones/taxi_zone_lookup.csv")
         .select("*",
                 F.col("_metadata.file_path").alias("_source_file"),
                 F.current_timestamp().alias("_ingested_at")))
zones.write.format("delta").mode("overwrite").saveAsTable("workspace.bronze.taxi_zones")

# COMMAND ----------

# Validate: Bronze rows for the month must equal the raw file's row count (fails loudly on mismatch)
for ds in ["yellow", "green", "fhvhv"]:
    raw_n = spark.read.parquet(f"{VOL}/{ds}/{ds}_tripdata_{MONTH}.parquet").count()
    bronze_n = (spark.table(f"workspace.bronze.{ds}_trips")
                .filter(F.col("_source_month") == MONTH).count())
    print(f"{ds}: raw={raw_n:,} bronze={bronze_n:,}")
    assert raw_n == bronze_n, f"{ds} row count mismatch"