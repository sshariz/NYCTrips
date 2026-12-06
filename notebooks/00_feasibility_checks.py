# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Feasibility checks
# MAGIC Confirms Databricks Free Edition can support this project: CDN reachability,
# MAGIC Unity Catalog Volume writes, file download, and Spark reads.

# COMMAND ----------

# 1. Can serverless compute resolve and reach the TLC CDN?
import socket, urllib.request

for h in ["pypi.org", "d37ci6vzurychx.cloudfront.net", "www.nyc.gov"]:
    try:
        print(h, "->", socket.gethostbyname(h))
    except Exception as e:
        print(h, "-> FAILED:", e)

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
fname = "yellow_tripdata_2025-01.parquet"
req = urllib.request.Request(f"{BASE_URL}/{fname}", method="HEAD")
with urllib.request.urlopen(req, timeout=15) as r:
    print("HEAD status:", r.status, "| bytes:", r.headers.get("Content-Length"))

# COMMAND ----------

# 2. Create schema and landing Volume
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.nyc_taxi")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi.raw")

# COMMAND ----------

# 3. Stream one file into the Volume (idempotent, with size check)
import os, shutil

VOL = "/Volumes/workspace/nyc_taxi/raw"
dest = f"{VOL}/{fname}"

if os.path.exists(dest):
    print("Already exists, skipping download")
else:
    with urllib.request.urlopen(f"{BASE_URL}/{fname}", timeout=60) as r:
        expected = int(r.headers["Content-Length"])
        with open(dest, "wb") as f:
            shutil.copyfileobj(r, f, length=1024 * 1024)
    actual = os.path.getsize(dest)
    print(f"expected={expected}, actual={actual}, match={expected == actual}")

# COMMAND ----------

# 4. Read with Spark
df = spark.read.parquet(dest)
df.printSchema()
print("rows:", df.count())