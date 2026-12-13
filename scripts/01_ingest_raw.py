# Databricks notebook source
import os, urllib.request, shutil

BASE = "https://d37ci6vzurychx.cloudfront.net"
VOL = "/Volumes/workspace/nyc_taxi/raw"
MONTH = "2025-01"

def download(url: str, dest: str) -> str:
    """
    Download a file from `url` to `dest`, skipping it if it already exists.

    Creates parent directories as needed, streams the file to disk in 1 MB
    chunks, and verifies the final size against the Content-Length header.
    On any failure (including a size mismatch) the partial file is deleted
    and the exception is re-raised, so `dest` is never left incomplete.

    Returns "skipped (exists)" or "downloaded".
    """
    if os.path.exists(dest):
        return "skipped (exists)"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    try:
        with urllib.request.urlopen(url, timeout=60) as r:
            expected = int(r.headers["Content-Length"])
            with open(dest, "wb") as f:
                shutil.copyfileobj(r, f, length=1024 * 1024)
        if os.path.getsize(dest) != expected:
            raise IOError(f"size mismatch: {url}")
    except Exception:
        if os.path.exists(dest):
            os.remove(dest)  # never leave a partial file behind
        raise
    return "downloaded"

# COMMAND ----------

files = [
    (f"{ds}/{ds}_tripdata_{MONTH}.parquet", f"{BASE}/trip-data/{ds}_tripdata_{MONTH}.parquet")
    for ds in ["yellow", "green", "fhvhv"]
]
files.append(("zones/taxi_zone_lookup.csv", f"{BASE}/misc/taxi_zone_lookup.csv"))

for rel, url in files:
    print(rel, "->", download(url, f"{VOL}/{rel}"))

# COMMAND ----------

for rel, _ in files:
    print(f"{rel}: {os.path.getsize(f'{VOL}/{rel}'):,} bytes")

# COMMAND ----------

# one-time cleanup of the earlier test files in the Volume root
for p in ["_write_test.txt", "yellow_tripdata_2025-01.parquet"]:
    if os.path.exists(f"{VOL}/{p}"):
        dbutils.fs.rm(f"{VOL}/{p}")