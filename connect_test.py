from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("DEFAULT").getOrCreate()
df = spark.read.parquet("/Volumes/workspace/nyc_taxi/raw/yellow/yellow_tripdata_2025-01.parquet")
print(df.count())  # expect 3475226