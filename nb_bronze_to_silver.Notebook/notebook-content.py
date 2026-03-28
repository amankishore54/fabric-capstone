# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "94fa049c-5e3e-4280-a2b1-d95fecf5f2fe",
# META       "default_lakehouse_name": "capestone_lakehouse",
# META       "default_lakehouse_workspace_id": "c32cb1f6-eb7a-48c8-8e28-b650cccae60b",
# META       "known_lakehouses": [
# META         {
# META           "id": "94fa049c-5e3e-4280-a2b1-d95fecf5f2fe"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Simulate upstream schema change — new field added to source
from pyspark.sql import functions as F

# Pretend this is the "new" data arriving with an extra column
data = [
    (1711234567, "28.4543", "72.3456", "success", "ISS"),   # new: spacecraft_name column
    (1711234568, "29.1234", "73.1234", "success", "ISS"),
]

df_new = spark.createDataFrame(data, ["timestamp", "latitude", "longitude", "message", "spacecraft_name"])

# Write it as if it's a new bronze file arriving today
df_new.write.mode("overwrite").json("Files/bronze/iss_location/2026-03-28/iss_snapshot.json")

print("Simulated new bronze data written with extra column ✓")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pyspark.sql.functions as F
from pyspark.sql.types import *

# Read raw JSON from bronze (all dates, all partitions)
df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

print(f"Row count: {df_raw.count()}")
df_raw.printSchema()
display(df_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver layer — flatten nested struct, cast types, add metadata
df_silver = df_raw.select(
    F.col("timestamp").cast(LongType()).alias("epoch_ts"),
    F.to_timestamp(F.col("timestamp").cast(LongType())).alias("event_time"),
    F.col("iss_position.latitude").cast(DoubleType()).alias("latitude"),
    F.col("iss_position.longitude").cast(DoubleType()).alias("longitude"),
    F.lit("iss").alias("source_id"),
    F.current_timestamp().alias("ingested_at")
)

# Write as Delta table to Silver
df_silver.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("silver_iss_location")

print(f"Silver rows written: {df_silver.count()}")
display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# Read all bronze partitions
df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

df_raw.printSchema()  # inspect — see what columns actually arrived
display(df_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# Read all bronze partitions
df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

# Fix schema drift — coalesce nested and flat lat/lon
df_silver = df_raw.select(
    F.col("timestamp").cast(LongType()).alias("epoch_ts"),
    F.to_timestamp(F.col("timestamp").cast(LongType())).alias("event_time"),
    F.coalesce(
        F.col("iss_position.latitude").cast(DoubleType()),
        F.col("latitude").cast(DoubleType())
    ).alias("latitude"),
    F.coalesce(
        F.col("iss_position.longitude").cast(DoubleType()),
        F.col("longitude").cast(DoubleType())
    ).alias("longitude"),
    F.col("spacecraft_name").alias("spacecraft_name"),
    F.lit("iss").alias("source_id"),
    F.current_timestamp().alias("ingested_at")
)

# Fix idempotency — MERGE instead of append
if spark.catalog.tableExists("silver_iss_location"):
    delta_table = DeltaTable.forName(spark, "silver_iss_location")
    delta_table.alias("target").merge(
        df_silver.dropDuplicates(["epoch_ts"]).alias("source"),
        "target.epoch_ts = source.epoch_ts"
    ).whenNotMatchedInsertAll().execute()
    print("MERGE complete — no duplicates possible")
else:
    df_silver.dropDuplicates(["epoch_ts"]) \
             .write.format("delta") \
             .mode("overwrite") \
             .option("overwriteSchema", "true") \
             .saveAsTable("silver_iss_location")
    print("Table created fresh")

count = spark.table("silver_iss_location").count()
print(f"Total Silver rows: {count}")
display(spark.table("silver_iss_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("DROP TABLE IF EXISTS silver_iss_location")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

df_silver = df_raw.select(
    F.col("timestamp").cast(LongType()).alias("epoch_ts"),
    F.to_timestamp(F.col("timestamp").cast(LongType())).alias("event_time"),
    F.coalesce(
        F.col("iss_position.latitude").cast(DoubleType()),
        F.col("latitude").cast(DoubleType())
    ).alias("latitude"),
    F.coalesce(
        F.col("iss_position.longitude").cast(DoubleType()),
        F.col("longitude").cast(DoubleType())
    ).alias("longitude"),
    F.col("spacecraft_name").alias("spacecraft_name"),
    F.lit("iss").alias("source_id"),
    F.current_timestamp().alias("ingested_at")
).dropDuplicates(["epoch_ts"]) \
 .filter(F.col("latitude").isNotNull())  # drop the bad simulated rows

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_iss_location")

count = spark.table("silver_iss_location").count()
print(f"Clean Silver rows: {count}")
display(spark.table("silver_iss_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import notebookutils

# Remove all bad folders
bad_paths = [
    "Files/bronze/iss_location/@utcnow('2026-03-23')",
    "Files/bronze/iss_location/@utcnow('yyyy-MM-dd')",
    "Files/bronze/iss_location/2026-03-28",
]

for path in bad_paths:
    try:
        notebookutils.fs.rm(path, recurse=True)
        print(f"Removed: {path}")
    except:
        print(f"Not found (already clean): {path}")

# Remove the stray file at root level
try:
    notebookutils.fs.rm("Files/bronze/iss_location/iss_snapshot_021213.json")
    print("Removed stray file")
except:
    print("Stray file not found")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Simulate data that SHOULD have arrived 2026-03-26 but is arriving now
late_data = [
    {"timestamp": 1774550000, "iss_position": {"latitude": "51.2345", "longitude": "12.3456"}, "message": "success"},
    {"timestamp": 1774553600, "iss_position": {"latitude": "52.1111", "longitude": "13.2222"}, "message": "success"},
]

df_late = spark.createDataFrame(late_data)

# It lands in the CORRECT historical partition, not today's
df_late.write.mode("overwrite") \
    .json("Files/bronze/iss_location/2026-03-26")

print("Late data written to 2026-03-26 partition")

# Now check — does your current Silver MERGE pick it up?
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import *

df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

print(f"Bronze files total rows: {df_raw.count()}")
print("Partitions found:")
df_raw.select(
    F.regexp_extract(F.input_file_name(), r'iss_location/([^/]+)/', 1).alias("partition_date")
).distinct().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Watermark pattern — only process files newer than last run
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Step 1 — get last processed timestamp from Silver
if spark.catalog.tableExists("silver_iss_location"):
    last_epoch = spark.table("silver_iss_location") \
                      .agg(F.max("epoch_ts")).collect()[0][0]
    print(f"Last processed epoch_ts: {last_epoch}")
else:
    last_epoch = 0
    print("No Silver table yet — full load")

# Step 2 — read all bronze but only process NEW rows
df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

df_new_only = df_raw.filter(
    F.col("timestamp").cast(LongType()) > last_epoch
)

print(f"Total bronze rows: {df_raw.count()}")
print(f"New rows to process: {df_new_only.count()}")
display(df_new_only)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Re-check watermark after new bronze file arrived
last_epoch = spark.table("silver_iss_location") \
                  .agg(F.max("epoch_ts")).collect()[0][0]

df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

df_new_only = df_raw.filter(
    F.col("timestamp").cast(LongType()) > last_epoch
)

print(f"Last processed epoch_ts: {last_epoch}")
print(f"Total bronze rows: {df_raw.count()}")
print(f"New rows to process: {df_new_only.count()}")
display(df_new_only)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
