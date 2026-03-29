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

# ── CELL 1 · imports ──────────────────────────────────────────
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

print("Libraries loaded ✓")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 2 · watermark ────────────────────────────────────────
if spark.catalog.tableExists("silver_iss_location"):
    last_epoch = spark.table("silver_iss_location") \
                      .agg(F.max("epoch_ts")).collect()[0][0]
    print(f"Watermark: processing records after epoch {last_epoch}")
else:
    last_epoch = 0
    print("No Silver table found — full load mode")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 3 · read bronze (all partitions, filter by watermark) ─
df_raw = spark.read.option("multiline", "true") \
               .json("Files/bronze/iss_location/*/*")

df_new_only = df_raw.filter(
    F.col("timestamp").cast(LongType()) > last_epoch
)

new_count = df_new_only.count()
print(f"New bronze rows to process: {new_count}")

if new_count == 0:
    print("Nothing to process — exiting early")
    dbutils.notebook.exit("no_new_data")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 4 · transform to Silver ──────────────────────────────
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Add missing columns as null if they don't exist in this batch
def add_if_missing(df, col_name, col_type):
    if col_name not in df.columns:
        return df.withColumn(col_name, F.lit(None).cast(col_type))
    return df

df_safe = df_new_only
df_safe = add_if_missing(df_safe, "latitude", "string")
df_safe = add_if_missing(df_safe, "longitude", "string")
df_safe = add_if_missing(df_safe, "spacecraft_name", "string")

df_silver = df_safe.select(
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
).dropDuplicates(["epoch_ts"])

print(f"Transformed rows ready for Silver: {df_silver.count()}")
display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 5 · MERGE into Silver ────────────────────────────────
if spark.catalog.tableExists("silver_iss_location"):
    delta_table = DeltaTable.forName(spark, "silver_iss_location")
    delta_table.alias("target").merge(
        df_silver.alias("source"),
        "target.epoch_ts = source.epoch_ts"
    ).whenNotMatchedInsertAll().execute()
    print("MERGE complete ✓")
else:
    df_silver.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable("silver_iss_location")
    print("Table created fresh ✓")

total = spark.table("silver_iss_location").count()
print(f"Total Silver rows after run: {total}")
display(spark.table("silver_iss_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import notebookutils
for lh in notebookutils.lakehouse.list():
    print(f"Name: {lh.displayName}")
    print(f"ID:   {lh.id}")
    print(f"Workspace ID: {lh.workspaceId}")
    print("---")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
