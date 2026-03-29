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

# ── CELL 1 · imports & config ─────────────────────────────────
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable
from datetime import datetime

# Table being checked — easy to change for other tables later
TARGET_TABLE = "silver_iss_location"
RUN_ID = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

print(f"Quality check run: {RUN_ID}")
print(f"Target table: {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 2 · load & define checks ────────────────────────────
df = spark.table(TARGET_TABLE)
total_rows = df.count()
print(f"Total rows in {TARGET_TABLE}: {total_rows}")

# Each check is: (check_name, value, passed: bool)
checks = []

# 1. Null checks on critical columns
for col_name in ["epoch_ts", "latitude", "longitude", "source_id"]:
    null_count = df.filter(F.col(col_name).isNull()).count()
    checks.append((
        f"null_check_{col_name}",
        null_count,
        null_count == 0
    ))

# 2. Range checks — lat/lon must be physically valid
invalid_lat = df.filter(
    (F.col("latitude") < -90) | (F.col("latitude") > 90)
).count()
checks.append(("range_check_latitude", invalid_lat, invalid_lat == 0))

invalid_lon = df.filter(
    (F.col("longitude") < -180) | (F.col("longitude") > 180)
).count()
checks.append(("range_check_longitude", invalid_lon, invalid_lon == 0))

# 3. Row count check — alert if table has suspiciously few rows
checks.append((
    "min_row_count",
    total_rows,
    total_rows >= 3
))

# 4. Freshness check — latest record should be within last 48 hours
latest_epoch = df.agg(F.max("epoch_ts")).collect()[0][0]
hours_since_latest = (datetime.utcnow().timestamp() - latest_epoch) / 3600
checks.append((
    "freshness_check_48h",
    round(hours_since_latest, 1),
    hours_since_latest <= 48
))

# Print results
print(f"\n{'Check':<35} {'Value':>10} {'Status':>10}")
print("-" * 58)
for name, value, passed in checks:
    status = "PASS ✓" if passed else "FAIL ✗"
    print(f"{name:<35} {str(value):>10} {status:>10}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 3 · log to quality_log Delta table ──────────────────
schema = StructType([
    StructField("run_id",       StringType(),    False),
    StructField("table_name",   StringType(),    False),
    StructField("check_name",   StringType(),    False),
    StructField("check_value",  DoubleType(),    True),
    StructField("passed",       BooleanType(),   False),
    StructField("checked_at",   TimestampType(), False),
])

rows = [(
    RUN_ID,
    TARGET_TABLE,
    name,
    float(value),
    passed,
    datetime.utcnow()
) for name, value, passed in checks]

df_log = spark.createDataFrame(rows, schema)

df_log.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("quality_log")

print(f"Logged {len(rows)} checks to quality_log ✓")
display(df_log)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── CELL 4 · halt if checks failed ───────────────────────────
failed_checks = [(n, v) for n, v, p in checks if not p]

if failed_checks:
    msg = "Quality checks FAILED:\n"
    for name, value in failed_checks:
        msg += f"  ✗ {name} = {value}\n"
    print(msg)
    raise Exception(msg)  # this halts the pipeline activity
else:
    print("All quality checks passed ✓")
    print(f"Run {RUN_ID} clean — safe to proceed to Gold")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── View quality log history ──────────────────────────────────
display(
    spark.table("quality_log")
         .orderBy("checked_at", "check_name")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Show quality history — pass and fail runs side by side ────
from pyspark.sql import functions as F

display(
    spark.table("quality_log")
         .groupBy("run_id", "checked_at")
         .agg(
             F.count("*").alias("total_checks"),
             F.sum(F.when(F.col("passed"), 1).otherwise(0)).alias("passed"),
             F.sum(F.when(~F.col("passed"), 1).otherwise(0)).alias("failed")
         )
         .orderBy("checked_at")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
