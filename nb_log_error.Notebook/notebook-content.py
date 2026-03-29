# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": "",
# META       "known_lakehouses": [
# META         {
# META           "id": "94fa049c-5e3e-4280-a2b1-d95fecf5f2fe"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ── nb_log_error · full error logging ────────────────────────
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime

# Safe parameter fetch — never returns None
def get_param(name, default):
    try:
        val = getArgument(name, default)
        return val if val is not None else default
    except:
        return default

pipeline_run_id = get_param("pipelineRunId", "manual_run")
activity_name   = get_param("activityName",  "unknown")
error_message   = get_param("errorMessage",  "no message")

print(f"Pipeline run: {pipeline_run_id}")
print(f"Activity:     {activity_name}")
print(f"Message:      {error_message}")

schema = StructType([
    StructField("pipeline_run_id", StringType(),    False),
    StructField("activity_name",   StringType(),    True),
    StructField("error_message",   StringType(),    True),
    StructField("logged_at",       TimestampType(), False),
])

df_error = spark.createDataFrame([
    (str(pipeline_run_id), str(activity_name), str(error_message), datetime.utcnow())
], schema)

lakehouse_path = "abfss://c32cb1f6-eb7a-48c8-8e28-b650cccae60b@onelake.dfs.fabric.microsoft.com/94fa049c-5e3e-4280-a2b1-d95fecf5f2fe/Tables/error_log"

df_error.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .save(lakehouse_path)

print("Error logged ✓")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
