# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ac0530e6-e1e8-4152-b224-288027551d68",
# META       "default_lakehouse_name": "lh_cra",
# META       "default_lakehouse_workspace_id": "9a788ad9-504a-4ba3-be18-d8d4001a7c55",
# META       "known_lakehouses": [
# META         {
# META           "id": "ac0530e6-e1e8-4152-b224-288027551d68"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

year = "2023"
state = "NC"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import re, uuid
from pyspark.sql import functions as F

path = f"Files/raw/hmda/year={year}/state={state}/"
df = spark.read.option("header", True).option("inferSchema", False).csv(path)
df = df.withColumn("_source_file", F.col("_metadata.file_path"))
df = df.toDF(*[c if c.startswith("_") else re.sub(r"[^0-9a-zA-Z]+", "_", c).strip("_").lower()
               for c in df.columns])
df = (df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(str(uuid.uuid4())))
        .withColumn("_load_state", F.lit(state)))

w = df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
if spark.catalog.tableExists("bronze.hmda_lar"):
    w.option("replaceWhere", f"activity_year = '{year}' AND _load_state = '{state}'").saveAsTable("bronze.hmda_lar")
else:
    w.partitionBy("activity_year").saveAsTable("bronze.hmda_lar")

print(year, state, "rows:", df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
