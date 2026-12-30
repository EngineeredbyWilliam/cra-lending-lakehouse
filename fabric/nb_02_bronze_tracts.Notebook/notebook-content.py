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

# PARAMETERS CELL ********************

year = "2023"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import re, pandas as pd
from pyspark.sql import functions as F

xlsx = f"/lakehouse/default/Files/raw/ffiec_tracts/year={year}/ffiec_tracts_{year}.xlsx"

SHEET = 1        # sheet 2 in Excel (pandas counts from 0)
HEADER_ROW = 0   # column names on Excel row 1 (pandas counts from 0)

pdf = pd.read_excel(xlsx, sheet_name=SHEET, header=HEADER_ROW, dtype=str).fillna("")
pdf.columns = [re.sub(r"[^0-9a-zA-Z]+", "_", str(c)).strip("_").lower() for c in pdf.columns]
print("tract rows:", len(pdf))
print(pdf.columns.tolist())
display(pdf.head(5))

df = spark.createDataFrame(pdf).withColumn("file_year", F.lit(year)) \
        .withColumn("_ingested_at", F.current_timestamp())
w = df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
if spark.catalog.tableExists("bronze.ffiec_tracts"):
    w.option("replaceWhere", f"file_year = '{year}'").saveAsTable("bronze.ffiec_tracts")
else:
    w.saveAsTable("bronze.ffiec_tracts")
print("Saved bronze.ffiec_tracts")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
