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

for s in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s}")

spark.sql("""CREATE TABLE IF NOT EXISTS ops.load_control (
  source STRING, year STRING, state STRING, status STRING,
  row_count BIGINT, loaded_at TIMESTAMP) USING DELTA""")

spark.sql("""CREATE TABLE IF NOT EXISTS ops.dq_results (
  run_id STRING, year STRING, state STRING, rule STRING, severity STRING,
  failed_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP) USING DELTA""")

for year in ["2023", "2024"]:
    notebookutils.fs.mkdirs(f"Files/raw/ffiec_tracts/year={year}")
    for state in ["NC", "SC"]:
        notebookutils.fs.mkdirs(f"Files/raw/hmda/year={year}/state={state}")
print("Setup complete")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
