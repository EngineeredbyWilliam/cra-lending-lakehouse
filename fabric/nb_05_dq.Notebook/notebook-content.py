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

import uuid
from datetime import datetime
from pyspark.sql import functions as F

run_id = str(uuid.uuid4())
h = spark.table("silver.hmda_application").where((F.col("activity_year") == int(year)) & (F.col("state_code") == state))
tracts = spark.table("silver.census_tract").where(F.col("tract_year") == int(year))
total = h.count()
unmatched = h.where(F.col("census_tract").isNotNull()).join(tracts, "census_tract", "left_anti").count()

checks = [  # (rule, severity, failed_rows)
    ("rows_loaded", "critical", 0 if total > 0 else 1),
    ("census_tract_is_11_digits", "critical",
        h.where(F.col("census_tract").isNotNull() & ~F.col("census_tract").rlike("^[0-9]{11}$")).count()),
    ("action_taken_in_1_to_8", "critical",
        h.where(F.col("action_taken").isNull() | ~F.col("action_taken").between(1, 8)).count()),
    ("loan_amount_positive", "critical",
        h.where(F.col("loan_amount").isNull() | (F.col("loan_amount") <= 0)).count()),
    ("tract_match_rate_over_99pct", "critical", unmatched if unmatched > 0.01 * total else 0),
    ("census_tract_missing", "warning", h.where(F.col("census_tract").isNull()).count()),
    ("income_missing", "warning", h.where(F.col("income_000s").isNull()).count()),
]

now = datetime.utcnow()
rows = [(run_id, year, state, r, sev, int(n), n == 0, now) for r, sev, n in checks]
spark.createDataFrame(rows, spark.table("ops.dq_results").schema) \
     .write.mode("append").saveAsTable("ops.dq_results")

failed = [r for r, sev, n in checks if sev == "critical" and n > 0]
spark.sql(f"DELETE FROM ops.load_control WHERE source = 'hmda' AND year = '{year}' AND state = '{state}'")
spark.createDataFrame([("hmda", year, state, "failed_dq" if failed else "loaded", total, now)],
                      spark.table("ops.load_control").schema) \
     .write.mode("append").saveAsTable("ops.load_control")

display(spark.table("ops.dq_results").where(F.col("run_id") == run_id))
if failed:
    raise Exception(f"Critical data quality checks failed for {state} {year}: {failed}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
