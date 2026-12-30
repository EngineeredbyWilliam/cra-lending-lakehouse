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

from pyspark.sql import functions as F
from delta.tables import DeltaTable

b = spark.table("bronze.hmda_lar").where((F.col("activity_year") == year) & (F.col("_load_state") == state))
data_cols = [c for c in b.columns if not c.startswith("_")]
b = b.withColumn("row_hash", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in data_cols]), 256))

def num(c):   # "NA" / "Exempt" / blank -> null
    return F.when(F.col(c).isin("NA", "Exempt", ""), None).otherwise(F.col(c)).cast("double")
def digits(c, n):  # keep leading zeros; non-numeric -> null
    return F.when(F.col(c).rlike("^[0-9]+$"), F.lpad(F.col(c), n, "0"))
def label(c, d):
    return F.create_map([F.lit(x) for kv in d.items() for x in kv])[F.col(c)]

ACTION = {"1": "Loan originated", "2": "Approved, not accepted", "3": "Denied", "4": "Withdrawn",
          "5": "File closed incomplete", "6": "Purchased loan", "7": "Preapproval denied",
          "8": "Preapproval approved, not accepted"}
PURPOSE = {"1": "Home purchase", "2": "Home improvement", "31": "Refinancing",
           "32": "Cash-out refinancing", "4": "Other purpose", "5": "Not applicable"}

s = (b.select(
        F.col("activity_year").cast("int").alias("activity_year"),
        "lei", F.col("derived_msa_md").alias("msa_md"), "state_code",
        digits("county_code", 5).alias("county_code"),
        digits("census_tract", 11).alias("census_tract"),
        F.col("action_taken").cast("int").alias("action_taken"),
        label("action_taken", ACTION).alias("action_taken_desc"),
        label("loan_purpose", PURPOSE).alias("loan_purpose_desc"),
        F.col("derived_loan_product_type").alias("loan_product_type"),
        num("loan_amount").alias("loan_amount"),
        num("income").alias("income_000s"),
        num("tract_to_msa_income_percentage").alias("tract_to_msa_income_pct"),
        num("tract_owner_occupied_units").alias("tract_owner_occupied_units"),
        "row_hash")
     .withColumn("is_originated", F.col("action_taken") == 1)
     .dropDuplicates(["row_hash"]))

if not spark.catalog.tableExists("silver.hmda_application"):
    s.write.format("delta").partitionBy("activity_year").saveAsTable("silver.hmda_application")
else:
    (DeltaTable.forName(spark, "silver.hmda_application").alias("t")
       .merge(s.alias("s"), f"t.activity_year = {int(year)} AND t.row_hash = s.row_hash")
       .whenNotMatchedInsertAll().execute())
print(state, year, "silver rows for this batch:", s.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

COLS = {"state": "state_code", "county": "county_code", "tract": "tract",   # set for the 2023 FFIEC file
        "msa": "msa_md_code", "income_level": "tract_income_level"}
TRACT_HAS_DECIMAL = False  # 2023 FFIEC tracts are 6 digits like 030101 (True only if they look like 14.00)

t = spark.table("bronze.ffiec_tracts").where(F.col("file_year") == year)
tract6 = (F.lpad(F.round(F.col(COLS["tract"]).cast("double") * 100).cast("int").cast("string"), 6, "0")
          if TRACT_HAS_DECIMAL else F.lpad(F.col(COLS["tract"]), 6, "0"))
lvl = F.lower(F.trim(F.col(COLS["income_level"])))
ct = (t.select(
        F.lit(int(year)).alias("tract_year"),
        F.concat(F.lpad(F.col(COLS["state"]), 2, "0"), F.lpad(F.col(COLS["county"]), 3, "0"), tract6).alias("census_tract"),
        F.col(COLS["msa"]).alias("msa_md"),
        F.when(lvl.isin("1", "low"), "Low").when(lvl.isin("2", "moderate"), "Moderate")
         .when(lvl.isin("3", "middle"), "Middle").when(lvl.isin("4", "upper"), "Upper")
         .otherwise("Unknown").alias("income_level"))
      .dropDuplicates(["tract_year", "census_tract"]))
display(ct.where(F.col("census_tract").startswith("37") | F.col("census_tract").startswith("45")).limit(5))

w = ct.write.format("delta").mode("overwrite")
if spark.catalog.tableExists("silver.census_tract"):
    w.option("replaceWhere", f"tract_year = {int(year)}").saveAsTable("silver.census_tract")
else:
    w.saveAsTable("silver.census_tract")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

h = spark.table("silver.hmda_application").where((F.col("activity_year") == int(year)) & (F.col("state_code") == state))
m = h.join(spark.table("silver.census_tract").where(F.col("tract_year") == int(year)), "census_tract", "left_semi").count()
print(f"{state} {year}: {m:,} of {h.where(F.col('census_tract').isNotNull()).count():,} HMDA rows matched a tract")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
