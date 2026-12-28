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

from pyspark.sql import functions as F, Window as W

lv = spark.createDataFrame(
    [(1, "Low", True, "< 50%"), (2, "Moderate", True, "50% to < 80%"), (3, "Middle", False, "80% to < 120%"),
     (4, "Upper", False, ">= 120%"), (5, "Unknown", False, "0% or not available")],
    "income_level_key INT, income_level STRING, is_lmi BOOLEAN, tract_mfi_pct_range STRING")
lv.write.format("delta").mode("overwrite").saveAsTable("gold.dim_income_level")

h = spark.table("silver.hmda_application")
units = h.groupBy(F.col("activity_year").alias("tract_year"), "census_tract") \
         .agg(F.max("tract_owner_occupied_units").alias("owner_occupied_units"))
dt = (spark.table("silver.census_tract")
        .where(F.col("census_tract").startswith("37") | F.col("census_tract").startswith("45"))   # NC, SC
        .join(lv.select("income_level", "income_level_key"), "income_level", "left")
        .join(units, ["tract_year", "census_tract"], "left")
        .withColumn("tract_key", F.row_number().over(W.orderBy("tract_year", "census_tract")))
        .select("tract_key", "tract_year", "census_tract",
                F.when(F.col("census_tract").startswith("37"), "NC").otherwise("SC").alias("state"),
                F.substring("census_tract", 1, 5).alias("county_fips"),
                "msa_md", "income_level", "income_level_key", "owner_occupied_units"))
unknown = spark.createDataFrame([(-1, 0, "Unknown", "Unknown", "00000", None, "Unknown", 5, None)], dt.schema)
dt = dt.unionByName(unknown)
dt.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_tract")

d = dt.where("tract_key > 0").select("tract_key", "tract_year", F.col("census_tract").alias("d_tract"), "income_level_key")
fact = (h.join(d, (h.activity_year == d.tract_year) & (h.census_tract == d.d_tract), "left")
         .select(F.coalesce("tract_key", F.lit(-1)).alias("tract_key"),
                 F.coalesce("income_level_key", F.lit(5)).alias("income_level_key"),
                 "activity_year", "state_code", "msa_md", "lei", "action_taken", "action_taken_desc",
                 "loan_purpose_desc", "loan_product_type", "loan_amount", "is_originated"))
fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .partitionBy("activity_year").saveAsTable("gold.fact_hmda_application")

agg = (fact.join(lv, "income_level_key")
          .groupBy("activity_year", "state_code", "msa_md", "income_level", "income_level_key", "is_lmi")
          .agg(F.count("*").alias("applications"),
               F.sum(F.col("is_originated").cast("int")).alias("originations"),
               F.sum(F.when(F.col("is_originated"), F.col("loan_amount"))).alias("originated_amount"),
               F.sum((F.col("action_taken") == 3).cast("int")).alias("denials")))
agg.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
   .saveAsTable("gold.agg_lending_by_income_level")

for tbl in ["dim_tract", "fact_hmda_application", "agg_lending_by_income_level"]:
    spark.sql(f"OPTIMIZE gold.{tbl} VORDER")
print("Gold rebuilt")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
