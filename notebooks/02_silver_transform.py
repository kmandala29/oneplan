# Databricks notebook source
# MAGIC %md
# MAGIC # OnePlan → Silver Transformation
# MAGIC Cleans and standardises Bronze tables into typed, queryable Silver tables.
# MAGIC - Cast data types
# MAGIC - Rename columns to snake_case
# MAGIC - Deduplicate
# MAGIC - Add derived columns (e.g. plan status category, overdue flag)

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/oneplan")

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, DoubleType, IntegerType, BooleanType

CATALOG        = "main"
BRONZE_SCHEMA  = "oneplan_bronze"
SILVER_SCHEMA  = "oneplan_silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}")

# COMMAND ----------
# MAGIC %md ### Plans

plans_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.Plans")

plans_silver = (
    plans_bronze
    .dropDuplicates(["PlanId"])
    .select(
        F.col("PlanId").alias("plan_id"),
        F.col("PlanName").alias("plan_name"),
        F.col("PlanType").alias("plan_type"),
        F.col("Status").alias("status"),
        F.col("StartDate").cast(TimestampType()).alias("start_date"),
        F.col("FinishDate").cast(TimestampType()).alias("finish_date"),
        F.col("PercentComplete").cast(DoubleType()).alias("pct_complete"),
        F.col("Budget").cast(DoubleType()).alias("budget"),
        F.col("ActualCost").cast(DoubleType()).alias("actual_cost"),
        F.col("OwnerId").alias("owner_id"),
        F.col("ModifiedDate").cast(TimestampType()).alias("modified_date"),
        F.col("_ingested_at").alias("ingested_at"),
    )
    .withColumn("is_overdue", (F.col("finish_date") < F.current_timestamp()) & (F.col("pct_complete") < 100))
    .withColumn("cost_variance", F.col("budget") - F.col("actual_cost"))
    .withColumn("status_group",
        F.when(F.col("status").isin("Completed", "Closed"), "Done")
         .when(F.col("status").isin("In Progress", "Active"), "Active")
         .when(F.col("status").isin("On Hold", "Deferred"), "Paused")
         .otherwise("Other")
    )
)

plans_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.plans")
print(f"Plans silver: {plans_silver.count()} rows")

# COMMAND ----------
# MAGIC %md ### Resources

resources_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.Resources")

resources_silver = (
    resources_bronze
    .dropDuplicates(["ResourceId"])
    .select(
        F.col("ResourceId").alias("resource_id"),
        F.col("ResourceName").alias("resource_name"),
        F.col("Email").alias("email"),
        F.col("Department").alias("department"),
        F.col("Role").alias("role"),
        F.col("StandardRate").cast(DoubleType()).alias("standard_rate"),
        F.col("MaxUnits").cast(DoubleType()).alias("max_units"),
        F.col("_ingested_at").alias("ingested_at"),
    )
)

resources_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.resources")
print(f"Resources silver: {resources_silver.count()} rows")

# COMMAND ----------
# MAGIC %md ### Resource Bookings

bookings_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.ResourceBookings")

bookings_silver = (
    bookings_bronze
    .dropDuplicates(["BookingId"])
    .select(
        F.col("BookingId").alias("booking_id"),
        F.col("PlanId").alias("plan_id"),
        F.col("ResourceId").alias("resource_id"),
        F.col("BookedHours").cast(DoubleType()).alias("booked_hours"),
        F.col("CommittedHours").cast(DoubleType()).alias("committed_hours"),
        F.col("StartDate").cast(TimestampType()).alias("start_date"),
        F.col("FinishDate").cast(TimestampType()).alias("finish_date"),
        F.col("_ingested_at").alias("ingested_at"),
    )
    .withColumn("utilisation_pct",
        F.when(F.col("booked_hours") > 0,
            (F.col("committed_hours") / F.col("booked_hours") * 100)
        ).otherwise(0)
    )
)

bookings_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.resource_bookings")
print(f"Resource bookings silver: {bookings_silver.count()} rows")

# COMMAND ----------
# MAGIC %md ### Financials

financials_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.Financials")

financials_silver = (
    financials_bronze
    .dropDuplicates(["FinancialId"])
    .select(
        F.col("FinancialId").alias("financial_id"),
        F.col("PlanId").alias("plan_id"),
        F.col("CostCategory").alias("cost_category"),
        F.col("Period").alias("period"),
        F.col("PlannedCost").cast(DoubleType()).alias("planned_cost"),
        F.col("ActualCost").cast(DoubleType()).alias("actual_cost"),
        F.col("ForecastCost").cast(DoubleType()).alias("forecast_cost"),
        F.col("_ingested_at").alias("ingested_at"),
    )
    .withColumn("variance", F.col("planned_cost") - F.col("actual_cost"))
    .withColumn("variance_pct",
        F.when(F.col("planned_cost") != 0,
            F.col("variance") / F.col("planned_cost") * 100
        ).otherwise(None)
    )
)

financials_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.financials")
print(f"Financials silver: {financials_silver.count()} rows")
