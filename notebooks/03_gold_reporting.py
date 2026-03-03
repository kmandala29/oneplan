# Databricks notebook source
# MAGIC %md
# MAGIC # OnePlan → Gold Reporting Tables
# MAGIC Business-ready aggregations for dashboards and reporting.
# MAGIC
# MAGIC Tables produced:
# MAGIC - `portfolio_summary`       — cost, schedule & status roll-up per portfolio
# MAGIC - `resource_utilisation`    — utilisation % per resource
# MAGIC - `financial_variance`      — budget vs actual by plan & period
# MAGIC - `overdue_plans`           — all overdue plans with owner details

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/oneplan")

from pyspark.sql import functions as F

CATALOG        = "main"
SILVER_SCHEMA  = "oneplan_silver"
GOLD_SCHEMA    = "oneplan_gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_SCHEMA}")

plans       = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.plans")
resources   = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.resources")
bookings    = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.resource_bookings")
financials  = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.financials")

# COMMAND ----------
# MAGIC %md ### 1. Portfolio Summary

portfolio_summary = (
    plans
    .groupBy("plan_type", "status_group")
    .agg(
        F.count("plan_id").alias("total_plans"),
        F.sum(F.when(F.col("is_overdue"), 1).otherwise(0)).alias("overdue_count"),
        F.round(F.avg("pct_complete"), 1).alias("avg_pct_complete"),
        F.round(F.sum("budget"), 2).alias("total_budget"),
        F.round(F.sum("actual_cost"), 2).alias("total_actual_cost"),
        F.round(F.sum("cost_variance"), 2).alias("total_cost_variance"),
    )
    .withColumn("overdue_pct", F.round(F.col("overdue_count") / F.col("total_plans") * 100, 1))
)

portfolio_summary.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.portfolio_summary")
display(portfolio_summary.orderBy("plan_type"))

# COMMAND ----------
# MAGIC %md ### 2. Resource Utilisation

resource_utilisation = (
    bookings
    .join(resources, "resource_id", "left")
    .groupBy("resource_id", "resource_name", "department", "role")
    .agg(
        F.round(F.sum("booked_hours"), 1).alias("total_booked_hours"),
        F.round(F.sum("committed_hours"), 1).alias("total_committed_hours"),
        F.count("plan_id").alias("active_plans"),
    )
    .withColumn("utilisation_pct",
        F.when(F.col("total_booked_hours") > 0,
            F.round(F.col("total_committed_hours") / F.col("total_booked_hours") * 100, 1)
        ).otherwise(0)
    )
    .withColumn("utilisation_band",
        F.when(F.col("utilisation_pct") > 100, "Over-allocated")
         .when(F.col("utilisation_pct") >= 80, "Fully utilised")
         .when(F.col("utilisation_pct") >= 50, "Partially utilised")
         .otherwise("Under-utilised")
    )
)

resource_utilisation.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.resource_utilisation")
display(resource_utilisation.orderBy(F.desc("utilisation_pct")))

# COMMAND ----------
# MAGIC %md ### 3. Financial Variance by Plan & Period

financial_variance = (
    financials
    .join(plans.select("plan_id", "plan_name", "plan_type", "status_group"), "plan_id", "left")
    .groupBy("plan_id", "plan_name", "plan_type", "status_group", "cost_category", "period")
    .agg(
        F.round(F.sum("planned_cost"), 2).alias("planned_cost"),
        F.round(F.sum("actual_cost"), 2).alias("actual_cost"),
        F.round(F.sum("forecast_cost"), 2).alias("forecast_cost"),
        F.round(F.sum("variance"), 2).alias("variance"),
    )
    .withColumn("variance_flag",
        F.when(F.col("variance") < 0, "Over Budget")
         .when(F.col("variance") == 0, "On Budget")
         .otherwise("Under Budget")
    )
)

financial_variance.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.financial_variance")
display(financial_variance.orderBy("variance"))

# COMMAND ----------
# MAGIC %md ### 4. Overdue Plans

overdue_plans = (
    plans
    .filter(F.col("is_overdue"))
    .join(resources.select(
        F.col("resource_id").alias("owner_id"),
        F.col("resource_name").alias("owner_name"),
        F.col("email").alias("owner_email"),
    ), "owner_id", "left")
    .select(
        "plan_id", "plan_name", "plan_type", "status",
        "start_date", "finish_date", "pct_complete",
        "budget", "actual_cost", "cost_variance",
        "owner_name", "owner_email",
    )
    .withColumn("days_overdue",
        F.datediff(F.current_date(), F.col("finish_date").cast("date"))
    )
    .orderBy(F.desc("days_overdue"))
)

overdue_plans.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.overdue_plans")
display(overdue_plans)

print(f"\nTotal overdue plans: {overdue_plans.count()}")
