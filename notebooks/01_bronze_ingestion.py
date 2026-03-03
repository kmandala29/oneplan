# Databricks notebook source
# MAGIC %md
# MAGIC # OnePlan → Bronze Ingestion
# MAGIC Extracts all configured OnePlan tables via OData and lands raw data into Bronze Delta tables.
# MAGIC
# MAGIC **Parameters (Databricks Widgets):**
# MAGIC - `mode`        : `full` or `incremental`
# MAGIC - `tables`      : comma-separated table names, or `all`
# MAGIC - `secret_scope`: Databricks secret scope holding the OnePlan API key

# COMMAND ----------

dbutils.widgets.dropdown("mode", "incremental", ["full", "incremental"])
dbutils.widgets.text("tables", "all")
dbutils.widgets.text("secret_scope", "oneplan")

# COMMAND ----------

import sys, os
sys.path.insert(0, "/Workspace/Repos/oneplan")   # adjust to your Repo path

from oneplan_ingestion import OnePlanPipeline

mode         = dbutils.widgets.get("mode")
tables_raw   = dbutils.widgets.get("tables")
secret_scope = dbutils.widgets.get("secret_scope")

table_names = None if tables_raw.strip().lower() == "all" else [t.strip() for t in tables_raw.split(",")]

# COMMAND ----------

pipeline = OnePlanPipeline(
    config_path="/Workspace/Repos/oneplan/config.yaml",
    spark=spark,
    secret_scope=secret_scope,
)

if mode == "full":
    results = pipeline.run_full(table_names)
else:
    results = pipeline.run_incremental(table_names)

# COMMAND ----------

# MAGIC %md ## Run Results

import pandas as pd
summary = pd.DataFrame(results).T.reset_index().rename(columns={"index": "table"})
display(summary)

# COMMAND ----------

# Surface failures so the job shows as failed if any table errored
failed = [k for k, v in results.items() if "failed" in str(v.get("status", ""))]
if failed:
    raise Exception(f"The following tables failed to ingest: {failed}")
