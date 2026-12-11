# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Silver and gold layers (PySpark)
# MAGIC Cleans and types the events, then builds the analytics tables the agent will query.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aegis_lakehouse import config as C
from aegis_lakehouse import transforms as T

# COMMAND ----------

bronze = spark.table(C.BRONZE)
silver = T.to_silver(bronze)
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.SILVER)

gold_daily = T.gold_agent_daily_risk(spark.table(C.SILVER))
gold_daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.GOLD_DAILY)

gold_action = T.gold_action_summary(spark.table(C.SILVER))
gold_action.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.GOLD_ACTION)

# COMMAND ----------

spark.sql(f"COMMENT ON TABLE {C.GOLD_DAILY} IS 'Daily per-agent risk and decision counts. Source: silver_agent_events.'")
spark.sql(f"COMMENT ON TABLE {C.GOLD_ACTION} IS 'Per-action decision counts and average risk.'")
display(spark.table(C.GOLD_ACTION).orderBy("avg_risk", ascending=False))

# COMMAND ----------

# Lineage: open Catalog Explorer > gold_agent_daily_risk > Lineage to see bronze -> silver -> gold.