# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Bronze ingestion (Delta Lake)
# MAGIC Generates agent action events, loads them with an idempotent `MERGE`, and shows Delta history and time travel.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aegis_lakehouse import config as C
from aegis_lakehouse.events import generate_events

# COMMAND ----------

events = generate_events(n=3000, seed=7)
batch = spark.createDataFrame(events)
batch.createOrReplaceTempView("incoming")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C.BRONZE} (
  event_id STRING, seq BIGINT, event_ts STRING, agent_id STRING, action STRING,
  amount DOUBLE, risk_score BIGINT, decision STRING, requester_email STRING,
  prev_hash STRING, event_hash STRING
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# Idempotent load: re-running this notebook never creates duplicates.
spark.sql(f"""
MERGE INTO {C.BRONZE} t
USING incoming s ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# Apply the Unity Catalog column mask to the personal-data column.
spark.sql(f"ALTER TABLE {C.BRONZE} ALTER COLUMN requester_email SET MASK {C.CATALOG}.{C.SCHEMA}.mask_email")

# COMMAND ----------

print("rows:", spark.table(C.BRONZE).count())
display(spark.sql(f"DESCRIBE HISTORY {C.BRONZE}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

spark.sql("ALTER TABLE workspace.aegis_lakehouse.bronze_agent_events ALTER COLUMN requester_email DROP MASK")

# COMMAND ----------

# Time travel: read the table as it was at version 0.
display(spark.sql(f"SELECT count(*) AS rows_at_v0 FROM {C.BRONZE} VERSION AS OF 0"))