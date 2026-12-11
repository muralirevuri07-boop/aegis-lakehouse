# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Tamper-evidence at scale
# MAGIC Recomputes every SHA-256 hash in Spark, then simulates an attacker editing one row and shows the verifier catching it.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aegis_lakehouse import config as C
from aegis_lakehouse import transforms as T

# COMMAND ----------

clean = T.verify_chain(spark.table(C.BRONZE))
print("broken rows on clean data:", clean.filter(~clean.chain_ok).count())

# COMMAND ----------

# Simulate tampering on a copy (never on the real table).
TAMPER = f"{C.CATALOG}.{C.SCHEMA}.bronze_tampered_demo"
spark.sql(f"CREATE OR REPLACE TABLE {TAMPER} AS SELECT * FROM {C.BRONZE}")
spark.sql(f"""
UPDATE {TAMPER} SET amount = 1.0
WHERE event_id = (SELECT event_id FROM {TAMPER} WHERE action = 'transfer_funds' AND amount > 5000 LIMIT 1)
""")

# COMMAND ----------

v = T.verify_chain(spark.table(TAMPER))
print("broken rows after tampering:", v.filter(~v.chain_ok).count())
display(T.first_break_per_agent(v))

# COMMAND ----------

# Persist the verification result as a governed table (an audit artefact in itself).
v.filter(~v.chain_ok).select("agent_id", "seq", "event_id", "hash_ok", "link_ok") \
 .write.mode("overwrite").saveAsTable(f"{C.CATALOG}.{C.SCHEMA}.chain_verification_findings")