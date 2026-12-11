# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Unity Catalog setup
# MAGIC Creates the schema and a volume, then a column mask so personal data is protected **in the platform**, not in app code.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aegis_lakehouse import config as C

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C.CATALOG}.{C.SCHEMA} COMMENT 'Governed audit data for AI agent actions'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {C.CATALOG}.{C.SCHEMA}.{C.VOLUME}")
print("schema + volume ready")

# COMMAND ----------

# Column mask: only members of `admins` see the requester's email in clear text.
spark.sql(f"""
CREATE OR REPLACE FUNCTION {C.CATALOG}.{C.SCHEMA}.mask_email(email STRING)
RETURNS STRING
RETURN CASE WHEN is_member('admins') THEN email
            ELSE concat('***@', substring_index(email, '@', -1)) END
""")

# COMMAND ----------

# MAGIC %md
# MAGIC In a real multi-team workspace you would also grant access by group. Example (kept as a comment because Free Edition has a single user):
# MAGIC ```sql
# MAGIC GRANT USE SCHEMA ON SCHEMA workspace.aegis_lakehouse TO `analysts`;
# MAGIC GRANT SELECT ON TABLE workspace.aegis_lakehouse.silver_agent_events TO `analysts`;
# MAGIC ```