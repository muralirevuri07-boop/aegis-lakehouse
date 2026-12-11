# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 - Policy search (Databricks Vector Search)
# MAGIC Loads the policy documents into a Delta table, then builds a Delta Sync vector index with a managed embedding model.
# MAGIC Free Edition allows one endpoint with one unit, so this notebook creates the endpoint only if it is missing.

# COMMAND ----------

# MAGIC %pip install databricks-vectorsearch --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import os, sys, time
sys.path.append(os.path.abspath("../src"))
from aegis_lakehouse import config as C

# COMMAND ----------

# Load policy markdown files into a Delta table (CDF is required for Delta Sync indexes).
policy_dir = os.path.abspath("../data/policies")
rows = []
for name in sorted(os.listdir(policy_dir)):
    with open(os.path.join(policy_dir, name), encoding="utf-8") as f:
        rows.append((name.replace(".md", ""), name, f.read()))

df = spark.createDataFrame(rows, "doc_id STRING, source STRING, text STRING")
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.POLICY_TABLE)
spark.sql(f"ALTER TABLE {C.POLICY_TABLE} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
print("policy docs:", df.count())

# COMMAND ----------

from databricks.vector_search.client import VectorSearchClient

vsc = VectorSearchClient()
existing = [e["name"] for e in vsc.list_endpoints().get("endpoints", [])]
if C.VS_ENDPOINT not in existing:
    vsc.create_endpoint(name=C.VS_ENDPOINT, endpoint_type="STANDARD")

# Wait for the endpoint to be ready (a few minutes the first time).
for _ in range(60):
    state = vsc.get_endpoint(C.VS_ENDPOINT).get("endpoint_status", {}).get("state")
    print("endpoint:", state)
    if state == "ONLINE":
        break
    time.sleep(30)

# COMMAND ----------

try:
    index = vsc.get_index(endpoint_name=C.VS_ENDPOINT, index_name=C.POLICY_INDEX)
except Exception:
    index = vsc.create_delta_sync_index(
        endpoint_name=C.VS_ENDPOINT,
        index_name=C.POLICY_INDEX,
        source_table_name=C.POLICY_TABLE,
        pipeline_type="TRIGGERED",
        primary_key="doc_id",
        embedding_source_column="text",
        embedding_model_endpoint_name=C.EMBEDDING_ENDPOINT,
    )

# COMMAND ----------

# Wait until the first sync finishes, then test retrieval.
for _ in range(60):
    if index.describe().get("status", {}).get("ready"):
        break
    time.sleep(20)

res = index.similarity_search(
    query_text="When is a funds transfer blocked?",
    columns=["doc_id", "text"],
    num_results=2,
)
for row in res["result"]["data_array"]:
    print(row[0], "->", row[1][:90], "...")