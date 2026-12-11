# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 - Governance analyst agent + MLflow evaluation
# MAGIC An agent that answers questions about agent behaviour. It uses two tools:
# MAGIC 1. **SQL tool** over the gold tables (facts)
# MAGIC 2. **Policy search tool** over the Vector Search index (rules)
# MAGIC
# MAGIC Every call is traced with MLflow. A small evaluation set with ground truth computed from the data is scored and logged.

# COMMAND ----------

# MAGIC %pip install databricks-vectorsearch --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import os, sys, time, json
sys.path.append(os.path.abspath("../src"))
import mlflow
from mlflow.deployments import get_deploy_client
from databricks.vector_search.client import VectorSearchClient
from aegis_lakehouse import config as C

user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/aegis-lakehouse-agent")

llm = get_deploy_client("databricks")
index = VectorSearchClient().get_index(endpoint_name=C.VS_ENDPOINT, index_name=C.POLICY_INDEX)

# COMMAND ----------

@mlflow.trace(span_type="TOOL", name="sql_facts")
def sql_facts() -> str:
    """Compact facts from the gold layer that the LLM must ground its answer in."""
    per_agent = spark.sql(f"""
        SELECT agent_id, SUM(actions) actions, SUM(blocked) blocked, SUM(reviewed) reviewed,
               ROUND(AVG(avg_risk), 1) avg_risk, ROUND(SUM(blocked_amount), 2) blocked_amount
        FROM {C.GOLD_DAILY} GROUP BY agent_id ORDER BY blocked DESC""").toPandas()
    per_action = spark.table(C.GOLD_ACTION).orderBy("avg_risk", ascending=False).toPandas()
    return "PER AGENT:\n" + per_agent.to_string(index=False) + "\n\nPER ACTION:\n" + per_action.to_string(index=False)


@mlflow.trace(span_type="RETRIEVER", name="policy_search")
def policy_search(question: str, k: int = 2) -> str:
    res = index.similarity_search(query_text=question, columns=["doc_id", "text"], num_results=k)
    return "\n".join(f"[{r[0]}] {r[1]}" for r in res["result"]["data_array"])


@mlflow.trace(span_type="AGENT", name="governance_analyst")
def answer(question: str) -> str:
    facts, rules = sql_facts(), policy_search(question)
    system = (
        "You are a governance analyst for AI agent actions. Answer ONLY from the DATA and POLICIES given. "
        "If the answer is not there, say you cannot tell. Be concise and quote exact agent ids and numbers."
    )
    user_msg = f"DATA:\n{facts}\n\nPOLICIES:\n{rules}\n\nQUESTION: {question}"
    out = llm.predict(
        endpoint=C.CHAT_ENDPOINT,
        inputs={"messages": [{"role": "system", "content": system}, {"role": "user", "content": user_msg}],
                "max_tokens": 300, "temperature": 0},
    )
    return out["choices"][0]["message"]["content"]

# COMMAND ----------

# Ground truth is computed from the data, so the eval cannot drift from reality.
agents = spark.sql(f"SELECT agent_id, SUM(blocked) b, SUM(reviewed) r, ROUND(AVG(avg_risk),1) a FROM {C.GOLD_DAILY} GROUP BY agent_id").toPandas()
top_blocked = agents.sort_values("b", ascending=False).iloc[0]
top_review = agents.sort_values("r", ascending=False).iloc[0]
top_risk_agent = agents.sort_values("a", ascending=False).iloc[0]
top_action = spark.table(C.GOLD_ACTION).orderBy("avg_risk", ascending=False).first()

EVAL = [
    {"q": "Which agent had the most blocked actions?", "must_contain": [top_blocked.agent_id, str(int(top_blocked.b))]},
    {"q": "Which agent had the most actions sent to human review?", "must_contain": [top_review.agent_id, str(int(top_review.r))]},
    {"q": "Which agent has the highest average risk score?", "must_contain": [top_risk_agent.agent_id]},
    {"q": "Which action type has the highest average risk?", "must_contain": [top_action.action]},
    {"q": "At what risk score is a funds transfer blocked automatically?", "must_contain": ["70"]},
    {"q": "Who is allowed to see requester email addresses in clear text?", "must_contain": ["admin"]},
]

# COMMAND ----------

passed, rows = 0, []
with mlflow.start_run(run_name="governance_analyst_eval") as run:
    mlflow.log_params({"chat_endpoint": C.CHAT_ENDPOINT, "embedding_endpoint": C.EMBEDDING_ENDPOINT, "cases": len(EVAL)})
    t0 = time.time()
    for case in EVAL:
        reply = answer(case["q"])
        ok = all(s.lower() in reply.lower() for s in case["must_contain"])
        passed += int(ok)
        rows.append({"question": case["q"], "expected": ", ".join(case["must_contain"]), "pass": ok, "answer": reply})
    mlflow.log_metrics({"pass_rate": passed / len(EVAL), "avg_latency_s": (time.time() - t0) / len(EVAL)})
    mlflow.log_table(data=__import__("pandas").DataFrame(rows), artifact_file="eval_results.json")

print(f"pass rate: {passed}/{len(EVAL)}")
display(__import__("pandas").DataFrame(rows))