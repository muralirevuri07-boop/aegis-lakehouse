CATALOG = "workspace"          # Free Edition default catalog; change if yours differs
SCHEMA = "aegis_lakehouse"
VOLUME = "policies"

BRONZE = f"{CATALOG}.{SCHEMA}.bronze_agent_events"
SILVER = f"{CATALOG}.{SCHEMA}.silver_agent_events"
GOLD_DAILY = f"{CATALOG}.{SCHEMA}.gold_agent_daily_risk"
GOLD_ACTION = f"{CATALOG}.{SCHEMA}.gold_action_summary"
POLICY_TABLE = f"{CATALOG}.{SCHEMA}.policy_docs"
POLICY_INDEX = f"{CATALOG}.{SCHEMA}.policy_docs_index"
VS_ENDPOINT = "aegis_vs_endpoint"

# Check Serving > "Foundation models" in your workspace and edit these two if names differ.
EMBEDDING_ENDPOINT = "databricks-gte-large-en"
CHAT_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
