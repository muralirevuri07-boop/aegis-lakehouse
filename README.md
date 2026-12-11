# Aegis Lakehouse

A governed lakehouse for **AI agent action audit data**, built on Databricks. Agent actions are risk-scored, stored in Delta with a per-agent SHA-256 hash chain, protected by Unity Catalog, searched with Vector Search, and queried by a traced, evaluated governance-analyst agent.

Event schema, risk bands (ALLOW / REVIEW at 40 / BLOCK at 70) and hash-chain idea are modelled on my Aegis action control plane. The data is **synthetic**.

## Architecture

```
synthetic agent events --> bronze (Delta, MERGE, CDF) --> silver (dedupe, typed) --> gold (daily risk, action summary)
                                  |                                                          |
                     UC column mask on email                                         SQL tool  \
                     chain verification (Spark)                                                  >--> governance analyst agent --> MLflow traces + eval
policy docs --> Delta --> Vector Search (Delta Sync, managed embeddings) --> policy tool       /
```

## What each notebook shows

| Notebook | Databricks skills |
|---|---|
| 01 | Unity Catalog schema, volume, SQL UDF column mask |
| 02 | Delta Lake, idempotent `MERGE`, change data feed, `DESCRIBE HISTORY`, time travel |
| 03 | PySpark medallion transforms, table comments, lineage |
| 04 | Window functions, SHA-256 verification at scale, tamper simulation on a copy |
| 05 | Vector Search Delta Sync index with managed embeddings |
| 06 | Agent with SQL + retrieval tools, MLflow tracing, evaluation with ground truth from the data |

Also: Databricks Asset Bundle job (`databricks.yml`) and GitHub Actions CI running 12 tests.

## Run locally (tests only)

```bash
pip install -r requirements-dev.txt
pytest -q          # needs Java 17+
```
The tests check that the **Spark hash verifier agrees with the pure-Python reference** and catches tampering and deleted events.

## Run on Databricks Free Edition

1. Create a free account at databricks.com (Free Edition). Serverless only.
2. Workspace > Create > Git folder > paste your GitHub repo URL.
3. Run notebooks 01 to 06 in order on serverless compute.
4. Check config in `src/aegis_lakehouse/config.py`: catalog name, and the two model endpoint names (see Serving > foundation models).
5. Optional: `databricks bundle deploy -t dev` after setting your workspace host in `databricks.yml`.

Free Edition notes: one Vector Search endpoint with one unit, restricted outbound internet (so the agent uses Databricks-hosted models, not external APIs), and non-commercial use only.

## Limits (be upfront about these)

- Synthetic data, not real agent traffic.
- Single-user Free Edition, so group-based grants are shown as comments and the mask is demonstrated with `is_member('admins')`.
- Hash chains make tampering **detectable**, not impossible.
- The agent eval has 6 cases. It is a harness to extend, not a benchmark.

## Interview talking points

- Why a hash chain in a lakehouse: Delta gives time travel, but an admin can still rewrite history. The chain gives independent tamper evidence.
- Why the eval ground truth is computed from the data: the test cannot drift out of sync with the tables.
- Why masking lives in Unity Catalog: policy is enforced once, for every tool and notebook, instead of in each app.
- What I would add for production: expectations or Lakeflow pipelines for data quality, alerts on chain breaks, service principals, and CI that deploys the bundle.
