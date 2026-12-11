from aegis_lakehouse.events import generate_events, verify_chain_python
from aegis_lakehouse import transforms as T


def _df(spark, events):
    return spark.createDataFrame(events)


def test_spark_verification_matches_python_on_clean_data(spark):
    events = generate_events(400)
    v = T.verify_chain(_df(spark, events))
    assert v.filter(~v.chain_ok).count() == 0


def test_spark_detects_same_tampering_as_python(spark):
    events = generate_events(400)
    target = next(e for e in events if e["action"] == "refund_customer")
    target["amount"] = 5.0
    py_broken = set(verify_chain_python(events))
    v = T.verify_chain(_df(spark, events))
    spark_broken = {r.event_id for r in v.filter(~v.chain_ok).select("event_id").collect()}
    assert target["event_id"] in spark_broken
    assert spark_broken == py_broken


def test_first_break_reports_the_tampered_sequence(spark):
    events = generate_events(400)
    target = next(e for e in events if e["agent_id"] == "finance-agent" and e["seq"] == 10)
    target["risk_score"] = 0
    fb = T.first_break_per_agent(T.verify_chain(_df(spark, events))).collect()
    assert [(r.agent_id, r.first_broken_seq) for r in fb] == [("finance-agent", 10)]


def test_silver_dedupes_replayed_events(spark):
    events = generate_events(100)
    silver = T.to_silver(_df(spark, events + events[:20]))
    assert silver.count() == 100
    assert {"event_time", "is_off_hours", "is_blocked"} <= set(silver.columns)


def test_gold_counts_add_up(spark):
    events = generate_events(500)
    silver = T.to_silver(_df(spark, events))
    gold = T.gold_agent_daily_risk(silver)
    assert gold.agg({"actions": "sum"}).collect()[0][0] == 500
    blocked = sum(1 for e in events if e["decision"] == "BLOCK")
    assert gold.agg({"blocked": "sum"}).collect()[0][0] == blocked
