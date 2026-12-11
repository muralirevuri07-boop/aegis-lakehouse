from aegis_lakehouse.events import (
    GENESIS, compute_hash, decide, generate_events, risk_score, verify_chain_python,
)


def test_generation_is_deterministic():
    assert generate_events(50, seed=1) == generate_events(50, seed=1)


def test_chain_is_valid_on_clean_data():
    assert verify_chain_python(generate_events(300)) == []


def test_first_event_per_agent_links_to_genesis():
    firsts = [e for e in generate_events(200) if e["seq"] == 1]
    assert firsts and all(e["prev_hash"] == GENESIS for e in firsts)


def test_tampering_amount_is_detected():
    events = generate_events(300)
    target = next(e for e in events if e["action"] == "transfer_funds")
    target["amount"] = 1.0
    assert target["event_id"] in verify_chain_python(events)


def test_deleting_an_event_breaks_the_link():
    events = generate_events(300)
    victim = next(e for e in events if e["agent_id"] == "hr-agent" and e["seq"] == 3)
    events.remove(victim)
    assert verify_chain_python(events)  # the next event no longer links


def test_risk_and_decision_bands():
    assert decide(risk_score("read_ticket", 0, 12)) == "ALLOW"
    assert decide(risk_score("transfer_funds", 9000, 3)) == "BLOCK"
    assert risk_score("transfer_funds", 0, 3) == risk_score("transfer_funds", 0, 12) + 10


def test_hash_changes_with_any_field():
    e = generate_events(1)[0]
    base = compute_hash(e["prev_hash"], e)
    e2 = dict(e, decision="ALLOW" if e["decision"] != "ALLOW" else "BLOCK")
    assert compute_hash(e["prev_hash"], e2) != base
