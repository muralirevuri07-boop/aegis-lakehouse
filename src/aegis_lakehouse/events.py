"""Synthetic agent-action events with a per-agent SHA-256 hash chain.

The schema and the risk/decision logic are modelled on the Aegis action control plane.
The hash recipe here is mirrored in transforms.py (Spark) so the chain can be verified at scale.
"""
from __future__ import annotations

import hashlib
import random
import uuid
from datetime import datetime, timedelta, timezone

GENESIS = "GENESIS"

AGENTS = ["support-bot", "finance-agent", "devops-agent", "hr-agent"]

# action -> (base risk, usually carries an amount)
ACTIONS = {
    "read_ticket": (5, False),
    "post_slack": (10, False),
    "send_email": (30, False),
    "merge_pr": (40, False),
    "update_deal_stage": (35, False),
    "delete_record": (65, False),
    "refund_customer": (45, True),
    "transfer_funds": (60, True),
}

BLOCK_AT = 70
REVIEW_AT = 40

HASH_FIELDS = ["prev_hash", "event_id", "event_ts", "agent_id", "action", "amount", "risk_score", "decision"]


def risk_score(action: str, amount: float, hour: int) -> int:
    """Deterministic 0-100 risk score: base action risk + amount factor + off-hours uplift."""
    base, _ = ACTIONS[action]
    amount_pts = min(30, int(amount // 1000) * 5)
    off_hours_pts = 10 if (hour < 7 or hour >= 20) else 0
    return min(100, base + amount_pts + off_hours_pts)


def decide(score: int) -> str:
    if score >= BLOCK_AT:
        return "BLOCK"
    if score >= REVIEW_AT:
        return "REVIEW"
    return "ALLOW"


def canonical(prev_hash: str, e: dict) -> str:
    """The exact string that is hashed. Spark builds the same string with concat_ws('|', ...)."""
    return "|".join(
        [
            prev_hash,
            e["event_id"],
            e["event_ts"],
            e["agent_id"],
            e["action"],
            f"{float(e['amount']):.2f}",
            str(int(e["risk_score"])),
            e["decision"],
        ]
    )


def compute_hash(prev_hash: str, e: dict) -> str:
    return hashlib.sha256(canonical(prev_hash, e).encode("utf-8")).hexdigest()


def generate_events(n: int = 2000, seed: int = 7, start: datetime | None = None) -> list[dict]:
    """Generate n events spread across AGENTS, each agent with its own hash chain."""
    rng = random.Random(seed)
    start = start or datetime(2026, 11, 1, tzinfo=timezone.utc)
    last_hash = {a: GENESIS for a in AGENTS}
    seq = {a: 0 for a in AGENTS}
    events: list[dict] = []
    ts = start
    for i in range(n):
        ts += timedelta(seconds=rng.randint(20, 900))
        agent = rng.choice(AGENTS)
        action = rng.choice(list(ACTIONS))
        _, has_amount = ACTIONS[action]
        amount = round(rng.uniform(20, 9000), 2) if has_amount else 0.0
        score = risk_score(action, amount, ts.hour)
        seq[agent] += 1
        e = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "seq": seq[agent],
            "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "agent_id": agent,
            "action": action,
            "amount": amount,
            "risk_score": score,
            "decision": decide(score),
            "requester_email": f"user{rng.randint(1, 60)}@example-corp.com",
        }
        e["prev_hash"] = last_hash[agent]
        e["event_hash"] = compute_hash(e["prev_hash"], e)
        last_hash[agent] = e["event_hash"]
        events.append(e)
    return events


def verify_chain_python(events: list[dict]) -> list[str]:
    """Reference verifier (pure Python). Returns the event_ids where the chain breaks."""
    by_agent: dict[str, list[dict]] = {}
    for e in events:
        by_agent.setdefault(e["agent_id"], []).append(e)
    broken: list[str] = []
    for rows in by_agent.values():
        rows.sort(key=lambda r: r["seq"])
        prev = GENESIS
        for r in rows:
            if r["prev_hash"] != prev or compute_hash(r["prev_hash"], r) != r["event_hash"]:
                broken.append(r["event_id"])
            prev = r["event_hash"]
    return broken
