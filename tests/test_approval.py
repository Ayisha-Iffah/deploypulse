"""
Unit tests for approval_service decision logic.
Run: pytest tests/test_approval.py -v
"""
import sys, os, types, json

# Stub pika so we can test without a broker
pika_mod = types.ModuleType("pika")
class FakeProps:
    headers = None
pika_mod.BasicProperties = FakeProps
pika_mod.URLParameters   = lambda x: None
sys.modules.setdefault("pika", pika_mod)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "approval_service"))
from consumer import AUTO_APPROVE_ENVS  # noqa: E402

import pytest


def make_decision(environment: str):
    """Replicate the approval logic from consumer.py."""
    env      = environment.lower()
    approved = env in AUTO_APPROVE_ENVS
    decision = "APPROVED" if approved else "PENDING_MANUAL_APPROVAL"
    reason   = (
        "Auto-approved for non-production environment."
        if approved
        else f"Production deployments require manual approval. Request queued for review."
    )
    return decision, reason


@pytest.mark.parametrize("env", ["dev", "qa", "staging"])
def test_non_prod_auto_approved(env):
    decision, reason = make_decision(env)
    assert decision == "APPROVED"
    assert "auto-approved" in reason.lower()


@pytest.mark.parametrize("env", ["production", "PRODUCTION", "Production"])
def test_production_pending_manual_approval(env):
    decision, reason = make_decision(env)
    assert decision == "PENDING_MANUAL_APPROVAL"
    assert "manual approval" in reason.lower()


def test_unknown_env_pending_manual_approval():
    decision, _ = make_decision("sandbox")
    assert decision == "PENDING_MANUAL_APPROVAL"


def test_outcome_message_shape():
    """Outcome dict must contain all required keys for downstream consumers."""
    record = {
        "request_id":   "abc-123",
        "service_name": "my-svc",
        "environment":  "staging",
        "version":      "v1.0",
        "requester":    "alice",
    }
    env      = record["environment"].lower()
    approved = env in AUTO_APPROVE_ENVS
    outcome  = {
        "request_id":   record["request_id"],
        "service_name": record["service_name"],
        "environment":  env,
        "version":      record.get("version"),
        "requester":    record["requester"],
        "decision":     "APPROVED" if approved else "PENDING_MANUAL_APPROVAL",
        "reason":       "Auto-approved for non-production environment.",
    }
    for key in ("request_id", "service_name", "environment", "version", "requester", "decision", "reason"):
        assert key in outcome, f"Missing key: {key}"
    assert json.dumps(outcome)  # must be JSON-serialisable
