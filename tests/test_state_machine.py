"""
Unit tests for request_service state machine.
Run: pytest tests/test_state_machine.py -v
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "request_service"))

import pytest
from state_machine import can_transition, transition, VALID_TRANSITIONS


def make_record(status: str) -> dict:
    return {
        "request_id":  "test-id",
        "service_name": "test-svc",
        "environment":  "dev",
        "version":      "v1.0",
        "requester":    "alice",
        "notes":        "",
        "status":       status,
        "created_at":   "2024-01-01T00:00:00+00:00",
        "updated_at":   "2024-01-01T00:00:00+00:00",
    }


# ── Valid transitions ───────────────────────────────────────────────────────

def test_submitted_to_validating():
    assert can_transition("SUBMITTED", "VALIDATING") is True

def test_validating_to_validation_failed():
    assert can_transition("VALIDATING", "VALIDATION_FAILED") is True

def test_validating_to_pending_approval():
    assert can_transition("VALIDATING", "PENDING_APPROVAL") is True

def test_validating_to_pending_manual_approval():
    assert can_transition("VALIDATING", "PENDING_MANUAL_APPROVAL") is True

def test_pending_manual_approval_to_approved():
    assert can_transition("PENDING_MANUAL_APPROVAL", "APPROVED") is True

def test_pending_manual_approval_to_rejected():
    assert can_transition("PENDING_MANUAL_APPROVAL", "REJECTED") is True

def test_pending_manual_approval_to_cancelled():
    assert can_transition("PENDING_MANUAL_APPROVAL", "CANCELLED") is True

def test_approved_to_deploying():
    assert can_transition("APPROVED", "DEPLOYING") is True

def test_deploying_to_completed():
    assert can_transition("DEPLOYING", "COMPLETED") is True

def test_deploying_to_deployment_failed():
    assert can_transition("DEPLOYING", "DEPLOYMENT_FAILED") is True

def test_submitted_to_cancelled():
    assert can_transition("SUBMITTED", "CANCELLED") is True

def test_approved_to_cancelled():
    assert can_transition("APPROVED", "CANCELLED") is True


# ── Invalid transitions ─────────────────────────────────────────────────────

def test_completed_has_no_transitions():
    assert can_transition("COMPLETED", "APPROVED") is False
    assert can_transition("COMPLETED", "CANCELLED") is False

def test_rejected_is_terminal():
    assert can_transition("REJECTED", "APPROVED") is False
    assert can_transition("REJECTED", "CANCELLED") is False

def test_cancelled_is_terminal():
    assert can_transition("CANCELLED", "SUBMITTED") is False

def test_cannot_skip_validating():
    assert can_transition("SUBMITTED", "APPROVED") is False

def test_cannot_go_backward():
    assert can_transition("APPROVED", "VALIDATING") is False
    assert can_transition("DEPLOYING", "PENDING_APPROVAL") is False

def test_unknown_status_returns_false():
    assert can_transition("NONEXISTENT", "APPROVED") is False


# ── transition() function ───────────────────────────────────────────────────

def test_transition_updates_status():
    rec = make_record("SUBMITTED")
    updated, hist = transition(rec, "VALIDATING")
    assert updated["status"] == "VALIDATING"

def test_transition_updates_updated_at():
    rec = make_record("SUBMITTED")
    original_ts = rec["updated_at"]
    updated, _ = transition(rec, "VALIDATING")
    assert updated["updated_at"] != original_ts

def test_transition_records_history():
    rec = make_record("SUBMITTED")
    _, hist = transition(rec, "VALIDATING", actor="alice", comment="starting validation")
    assert hist["from_status"] == "SUBMITTED"
    assert hist["to_status"]   == "VALIDATING"
    assert hist["actor"]       == "alice"
    assert hist["comment"]     == "starting validation"

def test_transition_does_not_mutate_original():
    rec = make_record("SUBMITTED")
    original_status = rec["status"]
    transition(rec, "VALIDATING")
    assert rec["status"] == original_status  # original unchanged

def test_transition_raises_on_invalid():
    rec = make_record("COMPLETED")
    with pytest.raises(ValueError, match="Invalid transition"):
        transition(rec, "APPROVED")

def test_transition_extra_fields_applied():
    rec = make_record("PENDING_MANUAL_APPROVAL")
    updated, _ = transition(rec, "APPROVED", approver="bob", approval_comment="LGTM")
    assert updated["approver"]         == "bob"
    assert updated["approval_comment"] == "LGTM"
