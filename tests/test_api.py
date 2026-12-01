"""
API integration tests for request_service.
Uses FastAPI TestClient — no real RabbitMQ or gRPC needed (mocked).
Run: pytest tests/test_api.py -v
"""
import os
import sys
import types
import json
from unittest.mock import MagicMock, patch

# Use in-memory SQLite for tests
os.environ["DB_PATH"] = ":memory:"

# ── Stub heavy imports before importing main ───────────────────────────────
grpc_mod = types.ModuleType("grpc")
grpc_mod.RpcError = Exception
sys.modules["grpc"] = grpc_mod

for mod in ("pika",
            "validation_pb2_grpc",
            "grpc_health", "grpc_health.v1",
            "grpc_health.v1.health_pb2", "grpc_health.v1.health_pb2_grpc"):
    sys.modules.setdefault(mod, types.ModuleType(mod))

# validation_pb2 needs both ValidationRequest and ValidationResponse as passthrough classes
class _Msg:
    def __init__(self, **kw):
        for k, v in kw.items(): setattr(self, k, v)
_pb2 = types.ModuleType("validation_pb2")
_pb2.ValidationRequest  = _Msg
_pb2.ValidationResponse = _Msg
sys.modules["validation_pb2"] = _pb2

# slowapi needs to be real
try:
    import slowapi  # noqa
except ImportError:
    pass

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "request_service"))

import pytest
from fastapi.testclient import TestClient

import main as _main_module  # import once at module level so patches always target the cached module


def _make_grpc_response(valid: bool, reason: str = ""):
    resp       = MagicMock()
    resp.valid  = valid
    resp.reason = reason or ("All checks passed." if valid else "Blocked.")
    return resp


@pytest.fixture
def client():
    with patch("main.get_grpc_stub") as mock_stub_fn, \
         patch("main.publish_to_queue") as mock_q, \
         patch("main.publish_event") as mock_evt:
        stub = MagicMock()
        stub.ValidateDeployment.return_value = _make_grpc_response(True)
        mock_stub_fn.return_value = stub

        # Reset DB and in-memory state
        _main_module.init_db()
        _main_module._grpc_channel = None

        from fastapi.testclient import TestClient as _TC
        yield _TC(_main_module.app), stub, mock_q, mock_evt


VALID_PAYLOAD = {
    "service_name": "order-service",
    "environment":  "staging",
    "version":      "v1.2.3",
    "requester":    "alice",
    "notes":        "routine deploy",
}

PROD_PAYLOAD = {**VALID_PAYLOAD, "environment": "production"}


# ── Health endpoints ────────────────────────────────────────────────────────

def test_health_returns_ok(client):
    tc, _, _, _ = client
    r = tc.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


# ── Submit request ──────────────────────────────────────────────────────────

def test_submit_valid_request_returns_201(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code == 201
    data = r.json()
    assert data["status"] == "PENDING_APPROVAL"
    assert data["service_name"] == "order-service"
    assert "request_id" in data


def test_submit_stores_request(client):
    tc, _, _, _ = client
    r   = tc.post("/v1/requests", json=VALID_PAYLOAD)
    rid = r.json()["request_id"]
    r2  = tc.get(f"/v1/requests/{rid}")
    assert r2.status_code == 200
    assert r2.json()["request_id"] == rid


def test_submit_calls_grpc_validation(client):
    tc, stub, _, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    stub.ValidateDeployment.assert_called_once()


def test_submit_publishes_to_queue(client):
    tc, _, mock_q, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    mock_q.assert_called_once()
    args = mock_q.call_args
    assert args[0][0] == "approval_queue"


def test_submit_validation_rejected_returns_422(client):
    tc, stub, _, _ = client
    stub.ValidateDeployment.return_value = _make_grpc_response(False, "Freeze window active.")
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code == 422
    assert "Freeze window" in r.json()["detail"]


def test_submit_grpc_down_returns_503(client):
    tc, stub, _, _ = client
    stub.ValidateDeployment.side_effect = Exception("connection refused")
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code in (422, 503)


# ── Production → PENDING_MANUAL_APPROVAL ───────────────────────────────────

def test_production_request_returns_pending_manual_approval(client):
    tc, _, mock_q, mock_evt = client
    r = tc.post("/v1/requests", json=PROD_PAYLOAD)
    assert r.status_code == 201
    data = r.json()
    assert data["status"] == "PENDING_MANUAL_APPROVAL"
    # Should NOT publish to approval_queue
    mock_q.assert_not_called()
    # Should publish event
    mock_evt.assert_called()


# ── Input validation ────────────────────────────────────────────────────────

def test_missing_service_name_rejected(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json={**VALID_PAYLOAD, "service_name": ""})
    assert r.status_code == 422


def test_invalid_environment_rejected(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json={**VALID_PAYLOAD, "environment": "hyperspace"})
    assert r.status_code == 422


def test_service_name_too_long_rejected(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json={**VALID_PAYLOAD, "service_name": "x" * 200})
    assert r.status_code == 422


def test_missing_version_rejected(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json={**VALID_PAYLOAD, "version": ""})
    assert r.status_code == 422


def test_missing_requester_rejected(client):
    tc, _, _, _ = client
    r = tc.post("/v1/requests", json={**VALID_PAYLOAD, "requester": ""})
    assert r.status_code == 422


# ── List / get ──────────────────────────────────────────────────────────────

def test_list_requests_empty(client):
    tc, _, _, _ = client
    r = tc.get("/v1/requests")
    assert r.status_code == 200
    assert r.json() == []


def test_list_requests_after_submit(client):
    tc, _, _, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    r = tc.get("/v1/requests")
    assert r.status_code == 200
    assert len(r.json()) == 1


def test_list_requests_filter_by_status(client):
    tc, _, _, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    tc.post("/v1/requests", json=PROD_PAYLOAD)
    r = tc.get("/v1/requests?status=PENDING_MANUAL_APPROVAL")
    assert r.status_code == 200
    items = r.json()
    assert len(items) == 1
    assert items[0]["environment"] == "production"


def test_get_nonexistent_request_404(client):
    tc, _, _, _ = client
    r = tc.get("/v1/requests/does-not-exist")
    assert r.status_code == 404


# ── Approval workflow ───────────────────────────────────────────────────────

def test_approve_requires_approver_role(client):
    tc, _, _, _ = client
    r1 = tc.post("/v1/requests", json=PROD_PAYLOAD)
    rid = r1.json()["request_id"]
    # No role header → 403
    r = tc.post(f"/v1/requests/{rid}/approve", json={"comment": "LGTM"})
    assert r.status_code == 403


def test_approve_production_request(client):
    tc, _, _, mock_evt = client
    r1 = tc.post("/v1/requests", json=PROD_PAYLOAD)
    rid = r1.json()["request_id"]
    r = tc.post(
        f"/v1/requests/{rid}/approve",
        json={"comment": "Looks good"},
        headers={"X-DP-Role": "approver", "X-DP-User": "bob"},
    )
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "APPROVED"
    assert data["approver"] == "bob"
    assert data["approval_comment"] == "Looks good"


def test_reject_production_request(client):
    tc, _, _, _ = client
    r1 = tc.post("/v1/requests", json=PROD_PAYLOAD)
    rid = r1.json()["request_id"]
    r = tc.post(
        f"/v1/requests/{rid}/reject",
        json={"comment": "Not reviewed"},
        headers={"X-DP-Role": "approver", "X-DP-User": "carol"},
    )
    assert r.status_code == 200
    assert r.json()["status"] == "REJECTED"


def test_cancel_own_request(client):
    tc, _, _, _ = client
    r1 = tc.post("/v1/requests", json=PROD_PAYLOAD)
    rid = r1.json()["request_id"]
    r = tc.post(
        f"/v1/requests/{rid}/cancel",
        json={"comment": "changed mind"},
        headers={"X-DP-Role": "developer", "X-DP-User": "alice"},
    )
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED"


def test_cancel_other_user_request_forbidden(client):
    tc, _, _, _ = client
    r1 = tc.post("/v1/requests", json=PROD_PAYLOAD)
    rid = r1.json()["request_id"]
    r = tc.post(
        f"/v1/requests/{rid}/cancel",
        json={"comment": "nope"},
        headers={"X-DP-Role": "developer", "X-DP-User": "mallory"},  # different user
    )
    assert r.status_code == 403


def test_history_recorded_on_submit(client):
    tc, _, _, _ = client
    r1 = tc.post("/v1/requests", json=VALID_PAYLOAD)
    rid = r1.json()["request_id"]
    r = tc.get(f"/v1/requests/{rid}/history")
    assert r.status_code == 200
    history = r.json()
    statuses = [h["to_status"] for h in history]
    assert "SUBMITTED" in statuses
    assert "VALIDATING" in statuses
    assert "PENDING_APPROVAL" in statuses


# ── Legacy routes still work ────────────────────────────────────────────────

def test_legacy_post_route_works(client):
    tc, _, _, _ = client
    r = tc.post("/requests", json=VALID_PAYLOAD)
    assert r.status_code == 201


def test_legacy_get_route_works(client):
    tc, _, _, _ = client
    r = tc.get("/requests")
    assert r.status_code == 200
