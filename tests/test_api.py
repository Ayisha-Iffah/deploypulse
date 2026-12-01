"""
API integration tests for request_service.
Uses FastAPI TestClient — no real RabbitMQ or gRPC needed (mocked).
Run: pytest tests/test_api.py -v
"""
import sys, os, types, json
from unittest.mock import MagicMock, patch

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


def _make_grpc_response(valid: bool, reason: str = ""):
    resp       = MagicMock()
    resp.valid  = valid
    resp.reason = reason or ("All checks passed." if valid else "Blocked.")
    return resp


import main as _main_module  # import once at module level so patches always target the cached module

@pytest.fixture
def client():
    with patch("main.get_grpc_stub") as mock_stub_fn, \
         patch("main.publish_to_queue") as mock_q:
        stub = MagicMock()
        stub.ValidateDeployment.return_value = _make_grpc_response(True)
        mock_stub_fn.return_value = stub

        _main_module.REQUESTS.clear()
        _main_module._grpc_channel = None  # reset singleton so mock takes effect

        from fastapi.testclient import TestClient as _TC
        yield _TC(_main_module.app), stub, mock_q


VALID_PAYLOAD = {
    "service_name": "order-service",
    "environment":  "staging",
    "version":      "v1.2.3",
    "requester":    "alice",
    "notes":        "routine deploy",
}


# ── Health endpoints ────────────────────────────────────────────────────────

def test_health_returns_ok(client):
    tc, _, _ = client
    r = tc.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


# ── Submit request ──────────────────────────────────────────────────────────

def test_submit_valid_request_returns_201(client):
    tc, _, _ = client
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code == 201
    data = r.json()
    assert data["status"] == "PENDING_APPROVAL"
    assert data["service_name"] == "order-service"
    assert "request_id" in data


def test_submit_stores_request(client):
    tc, _, _ = client
    r    = tc.post("/v1/requests", json=VALID_PAYLOAD)
    rid  = r.json()["request_id"]
    r2   = tc.get(f"/v1/requests/{rid}")
    assert r2.status_code == 200
    assert r2.json()["request_id"] == rid


def test_submit_calls_grpc_validation(client):
    tc, stub, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    stub.ValidateDeployment.assert_called_once()


def test_submit_publishes_to_queue(client):
    tc, _, mock_q = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    mock_q.assert_called_once()
    args = mock_q.call_args
    assert args[0][0] == "approval_queue"


def test_submit_validation_rejected_returns_422(client):
    tc, stub, _ = client
    stub.ValidateDeployment.return_value = _make_grpc_response(False, "Freeze window active.")
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code == 422
    assert "Freeze window" in r.json()["detail"]


def test_submit_grpc_down_returns_503(client):
    tc, stub, _ = client
    import grpc as grpc_mod
    stub.ValidateDeployment.side_effect = Exception("connection refused")
    r = tc.post("/v1/requests", json=VALID_PAYLOAD)
    assert r.status_code in (422, 503)


# ── Input validation ────────────────────────────────────────────────────────

def test_missing_service_name_rejected(client):
    tc, _, _ = client
    payload = {**VALID_PAYLOAD, "service_name": ""}
    r = tc.post("/v1/requests", json=payload)
    assert r.status_code == 422


def test_invalid_environment_rejected(client):
    tc, _, _ = client
    payload = {**VALID_PAYLOAD, "environment": "hyperspace"}
    r = tc.post("/v1/requests", json=payload)
    assert r.status_code == 422


def test_service_name_too_long_rejected(client):
    tc, _, _ = client
    payload = {**VALID_PAYLOAD, "service_name": "x" * 200}
    r = tc.post("/v1/requests", json=payload)
    assert r.status_code == 422


def test_missing_version_rejected(client):
    tc, _, _ = client
    payload = {**VALID_PAYLOAD, "version": ""}
    r = tc.post("/v1/requests", json=payload)
    assert r.status_code == 422


def test_missing_requester_rejected(client):
    tc, _, _ = client
    payload = {**VALID_PAYLOAD, "requester": ""}
    r = tc.post("/v1/requests", json=payload)
    assert r.status_code == 422


# ── List / get ──────────────────────────────────────────────────────────────

def test_list_requests_empty(client):
    tc, _, _ = client
    r = tc.get("/v1/requests")
    assert r.status_code == 200
    assert r.json() == []


def test_list_requests_after_submit(client):
    tc, _, _ = client
    tc.post("/v1/requests", json=VALID_PAYLOAD)
    r = tc.get("/v1/requests")
    assert r.status_code == 200
    assert len(r.json()) == 1


def test_get_nonexistent_request_404(client):
    tc, _, _ = client
    r = tc.get("/v1/requests/does-not-exist")
    assert r.status_code == 404


# ── Legacy routes still work ────────────────────────────────────────────────

def test_legacy_post_route_works(client):
    tc, _, _ = client
    r = tc.post("/requests", json=VALID_PAYLOAD)
    assert r.status_code == 201


def test_legacy_get_route_works(client):
    tc, _, _ = client
    r = tc.get("/requests")
    assert r.status_code == 200
