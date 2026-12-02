"""
Unit tests for validation_service business logic.
Run: pytest tests/test_validation.py -v
"""
import sys, os, types

# ── Stub out grpc and generated pb2 so we can test pure business logic ─────
grpc_mod = types.ModuleType("grpc")
sys.modules.setdefault("grpc", grpc_mod)

for mod_name in ("validation_pb2", "validation_pb2_grpc",
                 "grpc_health", "grpc_health.v1",
                 "grpc_health.v1.health_pb2",
                 "grpc_health.v1.health_pb2_grpc"):
    sys.modules.setdefault(mod_name, types.ModuleType(mod_name))

# health module needs HealthServicer class
_health_mod = types.ModuleType("grpc_health.v1.health")
class _HealthServicer:
    def set(self, name, status): pass
_health_mod.HealthServicer = _HealthServicer
sys.modules["grpc_health.v1.health"] = _health_mod

# Stub ValidationResponse so we can inspect return values
class FakeResponse:
    def __init__(self, valid, reason):
        self.valid  = valid
        self.reason = reason

class FakePb2:
    @staticmethod
    def ValidationResponse(valid, reason):
        return FakeResponse(valid, reason)

sys.modules["validation_pb2"] = FakePb2()

# Stub base servicer
class FakeServicer:
    pass

class FakeGrpcPb2Grpc:
    ValidationServiceServicer = FakeServicer

sys.modules["validation_pb2_grpc"] = FakeGrpcPb2Grpc()

# Now we can safely import the real business logic
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "validation_service"))
os.environ.setdefault("FREEZE_WINDOWS", "22-24,0-4")
os.environ.setdefault("CONFLICT_SERVICES", "payment-service")

from server import ValidationServicer  # noqa: E402

import pytest


class FakeRequest:
    def __init__(self, service_name, environment, request_id="test-id", requested_at="2024-01-01T12:00:00Z",
                 prior_stage_approved=False, is_emergency=False):
        self.service_name        = service_name
        self.environment         = environment
        self.request_id          = request_id
        self.requested_at        = requested_at
        self.prior_stage_approved = prior_stage_approved
        self.is_emergency        = is_emergency


@pytest.fixture
def svc():
    return ValidationServicer()


# ── Conflict lock tests ────────────────────────────────────────────────────

def test_conflict_lock_blocked(svc):
    req  = FakeRequest("payment-service", "dev")
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is False
    assert "locked" in resp.reason.lower()


def test_conflict_lock_other_service_allowed(svc):
    req  = FakeRequest("order-service", "dev")
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is True


# ── Freeze window tests ────────────────────────────────────────────────────

def test_non_production_ignores_freeze(svc, monkeypatch):
    """Freeze windows only apply to production."""
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [(0, 24)])  # always frozen
    req  = FakeRequest("my-service", "staging", prior_stage_approved=True)
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is True


def test_production_in_freeze_window_blocked(svc, monkeypatch):
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [(0, 24)])  # always frozen
    req  = FakeRequest("my-service", "production", prior_stage_approved=True)
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is False
    assert "freeze window" in resp.reason.lower()


def test_production_outside_freeze_window_allowed(svc, monkeypatch):
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [])  # no freeze windows
    req  = FakeRequest("my-service", "production", prior_stage_approved=True)
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is True


def test_happy_path_all_checks_pass(svc, monkeypatch):
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [])
    monkeypatch.setattr(server, "CONFLICT_SERVICES", set())
    req  = FakeRequest("user-service", "qa", prior_stage_approved=True)
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is True
    assert "passed" in resp.reason.lower()


def test_conflict_takes_priority_over_freeze(svc, monkeypatch):
    """Conflict lock should be caught regardless of freeze window state."""
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [])
    monkeypatch.setattr(server, "CONFLICT_SERVICES", {"locked-service"})
    req  = FakeRequest("locked-service", "dev")
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is False
    assert "locked" in resp.reason.lower()


# ── Environment edge cases ────────────────────────────────────────────────

def test_environment_case_insensitive_production(svc, monkeypatch):
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [(0, 24)])
    req  = FakeRequest("my-service", "PRODUCTION")
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is False


def test_environment_dev_always_passes(svc, monkeypatch):
    import server
    monkeypatch.setattr(server, "FREEZE_WINDOWS", [(0, 24)])
    monkeypatch.setattr(server, "CONFLICT_SERVICES", set())
    req  = FakeRequest("my-service", "dev")
    resp = svc.ValidateDeployment(req, None)
    assert resp.valid is True
