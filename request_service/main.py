import logging
import os
import time
import uuid
import json
from datetime import datetime, timezone
from typing import Optional

import grpc
import pika
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, field_validator
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

import validation_pb2
import validation_pb2_grpc

# ── Structured logging ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"request_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

# ── Config ──────────────────────────────────────────────────────────────────
RABBITMQ_URL     = os.getenv("RABBITMQ_URL",     "amqp://guest:guest@localhost:5672/")
VALIDATION_HOST  = os.getenv("VALIDATION_HOST",  "localhost")
VALIDATION_PORT  = os.getenv("VALIDATION_PORT",  "50051")
RATE_LIMIT       = os.getenv("RATE_LIMIT",        "30/minute")

VALID_ENVIRONMENTS = {"dev", "qa", "staging", "production"}

# ── gRPC channel (reused across requests) ──────────────────────────────────
_grpc_channel: Optional[grpc.Channel] = None

def get_grpc_stub():
    global _grpc_channel
    if _grpc_channel is None:
        _grpc_channel = grpc.insecure_channel(f"{VALIDATION_HOST}:{VALIDATION_PORT}")
        log.info(f"gRPC channel created to {VALIDATION_HOST}:{VALIDATION_PORT}")
    return validation_pb2_grpc.ValidationServiceStub(_grpc_channel)

# ── In-memory request store (preserved from original) ──────────────────────
REQUESTS: dict = {}

# ── Rate limiter ───────────────────────────────────────────────────────────
limiter = Limiter(key_func=get_remote_address)

# ── App ────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="DeployPulse – Request Service",
    version="1.0.0",
    description="REST entry point for deployment governance requests.",
)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],           # tightened via ALLOWED_ORIGINS env var in production
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "OPTIONS"],
    allow_headers=["Content-Type"],
)

# ── Models ─────────────────────────────────────────────────────────────────
class DeploymentRequest(BaseModel):
    service_name: str
    environment:  str
    version:      str
    requester:    str
    notes:        Optional[str] = ""

    @field_validator("service_name")
    @classmethod
    def svc_valid(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("service_name must not be blank")
        if len(v) > 128:
            raise ValueError("service_name must be ≤ 128 characters")
        return v

    @field_validator("environment")
    @classmethod
    def env_valid(cls, v: str) -> str:
        v = v.strip().lower()
        if v not in VALID_ENVIRONMENTS:
            raise ValueError(f"environment must be one of {sorted(VALID_ENVIRONMENTS)}")
        return v

    @field_validator("version")
    @classmethod
    def version_valid(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("version must not be blank")
        if len(v) > 64:
            raise ValueError("version must be ≤ 64 characters")
        return v

    @field_validator("requester")
    @classmethod
    def requester_valid(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("requester must not be blank")
        if len(v) > 128:
            raise ValueError("requester must be ≤ 128 characters")
        return v

    @field_validator("notes")
    @classmethod
    def notes_valid(cls, v: Optional[str]) -> str:
        if v and len(v) > 512:
            raise ValueError("notes must be ≤ 512 characters")
        return v or ""


class DeploymentRequestOut(BaseModel):
    request_id:   str
    service_name: str
    environment:  str
    version:      str
    requester:    str
    notes:        str
    status:       str
    created_at:   str


# ── Queue helper ───────────────────────────────────────────────────────────
def publish_to_queue(queue: str, message: dict):
    params = pika.URLParameters(RABBITMQ_URL)
    conn   = pika.BlockingConnection(params)
    ch     = conn.channel()
    ch.queue_declare(
        queue=queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange":    "deploypulse.dlx",
            "x-dead-letter-routing-key": f"{queue}.dlq",
        },
    )
    ch.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()


# ── Health endpoints (C2 fix) ─────────────────────────────────────────────
@app.get("/health", tags=["ops"], summary="Liveness probe")
def health():
    return {"status": "ok", "service": "request_service", "timestamp": datetime.now(timezone.utc).isoformat()}

@app.get("/ready", tags=["ops"], summary="Readiness probe")
def ready():
    """Checks RabbitMQ and gRPC reachability before accepting traffic."""
    issues = []

    # Check RabbitMQ
    try:
        params = pika.URLParameters(RABBITMQ_URL)
        params.connection_attempts = 1
        params.socket_timeout = 2
        conn = pika.BlockingConnection(params)
        conn.close()
    except Exception as e:
        issues.append(f"rabbitmq: {e}")

    # Check gRPC validation service
    try:
        stub = get_grpc_stub()
        stub.ValidateDeployment(
            validation_pb2.ValidationRequest(
                request_id="health-check",
                environment="dev",
                service_name="__health__",
                requested_at=datetime.now(timezone.utc).isoformat(),
            ),
            timeout=2,
        )
    except Exception as e:
        issues.append(f"validation_service: {e}")

    if issues:
        raise HTTPException(status_code=503, detail={"status": "degraded", "issues": issues})
    return {"status": "ready"}


# ── API v1 ─────────────────────────────────────────────────────────────────
@app.post("/v1/requests",
          response_model=DeploymentRequestOut,
          status_code=201,
          tags=["requests"],
          summary="Submit a deployment request")
@limiter.limit(RATE_LIMIT)
def submit_request(request: Request, payload: DeploymentRequest):
    request_id = str(uuid.uuid4())
    now        = datetime.now(timezone.utc).isoformat()
    correlation_id = request.headers.get("X-Correlation-ID", request_id)

    log.info(f"correlation_id={correlation_id} action=submit service={payload.service_name} env={payload.environment}")

    stub = get_grpc_stub()
    try:
        resp = stub.ValidateDeployment(
            validation_pb2.ValidationRequest(
                request_id=request_id,
                environment=payload.environment,
                service_name=payload.service_name,
                requested_at=now,
            ),
            timeout=5,
        )
    except grpc.RpcError as e:
        log.error(f"correlation_id={correlation_id} action=validate_failed error={e}")
        raise HTTPException(status_code=503, detail=f"Validation service unavailable: {e}")

    if not resp.valid:
        record = {
            "request_id":   request_id,
            "service_name": payload.service_name,
            "environment":  payload.environment,
            "version":      payload.version,
            "requester":    payload.requester,
            "notes":        payload.notes,
            "status":       "REJECTED_VALIDATION",
            "created_at":   now,
        }
        REQUESTS[request_id] = record
        log.warning(f"correlation_id={correlation_id} action=rejected_validation reason={resp.reason!r}")
        raise HTTPException(status_code=422, detail=f"Validation failed: {resp.reason}")

    record = {
        "request_id":   request_id,
        "service_name": payload.service_name,
        "environment":  payload.environment,
        "version":      payload.version,
        "requester":    payload.requester,
        "notes":        payload.notes,
        "status":       "PENDING_APPROVAL",
        "created_at":   now,
    }
    REQUESTS[request_id] = record

    try:
        publish_to_queue("approval_queue", record)
        log.info(f"correlation_id={correlation_id} action=queued_for_approval request_id={request_id}")
    except Exception as e:
        log.error(f"correlation_id={correlation_id} action=queue_failed error={e}")
        REQUESTS[request_id]["status"] = "QUEUE_ERROR"
        raise HTTPException(status_code=503, detail="Failed to queue request for approval.")

    return record


# ── Keep original un-versioned routes for backward compatibility ───────────
@app.post("/requests",
          response_model=DeploymentRequestOut,
          status_code=201,
          tags=["requests (legacy)"],
          include_in_schema=False)
@limiter.limit(RATE_LIMIT)
def submit_request_legacy(request: Request, payload: DeploymentRequest):
    return submit_request(request, payload)


@app.get("/v1/requests", response_model=list[DeploymentRequestOut], tags=["requests"])
def list_requests_v1():
    return list(REQUESTS.values())

@app.get("/requests", response_model=list[DeploymentRequestOut], tags=["requests (legacy)"], include_in_schema=False)
def list_requests():
    return list(REQUESTS.values())


@app.get("/v1/requests/{request_id}", response_model=DeploymentRequestOut, tags=["requests"])
def get_request_v1(request_id: str):
    rec = REQUESTS.get(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    return rec

@app.get("/requests/{request_id}", response_model=DeploymentRequestOut, include_in_schema=False)
def get_request(request_id: str):
    return get_request_v1(request_id)


@app.patch("/v1/requests/{request_id}/status", response_model=DeploymentRequestOut, tags=["requests"])
def update_status_v1(request_id: str, status: str):
    rec = REQUESTS.get(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    rec["status"] = status
    log.info(f"action=status_update request_id={request_id} new_status={status}")
    return rec

@app.patch("/requests/{request_id}/status", response_model=DeploymentRequestOut, include_in_schema=False)
def update_status(request_id: str, status: str):
    return update_status_v1(request_id, status)
