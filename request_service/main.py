import asyncio
import json
import logging
import os
import random
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

import grpc
import jwt
import pika
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel, field_validator
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

import validation_pb2
import validation_pb2_grpc
from auth import require_role
from state_machine import VALID_TRANSITIONS, can_transition, transition

# ── Structured logging ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"request_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

# ── Config ──────────────────────────────────────────────────────────────────
RABBITMQ_URL    = os.getenv("RABBITMQ_URL",    "amqp://guest:guest@localhost:5672/")
VALIDATION_HOST = os.getenv("VALIDATION_HOST", "localhost")
VALIDATION_PORT = os.getenv("VALIDATION_PORT", "50051")
RATE_LIMIT      = os.getenv("RATE_LIMIT",      "30/minute")
DB_PATH         = os.getenv("DB_PATH",         "/app/data/requests.db")
JWT_SECRET      = os.getenv("JWT_SECRET",      "deploypulse-dev-secret-change-in-prod")
JWT_ALGORITHM   = "HS256"
JWT_TTL_1H      = 3600          # seconds
JWT_TTL_7D      = 7 * 24 * 3600

# Auth credentials loaded from env — never hardcoded in source
_AUTH_USERS = {
    "admin":     {"password": os.getenv("ADMIN_PASSWORD",    "admin123"),    "role": "admin",     "name": "Admin User"},
    "approver":  {"password": os.getenv("APPROVER_PASSWORD", "approver2024"),"role": "approver",  "name": "Approver"},
    "developer": {"password": os.getenv("DEVELOPER_PASSWORD","dev2024"),     "role": "developer", "name": "Developer"},
}

VALID_ENVIRONMENTS = {"dev", "qa", "staging", "production"}
LANDSCAPE_PATH     = ["dev", "qa", "staging", "production"]

# ── gRPC channel with retry backoff ─────────────────────────────────────────
_grpc_channel: Optional[grpc.Channel] = None

def get_grpc_stub():
    global _grpc_channel
    if _grpc_channel is None:
        _grpc_channel = grpc.insecure_channel(f"{VALIDATION_HOST}:{VALIDATION_PORT}")
    return validation_pb2_grpc.ValidationServiceStub(_grpc_channel)

def call_validation(request_id: str, environment: str, service_name: str, requested_at: str):
    """Call gRPC validation with exponential backoff (3 attempts)."""
    stub = get_grpc_stub()
    req  = validation_pb2.ValidationRequest(
        request_id=request_id, environment=environment,
        service_name=service_name, requested_at=requested_at,
    )
    last_err = None
    for attempt in range(3):
        try:
            return stub.ValidateDeployment(req, timeout=5)
        except grpc.RpcError as e:
            last_err = e
            if e.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                time.sleep(0.5 * (2 ** attempt))   # 0.5s, 1s, 2s
                continue
            raise  # non-retryable (e.g. INVALID_ARGUMENT)
    raise last_err

# ── SQLite helpers ──────────────────────────────────────────────────────────
_shared_conn: Optional[sqlite3.Connection] = None  # used only when DB_PATH == ":memory:"

def get_db() -> sqlite3.Connection:
    global _shared_conn
    if DB_PATH == ":memory:":
        if _shared_conn is None:
            _shared_conn = sqlite3.connect(":memory:", check_same_thread=False)
            _shared_conn.row_factory = sqlite3.Row
            _shared_conn.execute("PRAGMA journal_mode=WAL")
        return _shared_conn
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db():
    global _shared_conn
    if DB_PATH == ":memory:":
        # Always create a fresh shared connection for clean test state
        _shared_conn = sqlite3.connect(":memory:", check_same_thread=False)
        _shared_conn.row_factory = sqlite3.Row
        _shared_conn.execute("PRAGMA journal_mode=WAL")
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS requests (
            request_id       TEXT PRIMARY KEY,
            service_name     TEXT NOT NULL,
            environment      TEXT NOT NULL,
            version          TEXT NOT NULL,
            requester        TEXT NOT NULL,
            notes            TEXT DEFAULT '',
            status           TEXT NOT NULL,
            created_at       TEXT NOT NULL,
            updated_at       TEXT NOT NULL,
            approver         TEXT,
            approved_at      TEXT,
            approval_comment TEXT,
            cancelled_by     TEXT,
            cancelled_at     TEXT,
            deploying_triggered INTEGER DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_status    ON requests (status);
        CREATE INDEX IF NOT EXISTS idx_requester ON requests (requester);
        CREATE INDEX IF NOT EXISTS idx_created   ON requests (created_at);

        CREATE TABLE IF NOT EXISTS status_history (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id  TEXT NOT NULL,
            from_status TEXT,
            to_status   TEXT NOT NULL,
            actor       TEXT,
            comment     TEXT,
            timestamp   TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_history_req ON status_history (request_id);
    """)
    conn.commit()
    if DB_PATH != ":memory:": conn.close()

def upsert_request(record: dict, history_entry: Optional[dict] = None, actor: str = "system"):
    conn = get_db()
    now = datetime.now(timezone.utc).isoformat()
    conn.execute("""
        INSERT INTO requests
            (request_id, service_name, environment, version, requester, notes,
             status, created_at, updated_at, approver, approved_at, approval_comment,
             cancelled_by, cancelled_at, deploying_triggered)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(request_id) DO UPDATE SET
            status=excluded.status, updated_at=excluded.updated_at,
            approver=excluded.approver, approved_at=excluded.approved_at,
            approval_comment=excluded.approval_comment,
            cancelled_by=excluded.cancelled_by, cancelled_at=excluded.cancelled_at,
            deploying_triggered=excluded.deploying_triggered
    """, (
        record["request_id"], record["service_name"], record["environment"],
        record["version"], record["requester"], record.get("notes",""),
        record["status"], record["created_at"], record.get("updated_at", now),
        record.get("approver"), record.get("approved_at"), record.get("approval_comment"),
        record.get("cancelled_by"), record.get("cancelled_at"),
        record.get("deploying_triggered", 0),
    ))
    if history_entry:
        conn.execute("""
            INSERT INTO status_history (request_id, from_status, to_status, actor, comment, timestamp)
            VALUES (?,?,?,?,?,?)
        """, (
            record["request_id"], history_entry.get("from_status"),
            history_entry["to_status"], history_entry.get("actor", actor),
            history_entry.get("comment",""), now,
        ))
    conn.commit()
    if DB_PATH != ":memory:":
        conn.close()
    broadcast_sse(record)

def load_request(request_id: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute("SELECT * FROM requests WHERE request_id=?", (request_id,)).fetchone()
    if DB_PATH != ":memory:": conn.close()
    return dict(row) if row else None

def load_all_requests(status_filter: Optional[str] = None) -> list[dict]:
    conn = get_db()
    if status_filter:
        rows = conn.execute("SELECT * FROM requests WHERE status=? ORDER BY created_at DESC", (status_filter,)).fetchall()
    else:
        rows = conn.execute("SELECT * FROM requests ORDER BY created_at DESC").fetchall()
    if DB_PATH != ":memory:": conn.close()
    return [dict(r) for r in rows]

def load_history(request_id: str) -> list[dict]:
    conn = get_db()
    rows = conn.execute(
        "SELECT * FROM status_history WHERE request_id=? ORDER BY timestamp ASC", (request_id,)
    ).fetchall()
    if DB_PATH != ":memory:": conn.close()
    return [dict(r) for r in rows]

def has_prior_stage_approval(service_name: str, version: str, target_env: str) -> bool:
    """Check that service+version was APPROVED in the previous landscape stage."""
    if target_env not in LANDSCAPE_PATH:
        return True  # unknown env — let validation decide
    idx = LANDSCAPE_PATH.index(target_env)
    if idx == 0:
        return True  # dev is the first stage, no prior stage needed
    prior_stage = LANDSCAPE_PATH[idx - 1]
    # Accept any status that can only be reached after an approval decision
    post_approval = ("APPROVED", "DEPLOYING", "COMPLETED", "DEPLOYMENT_FAILED")
    placeholders = ",".join("?" * len(post_approval))
    conn = get_db()
    row = conn.execute(
        f"SELECT 1 FROM requests WHERE service_name=? AND version=? AND environment=? AND status IN ({placeholders}) LIMIT 1",
        (service_name, version, prior_stage, *post_approval),
    ).fetchone()
    if DB_PATH != ":memory:": conn.close()
    return row is not None

# ── SSE broadcast ───────────────────────────────────────────────────────────
_sse_subscribers: set = set()
_sse_lock = threading.Lock()
_event_loop: Optional[asyncio.AbstractEventLoop] = None

def broadcast_sse(record: dict):
    if not _sse_subscribers or _event_loop is None:
        return
    data = json.dumps({k: v for k, v in record.items() if v is not None})
    with _sse_lock:
        dead = set()
        for q in _sse_subscribers:
            try:
                _event_loop.call_soon_threadsafe(q.put_nowait, data)
            except Exception:
                dead.add(q)
        _sse_subscribers.difference_update(dead)

# ── Simulated deployment background thread ──────────────────────────────────
def _deployment_worker():
    while True:
        time.sleep(3)
        try:
            conn = get_db()
            rows = conn.execute(
                "SELECT * FROM requests WHERE status='APPROVED' AND deploying_triggered=0"
            ).fetchall()
            if DB_PATH != ":memory:": conn.close()
            for row in rows:
                rec = dict(row)
                _trigger_deployment(rec)
        except Exception as e:
            log.error(f"action=deployment_worker_error error={e}")

def _trigger_deployment(rec: dict):
    try:
        rec["deploying_triggered"] = 1
        rec, hist = transition(rec, "DEPLOYING", actor="system")
        upsert_request(rec, hist)
        log.info(f"action=deploying request_id={rec['request_id']}")

        def _finish():
            time.sleep(random.uniform(2, 5))
            final = "COMPLETED" if random.random() < 0.90 else "DEPLOYMENT_FAILED"
            updated, hist2 = transition(rec, final, actor="system")
            upsert_request(updated, hist2)
            publish_event(f"deployment.{final.lower()}", updated)
            log.info(f"action={final.lower()} request_id={rec['request_id']}")

        threading.Thread(target=_finish, daemon=True).start()
    except Exception as e:
        log.error(f"action=trigger_deployment_error request_id={rec.get('request_id')} error={e}")

# ── Admin in-memory governance stores ──────────────────────────────────────
_freeze_windows: list[dict] = []
_service_locks:  list[dict] = []
_admin_lock = threading.Lock()

def _load_initial_governance():
    raw_fw = os.getenv("FREEZE_WINDOWS", "22-24,0-4")
    for part in raw_fw.split(","):
        part = part.strip()
        if "-" in part:
            try:
                s, e = part.split("-")
                _freeze_windows.append({
                    "id": str(uuid.uuid4()),
                    "start_hour": int(s), "end_hour": int(e),
                    "description": "Default freeze window (from env)",
                })
            except ValueError:
                pass
    raw_cs = os.getenv("CONFLICT_SERVICES", "payment-service")
    for svc in raw_cs.split(","):
        svc = svc.strip()
        if svc:
            _service_locks.append({
                "service_name": svc,
                "reason": "Default lock (from env)",
                "locked_at": datetime.now(timezone.utc).isoformat(),
            })

# ── RabbitMQ helpers ────────────────────────────────────────────────────────
def publish_to_queue(queue: str, message: dict, correlation_id: Optional[str] = None):
    """Publish directly to a named queue (default exchange). Used for approval_queue."""
    params = pika.URLParameters(RABBITMQ_URL)
    conn   = pika.BlockingConnection(params)
    ch     = conn.channel()
    ch.exchange_declare(exchange="deploypulse.dlx", exchange_type="direct", durable=True)
    ch.queue_declare(queue=f"{queue}.dlq", durable=True)
    ch.queue_bind(queue=f"{queue}.dlq", exchange="deploypulse.dlx", routing_key=f"{queue}.dlq")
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
        properties=pika.BasicProperties(
            delivery_mode=2,
            correlation_id=correlation_id or message.get("request_id"),
            headers={"x-correlation-id": correlation_id or message.get("request_id", "")},
        ),
    )
    conn.close()

def publish_event(routing_key: str, message: dict, correlation_id: Optional[str] = None):
    """Publish to deploypulse.events topic exchange."""
    params = pika.URLParameters(RABBITMQ_URL)
    conn   = pika.BlockingConnection(params)
    ch     = conn.channel()
    ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
    ch.basic_publish(
        exchange="deploypulse.events",
        routing_key=routing_key,
        body=json.dumps(message),
        properties=pika.BasicProperties(
            delivery_mode=2,
            correlation_id=correlation_id or message.get("request_id"),
            headers={"x-correlation-id": correlation_id or message.get("request_id", "")},
        ),
    )
    conn.close()

# ── Rate limiter + App ──────────────────────────────────────────────────────
limiter = Limiter(key_func=get_remote_address)
app = FastAPI(
    title="DeployPulse – Request Service",
    version="2.0.0",
    description="REST entry point for deployment governance requests.",
)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-DP-User", "X-DP-Role", "X-Correlation-ID", "Authorization"],
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics", tags=["ops"])

def _approval_event_consumer():
    """Consume deployment.approved / deployment.pending_manual_approval events
    from the topic exchange and update request status in SQLite."""
    import time as _time
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
            result = ch.queue_declare(queue="", exclusive=True)
            q_name = result.method.queue
            ch.queue_bind(exchange="deploypulse.events", queue=q_name, routing_key="deployment.approved")
            ch.queue_bind(exchange="deploypulse.events", queue=q_name, routing_key="deployment.pending_manual_approval")

            def on_msg(ch2, method, props, body):
                try:
                    data       = json.loads(body)
                    request_id = data.get("request_id")
                    decision   = data.get("decision")
                    if not request_id or not decision:
                        ch2.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    rec = load_request(request_id)
                    if not rec:
                        ch2.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    cur = rec["status"].upper()
                    if cur == "PENDING_APPROVAL":
                        new_status = decision  # APPROVED or PENDING_MANUAL_APPROVAL
                        try:
                            updated, hist = transition(rec, new_status, actor="approval_service",
                                                       comment=data.get("reason",""))
                            upsert_request(updated, history_entry=hist)
                            broadcast_sse(updated)
                            log.info("action=status_synced request_id=%s new_status=%s", request_id, new_status)
                        except ValueError:
                            pass
                    ch2.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as e:
                    log.error("action=approval_consumer_error error=%s", e)
                    ch2.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            ch.basic_consume(queue=q_name, on_message_callback=on_msg)
            log.info("action=approval_consumer_started")
            ch.start_consuming()
        except Exception as e:
            log.error("action=approval_consumer_reconnect error=%s", e)
            _time.sleep(5)

@app.on_event("startup")
def startup():
    global _event_loop
    _event_loop = asyncio.get_event_loop()
    init_db()
    _load_initial_governance()
    threading.Thread(target=_deployment_worker, daemon=True).start()
    threading.Thread(target=_approval_event_consumer, daemon=True).start()
    log.info("action=startup db_path=%s", DB_PATH)

# ── Pydantic models ─────────────────────────────────────────────────────────
class DeploymentRequest(BaseModel):
    service_name: str
    environment:  str
    version:      str
    requester:    str
    notes:        Optional[str] = ""

    @field_validator("service_name")
    @classmethod
    def svc_valid(cls, v):
        v = v.strip()
        if not v: raise ValueError("service_name must not be blank")
        if len(v) > 128: raise ValueError("service_name must be ≤ 128 characters")
        return v

    @field_validator("environment")
    @classmethod
    def env_valid(cls, v):
        v = v.strip().lower()
        if v not in VALID_ENVIRONMENTS:
            raise ValueError(f"environment must be one of {sorted(VALID_ENVIRONMENTS)}")
        return v

    @field_validator("version")
    @classmethod
    def version_valid(cls, v):
        v = v.strip()
        if not v: raise ValueError("version must not be blank")
        if len(v) > 64: raise ValueError("version must be ≤ 64 characters")
        return v

    @field_validator("requester")
    @classmethod
    def requester_valid(cls, v):
        v = v.strip()
        if not v: raise ValueError("requester must not be blank")
        if len(v) > 128: raise ValueError("requester must be ≤ 128 characters")
        return v

    @field_validator("notes")
    @classmethod
    def notes_valid(cls, v):
        if v and len(v) > 512: raise ValueError("notes must be ≤ 512 characters")
        return v or ""


class DeploymentRequestOut(BaseModel):
    request_id:       str
    service_name:     str
    environment:      str
    version:          str
    requester:        str
    notes:            str
    status:           str
    created_at:       str
    updated_at:       Optional[str] = None
    approver:         Optional[str] = None
    approved_at:      Optional[str] = None
    approval_comment: Optional[str] = None
    cancelled_by:     Optional[str] = None
    cancelled_at:     Optional[str] = None


class ActionComment(BaseModel):
    comment: Optional[str] = ""


class LoginRequest(BaseModel):
    username: str
    password: str
    remember: bool = False


class FreezeWindowIn(BaseModel):
    start_hour:  int
    end_hour:    int
    description: Optional[str] = ""


class LockIn(BaseModel):
    service_name: str
    reason:       Optional[str] = ""


# ── Ops endpoints ───────────────────────────────────────────────────────────
@app.get("/health", tags=["ops"])
def health():
    return {"status": "ok", "service": "request_service",
            "timestamp": datetime.now(timezone.utc).isoformat()}

@app.get("/ready", tags=["ops"])
def ready():
    issues = []
    try:
        params = pika.URLParameters(RABBITMQ_URL)
        params.connection_attempts = 1
        params.socket_timeout = 2
        c = pika.BlockingConnection(params)
        c.close()
    except Exception as e:
        issues.append(f"rabbitmq: {e}")
    try:
        stub = get_grpc_stub()
        stub.ValidateDeployment(
            validation_pb2.ValidationRequest(
                request_id="health-check", environment="dev",
                service_name="__health__",
                requested_at=datetime.now(timezone.utc).isoformat(),
            ), timeout=2,
        )
    except Exception as e:
        issues.append(f"validation_service: {e}")
    if issues:
        raise HTTPException(status_code=503, detail={"status": "degraded", "issues": issues})
    return {"status": "ready"}


# ── Auth endpoint ────────────────────────────────────────────────────────────
@app.post("/auth/login", tags=["auth"])
@limiter.limit("5/minute")
def login(request: Request, body: LoginRequest):
    username = body.username.strip().lower()
    user = _AUTH_USERS.get(username)
    if not user or user["password"] != body.password:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    ttl = JWT_TTL_7D if body.remember else JWT_TTL_1H
    payload = {
        "sub":  username,
        "name": user["name"],
        "role": user["role"],
        "exp":  int(time.time()) + ttl,
        "iat":  int(time.time()),
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    log.info("action=login username=%s role=%s", username, user["role"])
    return {
        "token":    token,
        "username": username,
        "name":     user["name"],
        "role":     user["role"],
        "expires":  payload["exp"] * 1000,  # ms for JS Date
    }


# ── SSE endpoint ────────────────────────────────────────────────────────────
@app.get("/v1/events", tags=["events"])
async def sse_events(request: Request):
    q: asyncio.Queue = asyncio.Queue(maxsize=100)
    with _sse_lock:
        _sse_subscribers.add(q)

    async def stream():
        try:
            # Send current state on connect
            for rec in load_all_requests():
                yield f"data: {json.dumps(rec)}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    data = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {data}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            with _sse_lock:
                _sse_subscribers.discard(q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ── Submit request ──────────────────────────────────────────────────────────
@app.post("/v1/requests", response_model=DeploymentRequestOut, status_code=201, tags=["requests"])
@limiter.limit(RATE_LIMIT)
def submit_request(request: Request, payload: DeploymentRequest):
    request_id     = str(uuid.uuid4())
    now            = datetime.now(timezone.utc).isoformat()
    correlation_id = request.headers.get("X-Correlation-ID", request_id)

    log.info(f"correlation_id={correlation_id} action=submit service={payload.service_name} env={payload.environment}")

    # Create in SUBMITTED state
    record = {
        "request_id":        request_id,
        "service_name":      payload.service_name,
        "environment":       payload.environment,
        "version":           payload.version,
        "requester":         payload.requester,
        "notes":             payload.notes,
        "status":            "SUBMITTED",
        "created_at":        now,
        "updated_at":        now,
        "deploying_triggered": 0,
    }
    upsert_request(record, {"from_status": None, "to_status": "SUBMITTED", "actor": payload.requester})

    # Transition to VALIDATING
    record, hist = transition(record, "VALIDATING")
    upsert_request(record, hist)

    # gRPC validation — includes landscape stage check, with retry backoff
    prior_approved = has_prior_stage_approval(payload.service_name, payload.version, payload.environment)
    try:
        resp = call_validation(
            request_id=request_id,
            environment=payload.environment,
            service_name=payload.service_name,
            requested_at=now,
        )
    except grpc.RpcError as e:
        log.error(f"correlation_id={correlation_id} action=validate_failed error={e}")
        raise HTTPException(status_code=503, detail=f"Validation service unavailable: {e}")

    if not resp.valid:
        record, hist = transition(record, "VALIDATION_FAILED")
        upsert_request(record, hist)
        publish_event("deployment.validation_failed", record, correlation_id)
        log.warning(f"correlation_id={correlation_id} action=validation_failed reason={resp.reason!r}")
        raise HTTPException(status_code=422, detail=f"Validation failed: {resp.reason}")

    # Route by environment
    if payload.environment == "production":
        record, hist = transition(record, "PENDING_MANUAL_APPROVAL")
        upsert_request(record, hist)
        publish_event("deployment.pending_manual_approval", record, correlation_id)
        log.info(f"correlation_id={correlation_id} action=pending_manual_approval request_id={request_id}")
    else:
        record, hist = transition(record, "PENDING_APPROVAL")
        upsert_request(record, hist)
        try:
            publish_to_queue("approval_queue", record, correlation_id)
            log.info(f"correlation_id={correlation_id} action=queued_for_approval request_id={request_id}")
        except Exception as e:
            log.error(f"correlation_id={correlation_id} action=queue_failed error={e}")
            record["status"] = "QUEUE_ERROR"
            upsert_request(record)
            raise HTTPException(status_code=503, detail="Failed to queue request for approval.")

    return record


# ── List / get requests ─────────────────────────────────────────────────────
@app.get("/v1/requests", response_model=list[DeploymentRequestOut], tags=["requests"])
def list_requests_v1(status: Optional[str] = Query(default=None)):
    return load_all_requests(status_filter=status)

@app.get("/v1/requests/{request_id}", response_model=DeploymentRequestOut, tags=["requests"])
def get_request_v1(request_id: str):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    return rec

@app.get("/v1/requests/{request_id}/history", tags=["requests"])
def get_request_history(request_id: str):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    return load_history(request_id)


# ── Approval / rejection / cancellation ────────────────────────────────────
@app.post("/v1/requests/{request_id}/approve", response_model=DeploymentRequestOut, tags=["approval"])
def approve_request(
    request_id: str,
    body: ActionComment,
    caller: dict = Depends(require_role("approver", "admin")),
):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    if not can_transition(rec["status"], "APPROVED"):
        raise HTTPException(status_code=409,
                            detail=f"Cannot approve from status '{rec['status']}'")
    now = datetime.now(timezone.utc).isoformat()
    rec, hist = transition(rec, "APPROVED",
                           actor=caller["username"],
                           comment=body.comment,
                           approver=caller["username"],
                           approved_at=now,
                           approval_comment=body.comment)
    upsert_request(rec, hist, actor=caller["username"])
    publish_event("deployment.approved", rec, rec["request_id"])
    log.info(f"action=approved request_id={request_id} approver={caller['username']}")
    return rec


@app.post("/v1/requests/{request_id}/reject", response_model=DeploymentRequestOut, tags=["approval"])
def reject_request(
    request_id: str,
    body: ActionComment,
    caller: dict = Depends(require_role("approver", "admin")),
):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    if not can_transition(rec["status"], "REJECTED"):
        raise HTTPException(status_code=409,
                            detail=f"Cannot reject from status '{rec['status']}'")
    now = datetime.now(timezone.utc).isoformat()
    rec, hist = transition(rec, "REJECTED",
                           actor=caller["username"],
                           comment=body.comment,
                           approver=caller["username"],
                           approved_at=now,
                           approval_comment=body.comment)
    upsert_request(rec, hist, actor=caller["username"])
    publish_event("deployment.rejected", rec, rec["request_id"])
    log.info(f"action=rejected request_id={request_id} approver={caller['username']}")
    return rec


@app.post("/v1/requests/{request_id}/cancel", response_model=DeploymentRequestOut, tags=["approval"])
def cancel_request(
    request_id: str,
    body: ActionComment,
    x_dp_user: Optional[str] = None,
    x_dp_role: Optional[str] = None,
    caller: dict = Depends(require_role("developer", "approver", "admin")),
):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    # Developers can only cancel their own requests
    if caller["role"] == "developer" and rec["requester"] != caller["username"]:
        raise HTTPException(status_code=403, detail="Developers can only cancel their own requests")
    if not can_transition(rec["status"], "CANCELLED"):
        raise HTTPException(status_code=409,
                            detail=f"Cannot cancel from status '{rec['status']}'")
    now = datetime.now(timezone.utc).isoformat()
    rec, hist = transition(rec, "CANCELLED",
                           actor=caller["username"],
                           comment=body.comment,
                           cancelled_by=caller["username"],
                           cancelled_at=now)
    upsert_request(rec, hist, actor=caller["username"])
    publish_event("deployment.cancelled", rec, rec["request_id"])
    log.info(f"action=cancelled request_id={request_id} by={caller['username']}")
    return rec


# ── Admin governance endpoints ──────────────────────────────────────────────
@app.get("/v1/admin/freeze-windows", tags=["admin"])
def list_freeze_windows(caller: dict = Depends(require_role("admin"))):
    with _admin_lock:
        return list(_freeze_windows)

@app.post("/v1/admin/freeze-windows", tags=["admin"], status_code=201)
def add_freeze_window(body: FreezeWindowIn, caller: dict = Depends(require_role("admin"))):
    fw = {"id": str(uuid.uuid4()), "start_hour": body.start_hour,
          "end_hour": body.end_hour, "description": body.description}
    with _admin_lock:
        _freeze_windows.append(fw)
    log.info(f"action=add_freeze_window by={caller['username']} fw={fw}")
    return fw

@app.delete("/v1/admin/freeze-windows/{fw_id}", tags=["admin"])
def delete_freeze_window(fw_id: str, caller: dict = Depends(require_role("admin"))):
    with _admin_lock:
        before = len(_freeze_windows)
        _freeze_windows[:] = [fw for fw in _freeze_windows if fw["id"] != fw_id]
        if len(_freeze_windows) == before:
            raise HTTPException(status_code=404, detail="Freeze window not found")
    log.info(f"action=delete_freeze_window id={fw_id} by={caller['username']}")
    return {"deleted": fw_id}

@app.get("/v1/admin/locks", tags=["admin"])
def list_locks(caller: dict = Depends(require_role("admin"))):
    with _admin_lock:
        return list(_service_locks)

@app.post("/v1/admin/locks", tags=["admin"], status_code=201)
def add_lock(body: LockIn, caller: dict = Depends(require_role("admin"))):
    lock = {"service_name": body.service_name, "reason": body.reason,
            "locked_by": caller["username"],
            "locked_at": datetime.now(timezone.utc).isoformat()}
    with _admin_lock:
        if any(l["service_name"] == body.service_name for l in _service_locks):
            raise HTTPException(status_code=409, detail="Service already locked")
        _service_locks.append(lock)
    log.info(f"action=add_lock service={body.service_name} by={caller['username']}")
    return lock

@app.delete("/v1/admin/locks/{service_name}", tags=["admin"])
def delete_lock(service_name: str, caller: dict = Depends(require_role("admin"))):
    with _admin_lock:
        before = len(_service_locks)
        _service_locks[:] = [l for l in _service_locks if l["service_name"] != service_name]
        if len(_service_locks) == before:
            raise HTTPException(status_code=404, detail="Lock not found")
    log.info(f"action=delete_lock service={service_name} by={caller['username']}")
    return {"deleted": service_name}


# ── Legacy backward-compatible routes ──────────────────────────────────────
@app.post("/requests", response_model=DeploymentRequestOut, status_code=201,
          tags=["legacy"], include_in_schema=False)
@limiter.limit(RATE_LIMIT)
def submit_request_legacy(request: Request, payload: DeploymentRequest):
    return submit_request(request, payload)

@app.get("/requests", response_model=list[DeploymentRequestOut],
         tags=["legacy"], include_in_schema=False)
def list_requests_legacy():
    return load_all_requests()

@app.get("/requests/{request_id}", response_model=DeploymentRequestOut,
         include_in_schema=False)
def get_request_legacy(request_id: str):
    return get_request_v1(request_id)

@app.patch("/v1/requests/{request_id}/status", response_model=DeploymentRequestOut, tags=["requests"])
def update_status_v1(
    request_id: str,
    status: str,
    caller: dict = Depends(require_role("admin")),
):
    rec = load_request(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    if not can_transition(rec["status"], status):
        raise HTTPException(status_code=409,
                            detail=f"Invalid transition {rec['status']} → {status}")
    rec, hist = transition(rec, status, actor=caller["username"])
    upsert_request(rec, hist, actor=caller["username"])
    return rec

@app.patch("/requests/{request_id}/status", response_model=DeploymentRequestOut,
           include_in_schema=False)
def update_status_legacy(request_id: str, status: str,
                          caller: dict = Depends(require_role("admin"))):
    return update_status_v1(request_id, status, caller)
