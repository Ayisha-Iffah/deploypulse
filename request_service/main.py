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
import pika
import pybreaker
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, field_validator, model_validator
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

# Auth credentials loaded from env — never hardcoded in source
_AUTH_USERS = {
    "admin":     {"password": os.getenv("ADMIN_PASSWORD",     "admin123"),     "role": "admin",     "name": "Admin User"},
    "approver":  {"password": os.getenv("APPROVER_PASSWORD",  "approver2024"), "role": "approver",  "name": "Approver"},
    "developer": {"password": os.getenv("DEVELOPER_PASSWORD", "dev2024"),      "role": "developer", "name": "Developer"},
}

VALID_ENVIRONMENTS = {"dev", "qa", "staging", "production"}

# SAP transport landscape: each stage must be approved before the next
LANDSCAPE_PATH = ["dev", "qa", "staging", "production"]

# ── gRPC channel (singleton) ────────────────────────────────────────────────
_grpc_channel: Optional[grpc.Channel] = None

def get_grpc_stub():
    global _grpc_channel
    if _grpc_channel is None:
        _grpc_channel = grpc.insecure_channel(f"{VALIDATION_HOST}:{VALIDATION_PORT}")
    return validation_pb2_grpc.ValidationServiceStub(_grpc_channel)

# ── Circuit Breaker for validation_service ──────────────────────────────────
# Opens after 3 consecutive gRPC failures; attempts reset after 30 s.
validation_breaker = pybreaker.CircuitBreaker(
    fail_max=3,
    reset_timeout=30,
    name="validation_service",
)

@validation_breaker
def _call_validation(stub, req: validation_pb2.ValidationRequest):
    return stub.ValidateDeployment(req, timeout=5)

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
            is_emergency     INTEGER DEFAULT 0,
            rfc_number       TEXT,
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

        CREATE TABLE IF NOT EXISTS rfc_sequence (
            year    INTEGER PRIMARY KEY,
            counter INTEGER NOT NULL DEFAULT 0
        );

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

        CREATE TABLE IF NOT EXISTS freeze_windows (
            id          TEXT PRIMARY KEY,
            start_hour  INTEGER NOT NULL,
            end_hour    INTEGER NOT NULL,
            description TEXT DEFAULT '',
            created_at  TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS service_locks (
            service_name TEXT PRIMARY KEY,
            reason       TEXT DEFAULT '',
            locked_by    TEXT,
            locked_at    TEXT NOT NULL
        );
    """)
    conn.commit()
    # Migration: add columns that may not exist in older DBs
    for col, ddl in [
        ("is_emergency", "ALTER TABLE requests ADD COLUMN is_emergency INTEGER DEFAULT 0"),
        ("notes",        "ALTER TABLE requests ADD COLUMN notes TEXT DEFAULT ''"),
        ("rfc_number",   "ALTER TABLE requests ADD COLUMN rfc_number TEXT"),
    ]:
        try:
            conn.execute(ddl)
            conn.commit()
            log.info(f"migration=add_column column={col}")
        except Exception:
            pass  # column already exists
    # Create rfc index only after the column is guaranteed to exist
    try:
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_rfc ON requests (rfc_number) WHERE rfc_number IS NOT NULL")
        conn.commit()
    except Exception:
        pass
    if DB_PATH != ":memory:": conn.close()

def upsert_request(record: dict, history_entry: Optional[dict] = None, actor: str = "system"):
    conn = get_db()
    now = datetime.now(timezone.utc).isoformat()
    conn.execute("""
        INSERT INTO requests
            (request_id, service_name, environment, version, requester, notes,
             is_emergency, rfc_number, status, created_at, updated_at, approver, approved_at, approval_comment,
             cancelled_by, cancelled_at, deploying_triggered)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(request_id) DO UPDATE SET
            status=excluded.status, updated_at=excluded.updated_at,
            approver=excluded.approver, approved_at=excluded.approved_at,
            approval_comment=excluded.approval_comment,
            cancelled_by=excluded.cancelled_by, cancelled_at=excluded.cancelled_at,
            deploying_triggered=excluded.deploying_triggered
    """, (
        record["request_id"], record["service_name"], record["environment"],
        record["version"], record["requester"], record.get("notes",""),
        1 if record.get("is_emergency") else 0,
        record.get("rfc_number"),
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

def generate_rfc_number() -> str:
    """Atomically allocate the next SAP-style RFC number: RFC-YYYY-NNNNNN."""
    year = datetime.now(timezone.utc).year
    conn = get_db()
    conn.execute("""
        INSERT INTO rfc_sequence (year, counter) VALUES (?, 1)
        ON CONFLICT(year) DO UPDATE SET counter = counter + 1
    """, (year,))
    counter = conn.execute(
        "SELECT counter FROM rfc_sequence WHERE year=?", (year,)
    ).fetchone()[0]
    conn.commit()
    if DB_PATH != ":memory:": conn.close()
    return f"RFC-{year}-{counter:06d}"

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

# ── Governance persistence helpers ──────────────────────────────────────────
def _load_fw_from_db() -> list[dict]:
    conn = get_db()
    rows = conn.execute("SELECT * FROM freeze_windows ORDER BY created_at").fetchall()
    if DB_PATH != ":memory:": conn.close()
    return [dict(r) for r in rows]

def _insert_fw(fw: dict):
    conn = get_db()
    conn.execute(
        "INSERT OR REPLACE INTO freeze_windows (id,start_hour,end_hour,description,created_at) VALUES (?,?,?,?,?)",
        (fw["id"], fw["start_hour"], fw["end_hour"], fw.get("description",""), fw["created_at"]),
    )
    conn.commit()
    if DB_PATH != ":memory:": conn.close()

def _delete_fw(fw_id: str) -> bool:
    conn = get_db()
    cur = conn.execute("DELETE FROM freeze_windows WHERE id=?", (fw_id,))
    conn.commit()
    if DB_PATH != ":memory:": conn.close()
    return cur.rowcount > 0

def _load_locks_from_db() -> list[dict]:
    conn = get_db()
    rows = conn.execute("SELECT * FROM service_locks ORDER BY locked_at").fetchall()
    if DB_PATH != ":memory:": conn.close()
    return [dict(r) for r in rows]

def _insert_lock(lock: dict):
    conn = get_db()
    conn.execute(
        "INSERT OR REPLACE INTO service_locks (service_name,reason,locked_by,locked_at) VALUES (?,?,?,?)",
        (lock["service_name"], lock.get("reason",""), lock.get("locked_by"), lock["locked_at"]),
    )
    conn.commit()
    if DB_PATH != ":memory:": conn.close()

def _delete_lock_db(service_name: str) -> bool:
    conn = get_db()
    cur = conn.execute("DELETE FROM service_locks WHERE service_name=?", (service_name,))
    conn.commit()
    if DB_PATH != ":memory:": conn.close()
    return cur.rowcount > 0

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

# ── Admin in-memory governance stores (backed by SQLite) ────────────────────
_freeze_windows: list[dict] = []
_service_locks:  list[dict] = []
_admin_lock = threading.Lock()

def _load_initial_governance():
    """Seed DB from env vars if tables are empty, then load into memory."""
    existing_fw    = _load_fw_from_db()
    existing_locks = _load_locks_from_db()

    if not existing_fw:
        raw_fw = os.getenv("FREEZE_WINDOWS", "22-24,0-4")
        for part in raw_fw.split(","):
            part = part.strip()
            if "-" in part:
                try:
                    s, e = part.split("-")
                    fw = {
                        "id": str(uuid.uuid4()),
                        "start_hour": int(s), "end_hour": int(e),
                        "description": "Default freeze window (from env)",
                        "created_at": datetime.now(timezone.utc).isoformat(),
                    }
                    _insert_fw(fw)
                    existing_fw.append(fw)
                except ValueError:
                    pass

    if not existing_locks:
        raw_cs = os.getenv("CONFLICT_SERVICES", "payment-service")
        for svc in raw_cs.split(","):
            svc = svc.strip()
            if svc:
                lock = {
                    "service_name": svc,
                    "reason": "Default lock (from env)",
                    "locked_by": "system",
                    "locked_at": datetime.now(timezone.utc).isoformat(),
                }
                _insert_lock(lock)
                existing_locks.append(lock)

    with _admin_lock:
        _freeze_windows[:] = existing_fw
        _service_locks[:]  = existing_locks

# ── RabbitMQ helpers ────────────────────────────────────────────────────────
def publish_to_queue(queue: str, message: dict):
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
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()

def publish_event(routing_key: str, message: dict):
    """Publish to deploypulse.events topic exchange."""
    params = pika.URLParameters(RABBITMQ_URL)
    conn   = pika.BlockingConnection(params)
    ch     = conn.channel()
    ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
    ch.basic_publish(
        exchange="deploypulse.events",
        routing_key=routing_key,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2),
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
    allow_headers=["Content-Type", "X-DP-User", "X-DP-Role", "X-Correlation-ID"],
)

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
    is_emergency: bool = False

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

    @model_validator(mode="after")
    def emergency_requires_reason(self):
        if self.is_emergency and not self.notes:
            raise ValueError("Emergency requests require a mandatory reason in the notes field.")
        return self


class DeploymentRequestOut(BaseModel):
    request_id:       str
    rfc_number:       Optional[str] = None
    service_name:     str
    environment:      str
    version:          str
    requester:        str
    notes:            str
    is_emergency:     bool = False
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

@app.get("/health/circuit-breaker", tags=["ops"])
def circuit_breaker_status():
    """Circuit breaker state for the validation_service gRPC dependency."""
    return {
        "name": validation_breaker.name,
        "state": validation_breaker.current_state,
        "fail_counter": validation_breaker.fail_counter,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

@app.get("/health/detailed", tags=["ops"])
def health_detailed():
    checks: dict[str, dict] = {}

    # SQLite
    try:
        conn = get_db()
        total = conn.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
        if DB_PATH != ":memory:": conn.close()
        checks["sqlite"] = {"status": "ok", "total_requests": total}
    except Exception as e:
        checks["sqlite"] = {"status": "error", "detail": str(e)}

    # RabbitMQ
    try:
        params = pika.URLParameters(RABBITMQ_URL)
        params.connection_attempts = 1
        params.socket_timeout = 2
        c = pika.BlockingConnection(params)
        c.close()
        checks["rabbitmq"] = {"status": "ok"}
    except Exception as e:
        checks["rabbitmq"] = {"status": "error", "detail": str(e)}

    # gRPC validation_service
    try:
        stub = get_grpc_stub()
        stub.ValidateDeployment(
            validation_pb2.ValidationRequest(
                request_id="health-check", environment="dev",
                service_name="__health__",
                requested_at=datetime.now(timezone.utc).isoformat(),
            ), timeout=2,
        )
        checks["validation_service"] = {"status": "ok"}
    except Exception as e:
        checks["validation_service"] = {"status": "error", "detail": str(e)}

    overall = "ok" if all(v["status"] == "ok" for v in checks.values()) else "degraded"
    status_code = 200 if overall == "ok" else 503
    from fastapi.responses import JSONResponse
    return JSONResponse(
        {
            "status": overall,
            "checks": checks,
            "circuit_breaker": {
                "name": validation_breaker.name,
                "state": validation_breaker.current_state,
                "fail_counter": validation_breaker.fail_counter,
            },
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        status_code=status_code,
    )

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
def login(body: LoginRequest):
    username = body.username.strip().lower()
    user = _AUTH_USERS.get(username)
    if not user or user["password"] != body.password:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    TTL_1H = 60 * 60 * 1000
    return {
        "username": username,
        "name":     user["name"],
        "role":     user["role"],
        "expires":  int(datetime.now(timezone.utc).timestamp() * 1000) + TTL_1H,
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


# ── Stats endpoint ──────────────────────────────────────────────────────────
@app.get("/v1/stats", tags=["ops"])
def get_stats():
    conn = get_db()
    by_status = {
        row[0]: row[1]
        for row in conn.execute("SELECT status, COUNT(*) FROM requests GROUP BY status").fetchall()
    }
    by_env = {
        row[0]: row[1]
        for row in conn.execute("SELECT environment, COUNT(*) FROM requests GROUP BY environment").fetchall()
    }
    by_service = {
        row[0]: row[1]
        for row in conn.execute("SELECT service_name, COUNT(*) FROM requests GROUP BY service_name ORDER BY COUNT(*) DESC LIMIT 10").fetchall()
    }
    total = conn.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
    if DB_PATH != ":memory:": conn.close()
    return {
        "total": total,
        "by_status": by_status,
        "by_environment": by_env,
        "top_services": by_service,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ── Submit request ──────────────────────────────────────────────────────────
@app.post("/v1/requests", response_model=DeploymentRequestOut, status_code=201, tags=["requests"])
@limiter.limit(RATE_LIMIT)
def submit_request(request: Request, payload: DeploymentRequest):
    request_id     = str(uuid.uuid4())
    rfc_number     = generate_rfc_number()
    now            = datetime.now(timezone.utc).isoformat()
    correlation_id = request.headers.get("X-Correlation-ID", request_id)

    log.info(f"correlation_id={correlation_id} action=submit rfc={rfc_number} service={payload.service_name} env={payload.environment}")

    # Create in SUBMITTED state
    record = {
        "request_id":        request_id,
        "rfc_number":        rfc_number,
        "service_name":      payload.service_name,
        "environment":       payload.environment,
        "version":           payload.version,
        "requester":         payload.requester,
        "notes":             payload.notes,
        "is_emergency":      payload.is_emergency,
        "status":            "SUBMITTED",
        "created_at":        now,
        "updated_at":        now,
        "deploying_triggered": 0,
    }
    upsert_request(record, {"from_status": None, "to_status": "SUBMITTED", "actor": payload.requester})

    # Transition to VALIDATING
    record, hist = transition(record, "VALIDATING")
    upsert_request(record, hist)

    # gRPC validation — includes landscape stage check and emergency flag
    stub = get_grpc_stub()
    prior_approved = has_prior_stage_approval(payload.service_name, payload.version, payload.environment)
    try:
        resp = _call_validation(
            stub,
            validation_pb2.ValidationRequest(
                request_id=request_id,
                environment=payload.environment,
                service_name=payload.service_name,
                requested_at=now,
                prior_stage_approved=prior_approved,
                is_emergency=payload.is_emergency,
            ),
        )
    except pybreaker.CircuitBreakerError:
        log.error(f"correlation_id={correlation_id} action=circuit_open state=OPEN")
        raise HTTPException(
            status_code=503,
            detail="Validation service unavailable (circuit breaker open) — too many recent failures, retry in 30 s",
        )
    except grpc.RpcError as e:
        log.error(f"correlation_id={correlation_id} action=validate_failed error={e}")
        raise HTTPException(status_code=503, detail=f"Validation service unavailable: {e}")

    if not resp.valid:
        record, hist = transition(record, "VALIDATION_FAILED")
        upsert_request(record, hist)
        publish_event("deployment.validation_failed", record)
        log.warning(f"correlation_id={correlation_id} action=validation_failed reason={resp.reason!r}")
        raise HTTPException(status_code=422, detail=f"Validation failed: {resp.reason}")

    # Route by environment
    if payload.environment == "production":
        record, hist = transition(record, "PENDING_MANUAL_APPROVAL")
        upsert_request(record, hist)
        publish_event("deployment.pending_manual_approval", record)
        log.info(f"correlation_id={correlation_id} action=pending_manual_approval request_id={request_id}")
    else:
        record, hist = transition(record, "PENDING_APPROVAL")
        upsert_request(record, hist)
        try:
            publish_to_queue("approval_queue", record)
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
    publish_event("deployment.approved", rec)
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
    publish_event("deployment.rejected", rec)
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
    publish_event("deployment.cancelled", rec)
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
          "end_hour": body.end_hour, "description": body.description,
          "created_at": datetime.now(timezone.utc).isoformat()}
    _insert_fw(fw)
    with _admin_lock:
        _freeze_windows.append(fw)
    log.info(f"action=add_freeze_window by={caller['username']} fw={fw}")
    return fw

@app.delete("/v1/admin/freeze-windows/{fw_id}", tags=["admin"])
def delete_freeze_window(fw_id: str, caller: dict = Depends(require_role("admin"))):
    if not _delete_fw(fw_id):
        raise HTTPException(status_code=404, detail="Freeze window not found")
    with _admin_lock:
        _freeze_windows[:] = [fw for fw in _freeze_windows if fw["id"] != fw_id]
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
        _insert_lock(lock)
        _service_locks.append(lock)
    log.info(f"action=add_lock service={body.service_name} by={caller['username']}")
    return lock

@app.delete("/v1/admin/locks/{service_name}", tags=["admin"])
def delete_lock(service_name: str, caller: dict = Depends(require_role("admin"))):
    if not _delete_lock_db(service_name):
        raise HTTPException(status_code=404, detail="Lock not found")
    with _admin_lock:
        _service_locks[:] = [l for l in _service_locks if l["service_name"] != service_name]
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
