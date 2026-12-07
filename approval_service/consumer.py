import json
import logging
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pika

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"approval_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

RABBITMQ_URL      = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
APPROVAL_DB_PATH  = os.getenv("APPROVAL_DB_PATH", "/app/data/approval.db")
HEALTH_PORT       = int(os.getenv("HEALTH_PORT", "8080"))
AUTO_APPROVE_ENVS = {"dev", "qa", "staging"}
MAX_RETRIES       = 3

# ── Lightweight HTTP health server ───────────────────────────────────────────
def _start_health_server():
    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/health":
                body = json.dumps({"status": "ok", "service": "approval_service"}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()
        def log_message(self, *args): pass

    HTTPServer(("0.0.0.0", HEALTH_PORT), _Handler).serve_forever()

# ── SQLite outbox ────────────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(APPROVAL_DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS decisions (
            request_id  TEXT PRIMARY KEY,
            decision    TEXT NOT NULL,
            reason      TEXT,
            approver    TEXT DEFAULT 'system',
            approved_at TEXT NOT NULL,
            comment     TEXT
        );
        CREATE TABLE IF NOT EXISTS outbox (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id  TEXT NOT NULL,
            event_type  TEXT NOT NULL,
            routing_key TEXT NOT NULL,
            payload     TEXT NOT NULL,
            published   INTEGER DEFAULT 0,
            created_at  TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_outbox_unpub ON outbox (published, created_at);
    """)
    conn.commit()
    conn.close()

def write_decision_and_outbox(request_id: str, decision: str, reason: str,
                               routing_key: str, payload: dict):
    now  = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(APPROVAL_DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    try:
        conn.execute(
            "INSERT OR IGNORE INTO decisions (request_id, decision, reason, approved_at) VALUES (?,?,?,?)",
            (request_id, decision, reason, now),
        )
        conn.execute(
            "INSERT INTO outbox (request_id, event_type, routing_key, payload, created_at) VALUES (?,?,?,?,?)",
            (request_id, decision, routing_key, json.dumps(payload), now),
        )
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()

# ── Outbox publisher background thread ──────────────────────────────────────
def outbox_publisher():
    while True:
        time.sleep(2)
        try:
            conn = sqlite3.connect(APPROVAL_DB_PATH)
            rows = conn.execute(
                "SELECT id, routing_key, payload FROM outbox WHERE published=0 ORDER BY created_at LIMIT 50"
            ).fetchall()
            if rows:
                params = pika.URLParameters(RABBITMQ_URL)
                rmq    = pika.BlockingConnection(params)
                ch     = rmq.channel()
                ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
                for row_id, routing_key, payload_json in rows:
                    ch.basic_publish(
                        exchange="deploypulse.events",
                        routing_key=routing_key,
                        body=payload_json,
                        properties=pika.BasicProperties(delivery_mode=2),
                    )
                    conn.execute("UPDATE outbox SET published=1 WHERE id=?", (row_id,))
                    conn.commit()
                    log.info(f"action=outbox_published routing_key={routing_key} row_id={row_id}")
                rmq.close()
            conn.close()
        except Exception as e:
            log.error(f"action=outbox_error error={e}")

# ── Queue declarations ───────────────────────────────────────────────────────
def _declare_queues(ch):
    ch.exchange_declare(exchange="deploypulse.dlx",    exchange_type="direct", durable=True)
    ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic",  durable=True)

    for q in ("approval_queue.dlq", "notification.events.dlq", "audit.events.dlq"):
        ch.queue_declare(queue=q, durable=True)
        ch.queue_bind(queue=q, exchange="deploypulse.dlx", routing_key=q)

    ch.queue_declare(
        queue="approval_queue", durable=True,
        arguments={"x-dead-letter-exchange":    "deploypulse.dlx",
                   "x-dead-letter-routing-key": "approval_queue.dlq"},
    )

    for queue_name, dlq_key in [
        ("notification.events", "notification.events.dlq"),
        ("audit.events",        "audit.events.dlq"),
    ]:
        ch.queue_declare(
            queue=queue_name, durable=True,
            arguments={"x-dead-letter-exchange":    "deploypulse.dlx",
                       "x-dead-letter-routing-key": dlq_key},
        )
        ch.queue_bind(queue=queue_name, exchange="deploypulse.events", routing_key="deployment.*")

# ── Message processing ───────────────────────────────────────────────────────
def process(ch, method, properties, body):
    headers        = (properties.headers or {}) if properties else {}
    delivery_count = int(headers.get("x-delivery-count", 0))

    try:
        record      = json.loads(body)
        request_id  = record.get("request_id", "unknown")
        environment = record.get("environment", "").lower()

        if environment in AUTO_APPROVE_ENVS:
            decision    = "APPROVED"
            reason      = "Auto-approved for non-production environment."
            routing_key = "deployment.approved"
        else:
            decision    = "PENDING_MANUAL_APPROVAL"
            reason      = "Production deployments require manual approval. Request queued for review."
            routing_key = "deployment.pending_manual_approval"

        outcome = {
            "request_id":   request_id,
            "service_name": record.get("service_name"),
            "environment":  environment,
            "version":      record.get("version"),
            "requester":    record.get("requester"),
            "decision":     decision,
            "reason":       reason,
        }

        write_decision_and_outbox(request_id, decision, reason, routing_key, outcome)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        log.info(f"action=decision_recorded request_id={request_id} decision={decision}")

    except Exception as e:
        log.error(f"action=process_error error={e} delivery_count={delivery_count}")
        if delivery_count < MAX_RETRIES:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        else:
            log.warning("action=max_retries_exceeded sending_to_dlq")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    init_db()
    threading.Thread(target=outbox_publisher, daemon=True).start()
    threading.Thread(target=_start_health_server, daemon=True).start()
    log.info("action=startup db_path=%s health_port=%s", APPROVAL_DB_PATH, HEALTH_PORT)

    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            _declare_queues(ch)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="approval_queue", on_message_callback=process)
            log.info("action=consuming queue=approval_queue")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_lost error={e} retrying_in=5s")
            time.sleep(5)

if __name__ == "__main__":
    main()
