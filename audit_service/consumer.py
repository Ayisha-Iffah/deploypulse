import json
import logging
import os
import sqlite3
import time
from datetime import datetime, timezone

import pika

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"audit_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
DB_PATH      = os.getenv("DB_PATH", "/app/data/audit.db")
MAX_RETRIES  = 3


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS audit_log (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id   TEXT NOT NULL,
            service_name TEXT,
            environment  TEXT,
            version      TEXT,
            requester    TEXT,
            decision     TEXT,
            reason       TEXT,
            approver     TEXT,
            event_type   TEXT,
            timestamp    TEXT NOT NULL
        )"""
    )
    conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_request_id ON audit_log (request_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_timestamp   ON audit_log (timestamp)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_environment ON audit_log (environment)")
    conn.commit()
    return conn


def process(ch, method, properties, body):
    headers        = (properties.headers or {}) if properties else {}
    delivery_count = int(headers.get("x-delivery-count", 0))
    correlation_id = headers.get("x-correlation-id") or (properties.correlation_id if properties else None) or "unknown"
    try:
        outcome    = json.loads(body)
        request_id = outcome.get("request_id")
        now        = datetime.now(timezone.utc).isoformat()

        conn = get_db()
        try:
            conn.execute(
                """INSERT OR IGNORE INTO audit_log
                   (request_id, service_name, environment, version, requester,
                    decision, reason, approver, event_type, timestamp)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    request_id,
                    outcome.get("service_name"),
                    outcome.get("environment"),
                    outcome.get("version"),
                    outcome.get("requester"),
                    outcome.get("decision"),
                    outcome.get("reason"),
                    outcome.get("approver"),
                    outcome.get("decision"),
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()

        log.info(
            f"action=audit_logged correlation_id={correlation_id} request_id={request_id} "
            f"decision={outcome.get('decision')} timestamp={now}"
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        log.error(f"action=process_error correlation_id={correlation_id} error={e}")
        requeue = delivery_count < MAX_RETRIES
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=requeue)


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
            ch.exchange_declare(exchange="deploypulse.dlx",    exchange_type="direct", durable=True)
            ch.queue_declare(queue="audit.events.dlq", durable=True)
            ch.queue_bind(queue="audit.events.dlq", exchange="deploypulse.dlx",
                          routing_key="audit.events.dlq")
            ch.queue_declare(
                queue="audit.events", durable=True,
                arguments={"x-dead-letter-exchange":    "deploypulse.dlx",
                           "x-dead-letter-routing-key": "audit.events.dlq"},
            )
            ch.queue_bind(queue="audit.events", exchange="deploypulse.events",
                          routing_key="deployment.*")
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="audit.events", on_message_callback=process)
            log.info("action=consuming queue=audit.events")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_error error={e} retry_in=5s")
            time.sleep(5)


if __name__ == "__main__":
    main()
