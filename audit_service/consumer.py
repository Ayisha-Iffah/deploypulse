import json
import os
import sqlite3
import time
from datetime import datetime, timezone

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
DB_PATH = "/app/data/audit.db"


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL,
            service_name TEXT,
            environment TEXT,
            version TEXT,
            requester TEXT,
            decision TEXT,
            reason TEXT,
            timestamp TEXT NOT NULL
        )"""
    )
    conn.commit()
    return conn


def process(ch, method, _props, body):
    outcome = json.loads(body)
    now = datetime.now(timezone.utc).isoformat()

    conn = get_db()
    conn.execute(
        """INSERT INTO audit_log
           (request_id, service_name, environment, version, requester, decision, reason, timestamp)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            outcome.get("request_id"),
            outcome.get("service_name"),
            outcome.get("environment"),
            outcome.get("version"),
            outcome.get("requester"),
            outcome.get("decision"),
            outcome.get("reason"),
            now,
        ),
    )
    conn.commit()
    conn.close()

    print(f"[Audit] Logged {outcome.get('request_id')} → {outcome.get('decision')} at {now}")
    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue="audit_queue", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="audit_queue", on_message_callback=process)
            print("[Audit Service] Waiting for messages...")
            ch.start_consuming()
        except Exception as e:
            print(f"[Audit Service] Error: {e}. Retrying in 5s...")
            time.sleep(5)


if __name__ == "__main__":
    main()
