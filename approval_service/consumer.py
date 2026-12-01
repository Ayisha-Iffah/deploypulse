import json
import logging
import os
import time

import pika
import requests as http

# ── Structured logging ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"approval_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

RABBITMQ_URL        = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
REQUEST_SERVICE_URL = os.getenv("REQUEST_SERVICE_URL", "http://request_service:8001")
AUTO_APPROVE_ENVS   = {"staging", "dev", "qa"}
MAX_RETRIES         = 3  # nack after this many delivery attempts → goes to DLQ


def _sync_status(request_id: str, status: str) -> None:
    """Call back to Request Service to update the request status."""
    url = f"{REQUEST_SERVICE_URL}/v1/requests/{request_id}/status"
    try:
        resp = http.patch(url, params={"status": status}, timeout=5)
        resp.raise_for_status()
        log.info(f"action=status_synced request_id={request_id} status={status}")
    except Exception as e:
        log.error(f"action=status_sync_failed request_id={request_id} status={status} error={e}")


def _declare_queues(ch):
    """Declare queues. DLX applies only to approval_queue (owned here);
    outgoing queues are declared plain to match their consuming services."""
    ch.exchange_declare(exchange="deploypulse.dlx", exchange_type="direct", durable=True)

    ch.queue_declare(queue="approval_queue.dlq", durable=True)
    ch.queue_bind(queue="approval_queue.dlq", exchange="deploypulse.dlx", routing_key="approval_queue.dlq")

    ch.queue_declare(
        queue="approval_queue",
        durable=True,
        arguments={
            "x-dead-letter-exchange":    "deploypulse.dlx",
            "x-dead-letter-routing-key": "approval_queue.dlq",
        },
    )

    # Declared plain — consumers (notification/audit services) own these queues
    ch.queue_declare(queue="notification_queue", durable=True)
    ch.queue_declare(queue="audit_queue", durable=True)


def process(ch, method, properties, body):
    delivery_count = (properties.headers or {}).get("x-delivery-count", 0) if properties.headers else 0

    try:
        record    = json.loads(body)
        env       = record.get("environment", "").lower()
        service   = record.get("service_name", "")
        requester = record.get("requester", "")

        approved = env in AUTO_APPROVE_ENVS
        decision = "APPROVED" if approved else "REJECTED_APPROVAL"
        reason   = (
            "Auto-approved for non-production environment."
            if approved
            else f"Production deployments require manual approval. Auto-rejected for '{env}'."
        )

        outcome = {
            "request_id":   record["request_id"],
            "service_name": service,
            "environment":  env,
            "version":      record.get("version"),
            "requester":    requester,
            "decision":     decision,
            "reason":       reason,
        }

        log.info(
            f"action=decision request_id={record['request_id']} "
            f"decision={decision} env={env} service={service}"
        )

        # Sync status back to Request Service so dashboard reflects outcome
        _sync_status(record["request_id"], decision)

        # Publish to notification and audit queues
        out_ch = ch.connection.channel()
        for queue in ("notification_queue", "audit_queue"):
            out_ch.basic_publish(
                exchange="",
                routing_key=queue,
                body=json.dumps(outcome),
                properties=pika.BasicProperties(delivery_mode=2),
            )
        out_ch.close()

        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        log.error(f"action=process_error error={e} delivery_count={delivery_count}")
        # Nack without requeue after MAX_RETRIES — goes to DLQ
        requeue = delivery_count < MAX_RETRIES
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=requeue)
        if not requeue:
            log.error(f"action=sent_to_dlq error={e}")


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            _declare_queues(ch)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="approval_queue", on_message_callback=process)
            log.info("Waiting for messages on approval_queue")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_error error={e} retry_in=5s")
            time.sleep(5)


if __name__ == "__main__":
    main()



def _declare_queues(ch):
    """Declare queues. DLX applies only to approval_queue (owned here);
    outgoing queues are declared plain to match their consuming services."""
    ch.exchange_declare(exchange="deploypulse.dlx", exchange_type="direct", durable=True)

    ch.queue_declare(queue="approval_queue.dlq", durable=True)
    ch.queue_bind(queue="approval_queue.dlq", exchange="deploypulse.dlx", routing_key="approval_queue.dlq")

    ch.queue_declare(
        queue="approval_queue",
        durable=True,
        arguments={
            "x-dead-letter-exchange":    "deploypulse.dlx",
            "x-dead-letter-routing-key": "approval_queue.dlq",
        },
    )

    # Declared plain — consumers (notification/audit services) own these queues
    ch.queue_declare(queue="notification_queue", durable=True)
    ch.queue_declare(queue="audit_queue", durable=True)


def process(ch, method, properties, body):
    delivery_count = (properties.headers or {}).get("x-delivery-count", 0) if properties.headers else 0

    try:
        record   = json.loads(body)
        env      = record.get("environment", "").lower()
        service  = record.get("service_name", "")
        requester = record.get("requester", "")

        approved = env in AUTO_APPROVE_ENVS
        decision = "APPROVED" if approved else "REJECTED_APPROVAL"
        reason   = (
            "Auto-approved for non-production environment."
            if approved
            else f"Production deployments require manual approval. Auto-rejected for '{env}'."
        )

        outcome = {
            "request_id":   record["request_id"],
            "service_name": service,
            "environment":  env,
            "version":      record.get("version"),
            "requester":    requester,
            "decision":     decision,
            "reason":       reason,
        }

        log.info(
            f"action=decision request_id={record['request_id']} "
            f"decision={decision} env={env} service={service}"
        )

        # Reuse the same connection for publishing (use a fresh channel)
        out_ch = ch.connection.channel()
        for queue in ("notification_queue", "audit_queue"):
            out_ch.basic_publish(
                exchange="",
                routing_key=queue,
                body=json.dumps(outcome),
                properties=pika.BasicProperties(delivery_mode=2),
            )
        out_ch.close()

        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        log.error(f"action=process_error error={e} delivery_count={delivery_count}")
        # Nack without requeue after MAX_RETRIES — goes to DLQ
        requeue = delivery_count < MAX_RETRIES
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=requeue)
        if not requeue:
            log.error(f"action=sent_to_dlq error={e}")


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            _declare_queues(ch)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="approval_queue", on_message_callback=process)
            log.info("Waiting for messages on approval_queue")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_error error={e} retry_in=5s")
            time.sleep(5)


if __name__ == "__main__":
    main()
