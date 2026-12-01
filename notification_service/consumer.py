import json
import logging
import os
import time

import pika

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"notification_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
MAX_RETRIES  = 3


def process(ch, method, properties, body):
    headers        = (properties.headers or {}) if properties else {}
    delivery_count = int(headers.get("x-delivery-count", 0))
    correlation_id = headers.get("x-correlation-id") or (properties.correlation_id if properties else None) or "unknown"
    try:
        outcome    = json.loads(body)
        request_id = outcome.get("request_id")
        requester  = outcome.get("requester")
        decision   = outcome.get("decision")
        reason     = outcome.get("reason")
        service    = outcome.get("service_name")
        env        = outcome.get("environment")

        log.info(
            f"action=notify correlation_id={correlation_id} request_id={request_id} "
            f"requester={requester} service={service} env={env} decision={decision} reason={reason!r}"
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
            # Bind to topic exchange — independent copy of every deployment event
            ch.exchange_declare(exchange="deploypulse.events", exchange_type="topic", durable=True)
            ch.exchange_declare(exchange="deploypulse.dlx",    exchange_type="direct", durable=True)
            ch.queue_declare(queue="notification.events.dlq", durable=True)
            ch.queue_bind(queue="notification.events.dlq", exchange="deploypulse.dlx",
                          routing_key="notification.events.dlq")
            ch.queue_declare(
                queue="notification.events", durable=True,
                arguments={"x-dead-letter-exchange":    "deploypulse.dlx",
                           "x-dead-letter-routing-key": "notification.events.dlq"},
            )
            ch.queue_bind(queue="notification.events", exchange="deploypulse.events",
                          routing_key="deployment.*")
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="notification.events", on_message_callback=process)
            log.info("action=consuming queue=notification.events")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_error error={e} retry_in=5s")
            time.sleep(5)


if __name__ == "__main__":
    main()
