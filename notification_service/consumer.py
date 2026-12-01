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
    delivery_count = (properties.headers or {}).get("x-delivery-count", 0) if properties.headers else 0
    try:
        outcome    = json.loads(body)
        request_id = outcome.get("request_id")
        requester  = outcome.get("requester")
        decision   = outcome.get("decision")
        reason     = outcome.get("reason")
        service    = outcome.get("service_name")
        env        = outcome.get("environment")

        log.info(
            f"action=notify request_id={request_id} requester={requester} "
            f"service={service} env={env} decision={decision} reason={reason!r}"
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        log.error(f"action=process_error error={e}")
        requeue = delivery_count < MAX_RETRIES
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=requeue)


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn   = pika.BlockingConnection(params)
            ch     = conn.channel()
            ch.queue_declare(queue="notification_queue", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="notification_queue", on_message_callback=process)
            log.info("Waiting for messages on notification_queue")
            ch.start_consuming()
        except Exception as e:
            log.error(f"action=connection_error error={e} retry_in=5s")
            time.sleep(5)


if __name__ == "__main__":
    main()
