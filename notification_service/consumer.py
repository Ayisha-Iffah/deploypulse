import json
import os
import time

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")


def process(ch, method, _props, body):
    outcome = json.loads(body)
    request_id = outcome.get("request_id")
    requester = outcome.get("requester")
    decision = outcome.get("decision")
    reason = outcome.get("reason")
    service = outcome.get("service_name")
    env = outcome.get("environment")

    # Simulate email/Slack notification
    print(
        f"[Notification] → {requester} | Request {request_id} | "
        f"Service: {service} ({env}) | Decision: {decision} | {reason}"
    )

    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue="notification_queue", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="notification_queue", on_message_callback=process)
            print("[Notification Service] Waiting for messages...")
            ch.start_consuming()
        except Exception as e:
            print(f"[Notification Service] Error: {e}. Retrying in 5s...")
            time.sleep(5)


if __name__ == "__main__":
    main()
