import json
import os
import time

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

# Environments that require manual approval (auto-reject non-whitelisted envs here)
AUTO_APPROVE_ENVS = {"staging", "dev", "qa"}


def process(ch, method, _props, body):
    record = json.loads(body)
    env = record.get("environment", "").lower()
    service = record.get("service_name", "")
    requester = record.get("requester", "")

    approved = env in AUTO_APPROVE_ENVS
    decision = "APPROVED" if approved else "REJECTED_APPROVAL"
    reason = (
        "Auto-approved for non-production environment."
        if approved
        else f"Production deployments require manual approval. Auto-rejected for '{env}'."
    )

    outcome = {
        "request_id": record["request_id"],
        "service_name": service,
        "environment": env,
        "version": record.get("version"),
        "requester": requester,
        "decision": decision,
        "reason": reason,
    }

    print(f"[Approval] {record['request_id']} → {decision}: {reason}")

    params = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(params)
    out_ch = conn.channel()
    for queue in ("notification_queue", "audit_queue"):
        out_ch.queue_declare(queue=queue, durable=True)
        out_ch.basic_publish(
            exchange="",
            routing_key=queue,
            body=json.dumps(outcome),
            properties=pika.BasicProperties(delivery_mode=2),
        )
    conn.close()

    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue="approval_queue", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="approval_queue", on_message_callback=process)
            print("[Approval Service] Waiting for messages...")
            ch.start_consuming()
        except Exception as e:
            print(f"[Approval Service] Error: {e}. Retrying in 5s...")
            time.sleep(5)


if __name__ == "__main__":
    main()
