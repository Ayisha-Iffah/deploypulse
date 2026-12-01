import uuid
import json
from datetime import datetime, timezone
from typing import Optional

import grpc
import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import os

import validation_pb2
import validation_pb2_grpc

app = FastAPI(title="DeployPulse - Request Service")

REQUESTS: dict = {}

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
VALIDATION_HOST = os.getenv("VALIDATION_HOST", "localhost")
VALIDATION_PORT = os.getenv("VALIDATION_PORT", "50051")


class DeploymentRequest(BaseModel):
    service_name: str
    environment: str
    version: str
    requester: str
    notes: Optional[str] = ""


class DeploymentRequestOut(BaseModel):
    request_id: str
    service_name: str
    environment: str
    version: str
    requester: str
    notes: str
    status: str
    created_at: str


def publish_to_queue(queue: str, message: dict):
    params = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue=queue, durable=True)
    ch.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()


@app.post("/requests", response_model=DeploymentRequestOut, status_code=201)
def submit_request(payload: DeploymentRequest):
    request_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()

    # Validate synchronously via gRPC
    channel = grpc.insecure_channel(f"{VALIDATION_HOST}:{VALIDATION_PORT}")
    stub = validation_pb2_grpc.ValidationServiceStub(channel)
    try:
        resp = stub.ValidateDeployment(
            validation_pb2.ValidationRequest(
                request_id=request_id,
                environment=payload.environment,
                service_name=payload.service_name,
                requested_at=now,
            ),
            timeout=5,
        )
    except grpc.RpcError as e:
        raise HTTPException(status_code=503, detail=f"Validation service unavailable: {e}")

    if not resp.valid:
        REQUESTS[request_id] = {
            "request_id": request_id,
            "service_name": payload.service_name,
            "environment": payload.environment,
            "version": payload.version,
            "requester": payload.requester,
            "notes": payload.notes or "",
            "status": "REJECTED_VALIDATION",
            "created_at": now,
        }
        raise HTTPException(status_code=422, detail=f"Validation failed: {resp.reason}")

    record = {
        "request_id": request_id,
        "service_name": payload.service_name,
        "environment": payload.environment,
        "version": payload.version,
        "requester": payload.requester,
        "notes": payload.notes or "",
        "status": "PENDING_APPROVAL",
        "created_at": now,
    }
    REQUESTS[request_id] = record

    # Publish to approval queue asynchronously
    publish_to_queue("approval_queue", record)

    return record


@app.get("/requests", response_model=list[DeploymentRequestOut])
def list_requests():
    return list(REQUESTS.values())


@app.get("/requests/{request_id}", response_model=DeploymentRequestOut)
def get_request(request_id: str):
    rec = REQUESTS.get(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    return rec


@app.patch("/requests/{request_id}/status")
def update_status(request_id: str, status: str):
    rec = REQUESTS.get(request_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Request not found")
    rec["status"] = status
    return rec
