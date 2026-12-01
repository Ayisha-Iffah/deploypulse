# DeployPulse

**Enterprise Deployment Governance Platform** — inspired by SAP Solution Manager and ServiceNow Change Management.

Developers submit deployment requests through a central platform. The system automatically validates against freeze windows and service conflicts, routes for approval, notifies the developer of the outcome, and maintains a full audit trail — eliminating manual email chains and reducing deployment errors.

## Architecture

```
Developer  →  Request Service (REST :8001)
                  ↓ gRPC (sync)
           Validation Service (:50051)
                  ↓ RabbitMQ approval_queue (async)
           Approval Service
                  ↓ RabbitMQ notification_queue + audit_queue
           Notification Service  |  Audit Service (SQLite)
```

| Service              | Role                                              | Protocol        |
|----------------------|---------------------------------------------------|-----------------|
| Request Service      | Submit, list, and track deployment requests       | REST (FastAPI)  |
| Validation Service   | Checks freeze windows and service conflict locks  | gRPC (sync)     |
| Approval Service     | Auto-approves non-prod; rejects prod (async)      | RabbitMQ consumer |
| Notification Service | Logs developer alerts (simulates email/Slack)     | RabbitMQ consumer |
| Audit Service        | Persists every decision to SQLite with timestamps | RabbitMQ consumer |
| Dashboard            | HTML UI for submitting and monitoring requests    | nginx static    |

## Communication Justification

| Interaction                    | Type         | Reason                                                                 |
|-------------------------------|--------------|------------------------------------------------------------------------|
| Developer → Request Service   | REST         | Standard CRUD, human-facing API                                        |
| Request → Validation          | gRPC         | Synchronous, schema-bound, low-latency — developer needs instant pass/fail |
| Validation → Approval Queue   | Message Queue | Approval is async — approver acts in their own time                   |
| Approval → Notification       | Message Queue | Fire-and-forget, decoupled from approval logic                        |
| Approval → Audit              | Message Queue | Non-blocking — auditing must never slow down the main flow            |

## Quick Start

```bash
docker compose up --build
```

| URL                              | Service                        |
|----------------------------------|--------------------------------|
| http://localhost:8001/docs       | Request Service (Swagger UI)   |
| http://localhost:8080            | Dashboard                      |
| http://localhost:15672           | RabbitMQ Management (guest/guest) |

## Demo Flow (60 seconds)

1. POST `/requests` with `service_name`, `environment`, `version`, `requester`
2. Validation Service (gRPC) checks freeze windows and conflict locks
3. If blocked → `422` returned instantly
4. If valid → queued for approval → Approval Service auto-approves `dev/qa/staging`
5. Notification Service logs the alert
6. Audit Service records the full decision trail
7. Dashboard auto-refreshes every 10 seconds

## Tech Stack

| Layer         | Tool                        |
|---------------|-----------------------------|
| Services      | Python + FastAPI             |
| gRPC          | grpcio + protobuf            |
| Message Queue | RabbitMQ (Docker)            |
| Database      | SQLite per service           |
| Orchestration | Docker Compose               |
| Dashboard     | HTML + nginx                 |

## Group

**NexusCore**
