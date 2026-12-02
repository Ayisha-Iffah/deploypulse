# DeployPulse

**Enterprise Deployment Governance Platform** — inspired by SAP Solution Manager and ServiceNow Change Management.

Developers submit deployment requests through a central platform. The system automatically validates against freeze windows and service conflicts, routes for approval, notifies the developer of the outcome, and maintains a full audit trail — eliminating manual email chains and reducing deployment errors.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for a full ASCII diagram and state machine.

```
Developer  →  Request Service (REST :8001)
                  ↓ gRPC (sync)
           Validation Service (:50051)
                  ↓ AMQP approval_queue (non-prod) / PENDING_MANUAL_APPROVAL (prod)
           Approval Service  →  deploypulse.events (topic exchange)
                  ↓                    ↓
           Notification Service    Audit Service (SQLite)
                  ↓
           Dashboard SSE ← /v1/events (real-time push)
```

| Service              | Role                                                       | Protocol        |
|----------------------|------------------------------------------------------------|-----------------|
| Request Service      | Submit, list, approve, reject, cancel deployment requests  | REST (FastAPI)  |
| Validation Service   | Checks freeze windows and service conflict locks           | gRPC (sync)     |
| Approval Service     | Auto-approves non-prod; routes prod to manual approval     | RabbitMQ consumer |
| Notification Service | Logs developer alerts (simulates email/Slack)              | RabbitMQ consumer |
| Audit Service        | Persists every decision to SQLite with timestamps          | RabbitMQ consumer |
| Dashboard            | Sidebar UI with RBAC, stat cards, real-time SSE updates    | nginx static    |

## Quick Start

```bash
docker compose up --build
```

| URL                              | Service                             |
|----------------------------------|-------------------------------------|
| http://localhost:8080            | Dashboard (login: admin/admin123)   |
| http://localhost:8001/docs       | Request Service Swagger UI          |
| http://localhost:8001/v1/stats   | Deployment statistics               |
| http://localhost:8001/health/detailed | Dependency health check        |
| http://localhost:15672           | RabbitMQ Management (deploypulse / deploypulse_secret) |

## Demo Accounts

| Username    | Password       | Role      |
|-------------|----------------|-----------|
| admin       | admin123       | Admin     |
| approver    | approver2024   | Approver  |
| developer   | dev2024        | Developer |

## Environment Variables

| Variable            | Service          | Default                             | Description                               |
|---------------------|------------------|-------------------------------------|-------------------------------------------|
| `RABBITMQ_URL`      | request, approval, notification, audit | `amqp://guest:guest@localhost:5672/` | Full AMQP connection URL |
| `RABBITMQ_USER`     | docker-compose   | `deploypulse`                       | RabbitMQ username (used by compose)       |
| `RABBITMQ_PASS`     | docker-compose   | `deploypulse_secret`                | RabbitMQ password (used by compose)       |
| `VALIDATION_HOST`   | request_service  | `localhost`                         | gRPC host for validation_service          |
| `VALIDATION_PORT`   | request_service  | `50051`                             | gRPC port for validation_service          |
| `DB_PATH`           | request_service  | `/app/data/requests.db`             | SQLite path; use `:memory:` for tests     |
| `APPROVAL_DB_PATH`  | approval_service | `/app/data/approval.db`             | SQLite path for decisions + outbox        |
| `RATE_LIMIT`        | request_service  | `30/minute`                         | slowapi rate limit per IP                 |
| `FREEZE_WINDOWS`    | request_service, validation_service | `22-24,0-4`          | Comma-separated `start-end` hour ranges   |
| `CONFLICT_SERVICES` | request_service, validation_service | `payment-service`    | Comma-separated service names to block    |

## Running Tests

```bash
pip install -r request_service/requirements.txt
python -m pytest tests/ -v
```

## Load Testing

```bash
pip install locust
locust -f locustfile.py --host http://localhost:8001
# Open http://localhost:8089 — set users=20, spawn rate=5
```

## Demo Flow

1. Log in as **developer** → submit a `production` request → status shows `PENDING_MANUAL_APPROVAL`
2. Log in as **approver** → Pending Approval tab → approve the request → watch it transition `DEPLOYING → COMPLETED`
3. Log in as **admin** → Admin tab → add a freeze window covering current hour → submit request → `VALIDATION_FAILED`
4. Submit a `dev` request → auto-approved by approval_service → `DEPLOYING → COMPLETED`

## Tech Stack

| Layer         | Tool                        |
|---------------|-----------------------------|
| Services      | Python + FastAPI             |
| gRPC          | grpcio + protobuf            |
| Message Queue | RabbitMQ (topic exchange + DLX) |
| Database      | SQLite per service           |
| Orchestration | Docker Compose               |
| Dashboard     | HTML + nginx + SSE           |
| Load Testing  | Locust                       |

## Group

**NexusCore**
