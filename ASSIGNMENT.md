# Scalable Services Assignment-2 — DeployPulse

## Part 1

### Core Principle (four lines)

**Principle.** Single Responsibility — every microservice owns exactly one concern, one data store, and one API contract.

**Why it matters for this domain.** DeployPulse is a deployment-governance platform where correctness and auditability are non-negotiable. If validation logic lived inside the approval service, a rules-engine bug would silently corrupt audit records too; a monolith failure would take every capability offline simultaneously. Separating concerns means a broken notification channel can never block an approval, and an auditor can trust the audit store because only one service ever writes to it.

**Where it is implemented.** request_service owns the HTTP API and request lifecycle (SQLite `requests.db`); validation_service enforces freeze-window and service-lock rules via gRPC (stateless); approval_service routes auto/manual decisions and publishes via the outbox pattern (SQLite `approval.db`); audit_service records every event to a tamper-evident log (SQLite `audit.db`); notification_service delivers developer alerts (stateless consumer).

**How it is demonstrated.** Run `docker compose up --build`, then `docker stop deploypulse-notification_service-1`. Deployment requests continue to flow, approval decisions still work, and audit records are still written. Only notifications degrade — proving that failure is contained to the single service that owns that concern.

---

### Service Table

| Service | Single Responsibility | Own Data Store | Documented API | `/health` endpoint |
|---|---|---|---|---|
| **request_service** | Accepts deployment requests, enforces RBAC, drives the state machine (SUBMITTED → COMPLETED) | SQLite `requests.db` — tables: `requests`, `status_history`, `freeze_windows`, `service_locks` | REST — FastAPI Swagger at `http://localhost:8001/docs` | `GET /health` → `{"status":"ok"}` |
| **validation_service** | Checks freeze windows, service-conflict locks, and SAP landscape prerequisites | Stateless (rules read from env vars at startup) | gRPC — `deploypulse.ValidationService/ValidateDeployment` (proto at `proto/validation.proto`) + standard gRPC Health protocol | gRPC `grpc.health.v1.Health/Check` |
| **approval_service** | Auto-approves non-production deployments; routes production to manual approval; publishes decisions via the outbox pattern | SQLite `approval.db` — tables: `decisions`, `outbox` | RabbitMQ consumer on `approval_queue`; publishes to `deploypulse.events` topic exchange | `GET /health` (port 8080) → `{"status":"ok"}` |
| **audit_service** | Persists a tamper-evident record of every deployment event | SQLite `audit.db` — table: `audit_log` | RabbitMQ consumer on `audit.events` queue | `GET /health` (port 8081) → `{"status":"ok"}` |
| **notification_service** | Delivers developer alerts (simulates email/Slack) for every deployment event | Stateless — no persistence needed | RabbitMQ consumer on `notification.events` queue | `GET /health` (port 8082) → `{"status":"ok"}` |

---

## Microservices Principle

**Single Responsibility** — each service does one thing and owns the data that belongs to that thing.

---

## Architecture Components (at least two required)

| Component | Implementation |
|---|---|
| **Message Queue** | RabbitMQ with a topic exchange (`deploypulse.events`) and a direct Dead-Letter Exchange (`deploypulse.dlx`). The approval service, notification service, and audit service all subscribe independently — fan-out without coupling. |
| **Circuit Breaker** | `pybreaker.CircuitBreaker` in `request_service` wraps every gRPC call to `validation_service`. After 3 consecutive failures the circuit opens and returns HTTP 503 immediately (instead of timing out). It automatically attempts to close after 30 s. State is visible at `GET /health/circuit-breaker`. |

---

## Service Communication Justification

| Interaction | Type | Reason |
|---|---|---|
| Browser → request_service | REST (HTTP) | Standard CRUD; human-facing API, easy to test with curl/Swagger |
| request_service → validation_service | gRPC (synchronous) | Schema-bound contract; developer needs an instant pass/fail before the request is queued |
| request_service → approval_queue | AMQP direct exchange | Approval is asynchronous — the approver acts in their own time |
| approval_service → deploypulse.events | AMQP topic exchange | Fan-out: notification and audit subscribe to the same events independently |
| approval_service → SQLite outbox | Outbox pattern | Atomic write + publish; prevents lost messages on crash |
| request_service → Dashboard | SSE (`/v1/events`) | Real-time push without polling; reduces HTTP overhead |

---

## Docker

### Build & run locally (development)
```bash
docker compose up --build
```

### Push images to a registry (required for Kubernetes)
```bash
# Replace 'deploypulse' with your Docker Hub username or registry prefix
docker compose build
docker compose push
```

### Why Docker simplifies deployment

| Without Docker | With Docker |
|---|---|
| Install Python 3.11, pip, grpcio, pika, pybreaker, RabbitMQ, nginx on every machine | `docker compose up --build` — one command on any machine |
| Manage five different process supervisors and log files | Each service is a container; `docker compose logs -f` tails all |
| Port conflicts between local dev, CI, and staging | Each Compose file maps ports explicitly; environments are isolated |
| "Works on my machine" — dependency version drift | Dockerfile pins every version; reproducible anywhere |

---

## Kubernetes Deployment

All manifests live in `k8s/`. Apply in order:

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/pvcs.yaml
kubectl apply -f k8s/rabbitmq.yaml
kubectl apply -f k8s/validation-service.yaml
kubectl apply -f k8s/request-service.yaml
kubectl apply -f k8s/approval-service.yaml
kubectl apply -f k8s/notification-service.yaml
kubectl apply -f k8s/audit-service.yaml
kubectl apply -f k8s/dashboard.yaml
```

Access the application:
- Dashboard: `http://<node-ip>:30090`
- Request Service API: `http://<node-ip>:30001/docs`

---

## Failure Demonstrations

### 1. Circuit Breaker — validation_service goes down

```bash
# 1. Bring up the stack
docker compose up --build -d

# 2. Check circuit is closed
curl http://localhost:8001/health/circuit-breaker
# → {"state": "closed", "fail_counter": 0}

# 3. Kill the validation service
docker stop deploypulse-validation_service-1

# 4. Submit 3+ requests — each gRPC call fails and increments the counter
curl -s -X POST http://localhost:8001/v1/requests \
  -H "Content-Type: application/json" \
  -H "X-DP-User: developer" -H "X-DP-Role: developer" \
  -d '{"service_name":"svc","environment":"dev","version":"1.0","requester":"dev"}'
# (repeat 3 times)

# 5. Circuit opens — 4th request gets 503 immediately without waiting for gRPC timeout
curl http://localhost:8001/health/circuit-breaker
# → {"state": "open", "fail_counter": 3}

# 6. Restart validation service — circuit moves to half-open, then closes on success
docker start deploypulse-validation_service-1
# wait 30 s
curl http://localhost:8001/health/circuit-breaker
# → {"state": "closed", "fail_counter": 0}
```

### 2. Kubernetes Self-Healing

```bash
# 1. List pods
kubectl get pods -n deploypulse

# 2. Kill the notification-service pod
kubectl delete pod -n deploypulse -l app=notification-service

# 3. Kubernetes immediately restarts it (restartPolicy: Always)
kubectl get pods -n deploypulse -w
# notification-service-<hash>   0/1   Terminating   → Running
# notification-service-<newid>  1/1   Running
```

The Deployment's `replicas: 1` and `restartPolicy: Always` guarantee the pod is rescheduled. Liveness probes on each service ensure a hanging container is killed and restarted automatically.
