# DeployPulse — Architecture

## Service Map

```
                          ┌─────────────────────────────────────────────────────────┐
                          │                   Docker Network                        │
                          │                                                         │
 Browser / curl           │   ┌──────────────────────────────────────────────────┐  │
      │                   │   │          request_service  :8001                  │  │
      │  REST (HTTP)       │   │                                                  │  │
      └──────────────────►│   │  • FastAPI REST API                              │  │
                          │   │  • SQLite (requests + status_history             │  │
                          │   │           + freeze_windows + service_locks)      │  │
                          │   │  • State machine (SUBMITTED→…→COMPLETED)         │  │
                          │   │  • Rate limiter (slowapi)                        │  │
                          │   │  • SSE /v1/events (real-time push)               │  │
                          │   │  • Background: deployment simulator              │  │
                          │   │  • Background: approval event consumer           │  │
                          │   └────┬──────────────────────────┬───────────────── ┘  │
                          │        │ gRPC (sync)              │ AMQP (async)        │
                          │        ▼                          ▼                     │
                          │  ┌────────────────┐    ┌──────────────────────────────┐│
                          │  │validation_svc  │    │         RabbitMQ :5672       ││
                          │  │   :50051       │    │                              ││
                          │  │                │    │  Exchanges:                  ││
                          │  │ • Freeze window│    │  • deploypulse.events (topic)││
                          │  │   checks       │    │  • deploypulse.dlx (DLX)     ││
                          │  │ • Service lock │    │                              ││
                          │  │   checks       │    │  Queues:                     ││
                          │  └────────────────┘    │  • approval_queue            ││
                          │                        │  • notification.events       ││
                          │                        │  • audit.events              ││
                          │                        │  • *.dlq (dead-letter)       ││
                          │                        └──┬────────────┬─────────────┘│
                          │                           │            │              │
                          │             approval_queue│            │ deploypulse  │
                          │                           ▼            │   .events    │
                          │                  ┌────────────────┐    │              │
                          │                  │ approval_svc   │    │              │
                          │                  │                │    │              │
                          │                  │ • Auto-approve │    │              │
                          │                  │   non-prod     │    │              │
                          │                  │ • Route prod → │    │              │
                          │                  │   PENDING_     │    │              │
                          │                  │   MANUAL_      │    │              │
                          │                  │   APPROVAL     │    │              │
                          │                  │ • Outbox       │    │              │
                          │                  │   pattern      │────►              │
                          │                  │   (SQLite)     │    │              │
                          │                  └────────────────┘    │              │
                          │                                        │              │
                          │                            ┌───────────┴──────────┐   │
                          │                            │                      │   │
                          │                            ▼                      ▼   │
                          │                  ┌──────────────────┐  ┌──────────────────┐│
                          │                  │notification_svc  │  │  audit_svc       ││
                          │                  │                  │  │                  ││
                          │                  │ • Logs alerts    │  │ • SQLite audit   ││
                          │                  │   (simulates     │  │   trail          ││
                          │                  │   email/Slack)   │  │ • Every event    ││
                          │                  └──────────────────┘  │   recorded       ││
                          │                                        └──────────────────┘│
                          │                                                         │
                          │   ┌──────────────────────────────────────────────────┐  │
                          │   │        dashboard  :8080  (nginx static)          │  │
                          │   │  • login.html   — session auth (localStorage)    │  │
                          │   │  • index.html   — sidebar layout, stat cards     │  │
                          │   │  • SSE EventSource → /v1/events                  │  │
                          │   │  • RBAC: developer / approver / admin            │  │
                          │   └──────────────────────────────────────────────────┘  │
                          └─────────────────────────────────────────────────────────┘
```

## Deployment Lifecycle State Machine

```
SUBMITTED
    │
    ▼
VALIDATING ──(fail)──► VALIDATION_FAILED
    │
    ├─(production)──► PENDING_MANUAL_APPROVAL ──(approve)──► APPROVED
    │                        │                   (reject)──► REJECTED
    │                        └─────────────────(cancel)───► CANCELLED
    │
    └─(non-prod)───► PENDING_APPROVAL ──(auto-approve)──► APPROVED
                           └────────────────(cancel)────► CANCELLED

APPROVED ──► DEPLOYING ──(90%)──► COMPLETED
                        └─(10%)─► DEPLOYMENT_FAILED

Any live state ──► CANCELLED
```

## Communication Justification

| Interaction                      | Type         | Reason                                                             |
|----------------------------------|--------------|--------------------------------------------------------------------|
| Browser → Request Service        | REST         | Standard CRUD; human-facing API                                    |
| Request → Validation Service     | gRPC         | Synchronous, schema-bound, low-latency — developer needs instant pass/fail |
| Request → Approval Queue         | AMQP direct  | Approval is async — approver acts in their own time                |
| Approval → deploypulse.events    | AMQP topic   | Fan-out; notification + audit subscribe to same events             |
| Request → Dashboard              | SSE          | Real-time push avoids polling; reduces HTTP overhead               |
| Approval outbox → DB → exchange  | Outbox pattern | Atomic write + publish; prevents lost messages on crash          |

## Data Stores

| Service              | Store                   | Tables                                      |
|----------------------|-------------------------|---------------------------------------------|
| request_service      | SQLite (requests.db)    | requests, status_history, freeze_windows, service_locks |
| approval_service     | SQLite (approval.db)    | decisions, outbox                           |
| audit_service        | SQLite (audit.db)       | audit_events                                |

## Key Ports

| Port  | Service                              |
|-------|--------------------------------------|
| 8080  | Dashboard (nginx)                    |
| 8001  | Request Service REST API             |
| 50051 | Validation Service gRPC              |
| 5672  | RabbitMQ AMQP                        |
| 15672 | RabbitMQ Management UI               |
