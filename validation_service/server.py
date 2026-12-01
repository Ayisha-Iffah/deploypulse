import concurrent.futures
import logging
import os
from datetime import datetime, timezone

import grpc
from grpc_health.v1 import health_pb2, health_pb2_grpc
from grpc_health.v1.health import HealthServicer

import validation_pb2
import validation_pb2_grpc

# ── Structured logging ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","service":"validation_service","msg":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

# ── Rules (env-configurable) ────────────────────────────────────────────────
# Format: "HH-HH" pairs comma-separated, e.g. "22-24,0-4"
_raw_fw = os.getenv("FREEZE_WINDOWS", "22-24,0-4")
FREEZE_WINDOWS = [
    (int(p.split("-")[0]), int(p.split("-")[1]))
    for p in _raw_fw.split(",") if "-" in p
]

_raw_cs = os.getenv("CONFLICT_SERVICES", "payment-service")
CONFLICT_SERVICES = {s.strip() for s in _raw_cs.split(",") if s.strip()}

log.info(f"freeze_windows={FREEZE_WINDOWS} conflict_services={CONFLICT_SERVICES}")


class ValidationServicer(validation_pb2_grpc.ValidationServiceServicer):
    def ValidateDeployment(self, request, context):
        now = datetime.now(timezone.utc)
        now_hour = now.hour

        log.info(
            f"action=validate request_id={request.request_id} "
            f"service={request.service_name} env={request.environment}"
        )

        # Freeze window check (production only)
        if request.environment.lower() == "production":
            for start, end in FREEZE_WINDOWS:
                in_window = (start <= now_hour < end) if start < end else (now_hour >= start or now_hour < end)
                if in_window:
                    reason = (
                        f"Production deployment blocked: freeze window active "
                        f"({start:02d}:00–{end:02d}:00 UTC)."
                    )
                    log.warning(f"action=blocked reason=freeze_window request_id={request.request_id}")
                    return validation_pb2.ValidationResponse(valid=False, reason=reason)

        # Conflict lock check
        if request.service_name in CONFLICT_SERVICES:
            reason = f"Service '{request.service_name}' is currently locked due to an active conflict."
            log.warning(f"action=blocked reason=conflict_lock service={request.service_name}")
            return validation_pb2.ValidationResponse(valid=False, reason=reason)

        log.info(f"action=approved request_id={request.request_id}")
        return validation_pb2.ValidationResponse(valid=True, reason="All checks passed.")


def serve():
    server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=10))
    validation_pb2_grpc.add_ValidationServiceServicer_to_server(ValidationServicer(), server)

    # gRPC standard health protocol
    health_servicer = HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    health_servicer.set("deploypulse.ValidationService", health_pb2.HealthCheckResponse.SERVING)

    server.add_insecure_port("[::]:50051")
    server.start()
    log.info("Validation Service listening on port 50051")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
