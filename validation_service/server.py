import concurrent.futures
from datetime import datetime, timezone

import grpc
import validation_pb2
import validation_pb2_grpc

# Freeze windows: list of (start_hour, end_hour) in UTC (24h), applied to production
FREEZE_WINDOWS = [
    (22, 24),  # 10pm–midnight UTC
    (0, 4),    # midnight–4am UTC
]

# Services currently in a conflict lock
CONFLICT_SERVICES = {"payment-service"}


class ValidationServicer(validation_pb2_grpc.ValidationServiceServicer):
    def ValidateDeployment(self, request, context):
        now_hour = datetime.now(timezone.utc).hour

        # Check freeze window for production
        if request.environment.lower() == "production":
            for start, end in FREEZE_WINDOWS:
                if start <= now_hour < end:
                    return validation_pb2.ValidationResponse(
                        valid=False,
                        reason=f"Production deployment blocked: freeze window active ({start:02d}:00–{end:02d}:00 UTC).",
                    )

        # Check conflict locks
        if request.service_name in CONFLICT_SERVICES:
            return validation_pb2.ValidationResponse(
                valid=False,
                reason=f"Service '{request.service_name}' is currently locked due to an active conflict.",
            )

        return validation_pb2.ValidationResponse(valid=True, reason="All checks passed.")


def serve():
    server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=10))
    validation_pb2_grpc.add_ValidationServiceServicer_to_server(ValidationServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    print("Validation Service listening on port 50051")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
