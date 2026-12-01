"""
DeployPulse load tests.
Run against a live request_service:
    locust -f locustfile.py --host http://localhost:8000

Headless quick smoke (100 users, 1 min):
    locust -f locustfile.py --host http://localhost:8000 \
           --headless -u 100 -r 10 --run-time 60s
"""
import random
import string
from locust import HttpUser, task, between


ENVIRONMENTS = ["dev", "qa", "staging", "production"]
SERVICES     = ["order-service", "user-service", "inventory-service", "payment-service", "shipping-service"]
REQUESTERS   = ["alice", "bob", "carol", "dave", "eve"]


def _rand_version() -> str:
    major = random.randint(1, 5)
    minor = random.randint(0, 9)
    patch = random.randint(0, 20)
    return f"v{major}.{minor}.{patch}"


def _rand_id(length: int = 8) -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=length))


class DeployPulseUser(HttpUser):
    """Simulates a typical user: submits requests and reads the list."""
    wait_time = between(0.5, 2)

    def on_start(self):
        self._submitted_ids: list[str] = []

    @task(5)
    def submit_valid_request(self):
        payload = {
            "service_name": random.choice(SERVICES),
            "environment":  random.choice(ENVIRONMENTS),
            "version":      _rand_version(),
            "requester":    random.choice(REQUESTERS),
            "notes":        f"load-test run {_rand_id()}",
        }
        with self.client.post("/v1/requests", json=payload, catch_response=True) as resp:
            if resp.status_code in (201, 422):
                # 422 = validation rejected (freeze window etc.) — both are valid outcomes
                resp.success()
                if resp.status_code == 201:
                    try:
                        rid = resp.json().get("request_id")
                        if rid:
                            self._submitted_ids.append(rid)
                            # cap list to avoid memory growth
                            if len(self._submitted_ids) > 50:
                                self._submitted_ids.pop(0)
                    except Exception:
                        pass
            else:
                resp.failure(f"Unexpected status {resp.status_code}")

    @task(3)
    def list_requests(self):
        self.client.get("/v1/requests", name="/v1/requests (list)")

    @task(2)
    def get_single_request(self):
        if not self._submitted_ids:
            return
        rid = random.choice(self._submitted_ids)
        with self.client.get(f"/v1/requests/{rid}", name="/v1/requests/{id}", catch_response=True) as resp:
            if resp.status_code in (200, 404):
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}")

    @task(1)
    def health_check(self):
        self.client.get("/health", name="/health")


class ReadHeavyUser(HttpUser):
    """Read-heavy profile — simulates the dashboard polling for updates."""
    wait_time    = between(1, 3)
    weight       = 2   # twice as many read-heavy users as writers

    @task(8)
    def list_requests(self):
        self.client.get("/v1/requests", name="/v1/requests (list)")

    @task(2)
    def health_check(self):
        self.client.get("/health", name="/health")


class InvalidInputUser(HttpUser):
    """Sends intentionally bad payloads — verifies validators hold under load."""
    wait_time = between(1, 4)
    weight    = 1

    @task
    def submit_bad_environment(self):
        payload = {
            "service_name": "test-service",
            "environment":  "hyperspace",
            "version":      "v1.0.0",
            "requester":    "attacker",
        }
        with self.client.post("/v1/requests", json=payload, name="/v1/requests (invalid env)", catch_response=True) as resp:
            if resp.status_code == 422:
                resp.success()
            else:
                resp.failure(f"Expected 422, got {resp.status_code}")

    @task
    def submit_missing_field(self):
        payload = {
            "service_name": "test-service",
            "environment":  "dev",
        }
        with self.client.post("/v1/requests", json=payload, name="/v1/requests (missing fields)", catch_response=True) as resp:
            if resp.status_code == 422:
                resp.success()
            else:
                resp.failure(f"Expected 422, got {resp.status_code}")
