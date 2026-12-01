from datetime import datetime, timezone
from typing import Optional

VALID_TRANSITIONS: dict[str, set[str]] = {
    "SUBMITTED":               {"VALIDATING", "CANCELLED"},
    "VALIDATING":              {"VALIDATION_FAILED", "PENDING_MANUAL_APPROVAL", "PENDING_APPROVAL", "CANCELLED"},
    "VALIDATION_FAILED":       {"CANCELLED"},
    "PENDING_MANUAL_APPROVAL": {"APPROVED", "REJECTED", "CANCELLED"},
    "PENDING_APPROVAL":        {"APPROVED", "REJECTED", "CANCELLED"},
    "APPROVED":                {"DEPLOYING", "CANCELLED"},
    "DEPLOYING":               {"COMPLETED", "DEPLOYMENT_FAILED"},
    "COMPLETED":               set(),
    "DEPLOYMENT_FAILED":       {"CANCELLED"},
    "REJECTED":                set(),
    "CANCELLED":               set(),
    # Legacy backward-compat statuses
    "REJECTED_VALIDATION":     set(),
    "REJECTED_APPROVAL":       set(),
    "QUEUE_ERROR":             set(),
}

TERMINAL_STATUSES = {"COMPLETED", "DEPLOYMENT_FAILED", "REJECTED", "CANCELLED",
                     "REJECTION_FAILED", "REJECTED_VALIDATION", "REJECTED_APPROVAL"}


def can_transition(current: str, target: str) -> bool:
    return target in VALID_TRANSITIONS.get(current, set())


def transition(record: dict, new_status: str, actor: Optional[str] = None,
               comment: Optional[str] = None, **extra_fields) -> dict:
    if not can_transition(record["status"], new_status):
        raise ValueError(f"Invalid transition: {record['status']} → {new_status}")
    updated = dict(record)
    updated["status"]     = new_status
    updated["updated_at"] = datetime.now(timezone.utc).isoformat()
    updated.update(extra_fields)
    return updated, {"from_status": record["status"], "to_status": new_status,
                     "actor": actor or "system", "comment": comment or ""}
