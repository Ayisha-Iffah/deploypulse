from typing import Optional
from fastapi import Header, HTTPException


def require_role(*allowed_roles: str):
    """FastAPI dependency that enforces role-based access via X-DP-Role header."""
    def dependency(
        x_dp_role: Optional[str] = Header(default=None),
        x_dp_user: Optional[str] = Header(default=None),
    ):
        if not x_dp_role or x_dp_role not in allowed_roles:
            raise HTTPException(
                status_code=403,
                detail=f"Access denied. Required role: {list(allowed_roles)}. Got: {x_dp_role!r}",
            )
        return {"role": x_dp_role, "username": x_dp_user or "anonymous"}
    return dependency
