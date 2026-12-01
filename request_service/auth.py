import os
from typing import Optional

import jwt
from fastapi import Header, HTTPException

JWT_SECRET    = os.getenv("JWT_SECRET", "deploypulse-dev-secret-change-in-prod")
JWT_ALGORITHM = "HS256"


def require_role(*allowed_roles: str):
    """Accept either JWT Bearer token (Authorization header) or legacy X-DP-Role/X-DP-User headers."""
    def dependency(
        authorization: Optional[str] = Header(default=None),
        x_dp_role: Optional[str]     = Header(default=None),
        x_dp_user: Optional[str]     = Header(default=None),
    ):
        # JWT path
        if authorization and authorization.startswith("Bearer "):
            token = authorization.split(" ", 1)[1]
            try:
                payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
            except jwt.ExpiredSignatureError:
                raise HTTPException(status_code=401, detail="Token expired")
            except jwt.InvalidTokenError:
                raise HTTPException(status_code=401, detail="Invalid token")
            role = payload.get("role")
            if role not in allowed_roles:
                raise HTTPException(
                    status_code=403,
                    detail=f"Access denied. Required: {list(allowed_roles)}, got: {role!r}",
                )
            return {"role": role, "username": payload.get("sub", "anonymous")}

        # Legacy header path (keeps existing dashboard/tests working)
        if x_dp_role and x_dp_role in allowed_roles:
            return {"role": x_dp_role, "username": x_dp_user or "anonymous"}

        raise HTTPException(
            status_code=403,
            detail=f"Access denied. Required role: {list(allowed_roles)}. Got: {x_dp_role!r}",
        )
    return dependency
