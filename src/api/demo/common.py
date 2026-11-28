import hmac
from datetime import datetime, timezone
from typing import Annotated

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

bearer = HTTPBearer(auto_error=False)

def _utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)

def _principal(
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(bearer)
    ],
    required_scope: str,
) -> str:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=401,
            detail={"code": "authentication_required", "message": "Bearer token required"},
            headers={"WWW-Authenticate": "Bearer"},
        )
    expected = {
        "devbox-demo-read": ("read",),
        "devbox-demo-act": ("read", "act"),
        "devbox-demo-deploy": ("read", "deploy", "act"),
    }
    scopes = next(
        (
            token_scopes
            for value, token_scopes in expected.items()
            if hmac.compare_digest(value, credentials.credentials)
        ),
        (),
    )
    if required_scope not in scopes and not (
        required_scope == "read" and "act" in scopes
    ):
        raise HTTPException(
            status_code=403,
            detail={
                "code": "insufficient_scope",
                "message": f"The demo credential does not have the {required_scope} scope",
                "details": {"required_scope": required_scope},
            },
        )
    return {
        "devbox-demo-read": "demo-read",
        "devbox-demo-act": "demo-act",
        "devbox-demo-deploy": "demo-deploy",
    }[credentials.credentials]

def _require_read(credentials=Depends(bearer)):
    return _principal(credentials, "read")

def _require_act(credentials=Depends(bearer)):
    return _principal(credentials, "act")

def _require_deploy(credentials=Depends(bearer)):
    return _principal(credentials, "deploy")
