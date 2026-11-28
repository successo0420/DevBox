import hmac
import threading
import time
from collections import defaultdict, deque
from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.orm import Session

from src.auth.tokens import hash_token
from src.database.database import get_db
from src.database.models.entities import ApiToken

bearer_scheme = HTTPBearer(auto_error=False)
MUTATION_LIMIT = 10
MUTATION_WINDOW_SECONDS = 60
_mutation_attempts: dict[str, deque[float]] = defaultdict(deque)
_mutation_lock = threading.Lock()


def _unauthorized(code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail={"code": code, "message": message},
        headers={"WWW-Authenticate": "Bearer"},
    )


def get_current_token(
    request: Request,
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(bearer_scheme)
    ],
    db: Session = Depends(get_db),
) -> ApiToken:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise _unauthorized("authentication_required", "Bearer token required")

    supplied_hash = hash_token(credentials.credentials)
    active_tokens = db.query(ApiToken).filter(ApiToken.revoked_at.is_(None)).all()
    token = next(
        (
            candidate
            for candidate in active_tokens
            if hmac.compare_digest(candidate.token_hash, supplied_hash)
        ),
        None,
    )
    if token is None:
        raise _unauthorized("invalid_token", "Bearer token is invalid or revoked")
    request.state.api_token_name = token.name
    request.state.api_token_id = token.id
    return token


def check_mutation_rate(token_id: str) -> bool:
    now = time.monotonic()
    with _mutation_lock:
        attempts = _mutation_attempts[token_id]
        while attempts and now - attempts[0] >= MUTATION_WINDOW_SECONDS:
            attempts.popleft()
        if len(attempts) >= MUTATION_LIMIT:
            return False
        attempts.append(now)
        return True


def require_scope(scope: str) -> Callable:
    def dependency(
        request: Request,
        token: Annotated[ApiToken, Depends(get_current_token)],
    ) -> ApiToken:
        has_scope = scope in token.scopes or (
            scope == "read" and bool({"act", "deploy"} & set(token.scopes))
        )
        if not has_scope:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={
                    "code": "insufficient_scope",
                    "message": f"The token does not have the {scope} scope",
                    "details": {"required_scope": scope},
                },
            )
        if scope in {"act", "deploy"} and not check_mutation_rate(token.id):
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail={
                    "code": "rate_limit_exceeded",
                    "message": "Mutation rate limit exceeded",
                    "details": {"retry_after_seconds": MUTATION_WINDOW_SECONDS},
                },
                headers={"Retry-After": str(MUTATION_WINDOW_SECONDS)},
            )
        request.state.api_token_name = token.name
        return token

    dependency.__name__ = f"require_{scope}_scope"
    return dependency


require_read = require_scope("read")
require_act = require_scope("act")
require_deploy = require_scope("deploy")
