import hashlib
import hmac
import threading
import time

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from src.agent.deployment import AgentOperationError, deploy
from src.agent.schemas import AgentDeploymentRequest, AgentDeploymentResponse
from src.config import get_settings
from src.contracts.api import ErrorEnvelope, HealthResponse
from src.errors import error_envelope

MAX_AGENT_BODY_BYTES = 256 * 1024
SIGNATURE_TTL_SECONDS = 300
_seen_signatures: dict[str, int] = {}
_signature_lock = threading.Lock()


app = FastAPI(
    title="DevBox Node Agent",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    responses={400: {"model": ErrorEnvelope}, 401: {"model": ErrorEnvelope}, 403: {"model": ErrorEnvelope}, 409: {"model": ErrorEnvelope}, 413: {"model": ErrorEnvelope}, 422: {"model": ErrorEnvelope}, 500: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
)


@app.exception_handler(StarletteHTTPException)
async def handle_http_error(
    request: Request,
    exc: StarletteHTTPException,
) -> JSONResponse:
    detail = exc.detail
    if isinstance(detail, dict) and isinstance(detail.get("code"), str):
        body = error_envelope(
            detail["code"],
            str(detail.get("message", "Request failed")),
            detail.get("details") if isinstance(detail.get("details"), dict) else {},
        )
    else:
        body = error_envelope("request_failed", str(detail))
    return JSONResponse(status_code=exc.status_code, content=body, headers=exc.headers)


@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    request: Request,
    exc: RequestValidationError,
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content=error_envelope("validation_error", "Request validation failed"),
    )


@app.exception_handler(Exception)
async def handle_unexpected_error(
    request: Request,
    exc: Exception,
) -> JSONResponse:
    return JSONResponse(
        status_code=500,
        content=error_envelope("internal_error", "An internal error occurred"),
    )


@app.middleware("http")
async def limit_declared_body_size(
    request: Request,
    call_next: RequestResponseEndpoint,
) -> Response:
    content_length = request.headers.get("content-length")
    if content_length:
        try:
            too_large = int(content_length) > MAX_AGENT_BODY_BYTES
        except ValueError:
            too_large = True
        if too_large:
            return JSONResponse(
                status_code=413,
                content=error_envelope("request_too_large", "Request body is too large"),
            )
    return await call_next(request)


@app.get("/healthz", response_model=HealthResponse)
def health_check() -> HealthResponse:
    return {"status": "ok"}


def _verify_signature(timestamp: str, signature: str, body: bytes) -> None:
    settings = get_settings()
    secret = settings.agent_secret
    server_id = settings.agent_server_id
    if len(secret.encode()) < 32 or not server_id:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "agent_not_configured",
                "message": "Deployment agent authentication is not configured",
            },
        )
    try:
        sent_at = int(timestamp)
    except ValueError:
        sent_at = 0
    if abs(int(time.time()) - sent_at) > SIGNATURE_TTL_SECONDS:
        raise HTTPException(
            status_code=401,
            detail={
                "code": "invalid_agent_signature",
                "message": "Deployment request signature is invalid or expired",
            },
        )
    expected = hmac.new(
        secret.encode(),
        timestamp.encode() + b"." + body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, signature):
        raise HTTPException(
            status_code=401,
            detail={
                "code": "invalid_agent_signature",
                "message": "Deployment request signature is invalid or expired",
            },
        )
    now = int(time.time())
    with _signature_lock:
        for used_signature, expiry in list(_seen_signatures.items()):
            if expiry < now:
                _seen_signatures.pop(used_signature, None)
        if signature in _seen_signatures:
            raise HTTPException(
                status_code=401,
                detail={
                    "code": "replayed_agent_request",
                    "message": "Deployment request signature has already been used",
                },
            )
        if len(_seen_signatures) >= 10_000:
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "agent_busy",
                    "message": "Deployment agent request capacity is temporarily exhausted",
                },
            )
        _seen_signatures[signature] = sent_at + SIGNATURE_TTL_SECONDS


@app.post(
    "/v1/deployments",
    response_model=AgentDeploymentResponse,
    responses={400: {"model": ErrorEnvelope}, 401: {"model": ErrorEnvelope}, 403: {"model": ErrorEnvelope}, 409: {"model": ErrorEnvelope}, 413: {"model": ErrorEnvelope}, 422: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
)
async def create_deployment(
    payload: AgentDeploymentRequest,
    request: Request,
) -> AgentDeploymentResponse:
    body = await request.body()
    if len(body) > MAX_AGENT_BODY_BYTES:
        raise HTTPException(
            status_code=413,
            detail={"code": "request_too_large", "message": "Request body is too large"},
        )
    _verify_signature(
        request.headers.get("X-DevBox-Timestamp", ""),
        request.headers.get("X-DevBox-Signature", ""),
        body,
    )
    if payload.manifest.target_host != get_settings().agent_server_id:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "wrong_agent_target",
                "message": "Deployment request targets a different server",
            },
        )
    try:
        result = deploy(payload)
    except AgentOperationError:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "deployment_rejected",
                "message": "Deployment failed validation or a protected-container check",
            },
        ) from None
    return result
