import asyncio
import logging
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from starlette.middleware.base import RequestResponseEndpoint
from starlette.exceptions import HTTPException as StarletteHTTPException

from src.api.audit import router as audit_router
from src.api.containers import router as containers_router
from src.api.deployments import router as deployments_router
from src.api.events import router as events_router
from src.config import get_settings
from src.database.database import SessionLocal
from src.database.models.entities import AuditEvent
from src.database.models.schemas import ErrorEnvelope, HealthResponse
from src.errors import error_envelope
from src.services.health_checks import probe_health_checks
from src.services.jobs.worker import worker_loop
from src.services.startup_seed import probe_infrastructure, seed_registry
from src.web.dev_explorer import router as dev_explorer_router

log = logging.getLogger(__name__)
settings = get_settings()
ERROR_RESPONSES = {
    code: {"model": ErrorEnvelope}
    for code in (400, 401, 403, 404, 409, 413, 422, 429, 500, 502, 503)
}


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = app.state.settings
    if not settings.demo and not settings.skip_startup_seed:
        seed_registry()
    probe_task = None
    worker_task = None
    if not settings.demo and not settings.skip_startup_probe:
        interval = settings.probe_interval_seconds
        probe_task = asyncio.create_task(
            _periodic_probe(interval, settings.probe_timeout)
        )
        app.state.probe_task = probe_task
    if (
        not settings.demo
        and not settings.disable_job_worker
    ):
        worker_task = asyncio.create_task(worker_loop())
        app.state.worker_task = worker_task
    try:
        yield
    finally:
        if probe_task:
            probe_task.cancel()
            await asyncio.gather(probe_task, return_exceptions=True)
        if worker_task:
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)


async def _periodic_probe(interval: int, timeout_seconds: int) -> None:
    while True:
        try:
            await asyncio.to_thread(
                probe_infrastructure,
                timeout_seconds=timeout_seconds,
            )
            await asyncio.to_thread(probe_health_checks)
        except Exception as exc:
            log.error("Periodic infrastructure probe failed (%s)", type(exc).__name__)
        await asyncio.sleep(interval)


def _error_code(status_code: int) -> str:
    return {
        400: "bad_request",
        401: "authentication_required",
        403: "forbidden",
        404: "not_found",
        409: "conflict",
        413: "request_too_large",
        422: "validation_error",
        429: "rate_limit_exceeded",
        500: "internal_error",
        502: "upstream_error",
        503: "unavailable",
    }.get(status_code, "request_failed")


def parse_cors_origins(value: str) -> list[str]:
    origins = [origin.strip() for origin in value.split(",") if origin.strip()]
    for origin in origins:
        parsed_origin = urlsplit(origin)
        if (
            origin == "*"
            or parsed_origin.scheme not in {"http", "https"}
            or not parsed_origin.hostname
            or parsed_origin.path not in {"", "/"}
            or parsed_origin.query
            or parsed_origin.fragment
            or parsed_origin.username
            or parsed_origin.password
        ):
            raise RuntimeError("DEVBOX_CORS_ORIGINS must contain exact HTTP(S) origins")
    return origins


def _write_denied_mutation(
    actor: str,
    action: str,
    target: str,
    status_code: int,
) -> None:
    with SessionLocal() as db:
        db.add(
            AuditEvent(
                actor=actor[:128],
                action=action[:64],
                target=target[:128],
                result="denied",
                request_metadata={"status_code": status_code},
                timestamp=datetime.now(timezone.utc),
            )
        )
        db.commit()


app = FastAPI(
    title="DevBox API",
    version="1.0.0",
    lifespan=lifespan,
    responses=ERROR_RESPONSES,
)
app.state.settings = settings
app.state.stream_slots = threading.BoundedSemaphore(settings.max_streams)

cors_origins = parse_cors_origins(settings.cors_origins)
if cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=False,
        allow_methods=["GET", "POST"],
        allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    )


@app.middleware("http")
async def audit_denied_mutations(
    request: Request,
    call_next: RequestResponseEndpoint,
) -> Response:
    response = await call_next(request)
    if (
        not request.app.state.settings.demo
        and
        request.method in {"POST", "PUT", "PATCH", "DELETE"}
        and response.status_code >= 400
    ):
        route = request.scope.get("route")
        route_path = request.url.path
        route_name = getattr(route, "name", request.method.lower())
        actor = getattr(request.state, "api_token_name", "unauthenticated")
        try:
            await asyncio.to_thread(
                _write_denied_mutation,
                actor,
                route_name,
                route_path,
                response.status_code,
            )
        except Exception as exc:
            log.error("Denied mutation audit persistence failed (%s)", type(exc).__name__)
            return JSONResponse(
                status_code=500,
                content=error_envelope(
                    "audit_unavailable",
                    "The denied request could not be recorded",
                ),
            )
    return response


@app.exception_handler(HTTPException)
@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(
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
        body = error_envelope(_error_code(exc.status_code), str(detail))
    return JSONResponse(
        status_code=exc.status_code,
        content=body,
        headers=exc.headers,
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request,
    exc: RequestValidationError,
) -> JSONResponse:
    fields = [
        {
            "location": [str(part) for part in error.get("loc", ())],
            "message": error.get("msg", "Invalid value"),
            "type": error.get("type", "value_error"),
        }
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=422,
        content=error_envelope(
            "validation_error",
            "Request validation failed",
            {"fields": fields},
        ),
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(
    request: Request,
    exc: Exception,
) -> JSONResponse:
    log.error("Unhandled API error (%s)", type(exc).__name__)
    return JSONResponse(
        status_code=500,
        content=error_envelope("internal_error", "An internal error occurred"),
    )


if settings.demo:
    from src.api.demo import router as demo_router

    app.include_router(demo_router)
else:
    app.include_router(containers_router)
    app.include_router(audit_router)
    app.include_router(events_router)
    app.include_router(deployments_router)
app.include_router(dev_explorer_router)


@app.get("/healthz", response_model=HealthResponse)
def health_check() -> HealthResponse:
    return {"status": "ok"}
