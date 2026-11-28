import hashlib
import json
import logging
import queue
import secrets
import threading
import time
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import Annotated, Generator

import docker
from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Query,
    Request,
    status,
)
from fastapi.responses import StreamingResponse
from sqlalchemy import func
from sqlalchemy.orm import Session

from src.api.auth import ApiToken, require_act, require_read
from src.auth.tokens import hash_token
from src.clients.docker_client import DockerClient, client_for
from src.contracts.jobs import StatusRefreshJobPayload
from src.database.database import SessionLocal, get_db
from src.database.models.entities import (
    Application,
    AuditEvent,
    IdempotencyRecord,
    Job,
    JobEvent,
    Server,
    StreamTicket,
    SystemEvent,
)
from src.database.models.schemas import (
    ActionRead,
    ApplicationRead,
    ErrorEnvelope,
    JobDetailResponse,
    JobEventRead,
    JobResponse,
    OverviewCounts,
    OverviewResponse,
    Page,
    ServerRead,
    StreamTicketRequest,
    StreamTicketResponse,
    SystemEventRead,
)
from src.services.deployments.policy import deployment_action_reason
from src.services.events import event_payload
from src.services.logging_service import LogService

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["events"])
TICKET_TTL_SECONDS = 60


def _event_read(event: SystemEvent) -> SystemEventRead:
    return SystemEventRead(
        id=str(event.id),
        event_type=event.event_type,
        target_type=event.target_type,
        target_id=event.target_id,
        created_at=event.created_at,
        data=event.data or {},
    )


def _emit_job_event(
    db: Session,
    job: Job,
    message: str,
    level: str = "INFO",
) -> None:
    db.add(JobEvent(job_id=job.id, level=level, message=message))
    db.add(
        SystemEvent(
            event_type="job_progress",
            target_type="job",
            target_id=job.id,
            data={
                "job_id": job.id,
                "status": job.status,
                "progress": job.progress,
                "message": message,
            },
        )
    )


def _request_fingerprint(server_id: str | None) -> str:
    request = json.dumps(
        {"type": "refresh", "server_id": server_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(request.encode()).hexdigest()


def _find_idempotent_job(
    db: Session, token_id: str, key: str, fingerprint: str
) -> Job | None:
    record = (
        db.query(IdempotencyRecord)
        .filter_by(token_id=token_id, action="refresh", key=key)
        .one_or_none()
    )
    if not record:
        return None
    if record.request_hash != fingerprint:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "idempotency_conflict",
                "message": "Idempotency-Key was already used for a different request",
            },
        )
    return db.get(Job, record.job_id)


def _queue_refresh(
    *,
    server_id: str | None,
    actor: ApiToken,
    idempotency_key: str | None,
    db: Session,
) -> Job:
    fingerprint = _request_fingerprint(server_id)
    if idempotency_key:
        db.query(ApiToken).filter(ApiToken.id == actor.id).with_for_update().one()
        existing = _find_idempotent_job(db, actor.id, idempotency_key, fingerprint)
        if existing:
            return existing

    job = Job(
        type="status_refresh",
        status="queued",
        progress=0,
        payload=StatusRefreshJobPayload(
            server_id=server_id,
            actor=actor.name,
        ).model_dump(mode="json"),
    )
    db.add(job)
    db.flush()
    db.add(
        AuditEvent(
            actor=actor.name,
            action="refresh_status",
            target=server_id or "all",
            result="queued",
            request_metadata={"job_id": job.id},
        )
    )
    if idempotency_key:
        db.add(
            IdempotencyRecord(
                token_id=actor.id,
                action="refresh",
                key=idempotency_key,
                request_hash=fingerprint,
                job_id=job.id,
            )
        )
    _emit_job_event(db, job, "Status refresh queued")
    db.commit()
    db.refresh(job)
    return job


@router.get("/events", response_model=Page[SystemEventRead])
def list_events(
    after: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> Page[SystemEventRead]:
    query = db.query(SystemEvent).filter(SystemEvent.id > after)
    if status_filter:
        query = query.filter(SystemEvent.data["status"].astext == status_filter)
    if server_filter:
        query = query.filter(
            (SystemEvent.target_type == "server")
            & (SystemEvent.target_id == server_filter)
            | SystemEvent.data["server_ids"].contains([server_filter])
        )
    if app_filter:
        query = query.filter(
            SystemEvent.target_type == "application",
            SystemEvent.target_id == app_filter,
        )
    if since:
        query = query.filter(SystemEvent.created_at >= since)
    rows = query.order_by(SystemEvent.id).limit(limit + 1).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return Page(
        items=[_event_read(event) for event in rows],
        next_cursor=str(rows[-1].id) if has_more and rows else None,
        limit=limit,
    )


@router.get("/overview", response_model=OverviewResponse)
def get_overview(
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> OverviewResponse:
    servers = db.query(Server).order_by(Server.id).all()
    applications = db.query(Application).order_by(Application.id).all()
    server_counts = dict(
        db.query(Server.status, func.count()).group_by(Server.status).all()
    )
    application_counts = dict(
        db.query(Application.status, func.count())
        .group_by(Application.status)
        .all()
    )
    active_jobs = (
        db.query(Job)
        .filter(Job.status.in_(("queued", "running", "retrying")))
        .order_by(Job.created_at.desc())
        .limit(20)
        .all()
    )
    recent_events = (
        db.query(SystemEvent).order_by(SystemEvent.id.desc()).limit(10).all()
    )
    unhealthy_servers = [
        ServerRead.model_validate(server)
        for server in servers
        if server.status != "healthy"
    ]
    unhealthy_applications = []
    for application in applications:
        if application.status in {"running", "healthy"}:
            continue
        item = ApplicationRead.model_validate(application)
        reason = deployment_action_reason(db, application, _principal.scopes)
        item.actions = [
            ActionRead(
                name="deploy",
                allowed=reason is None,
                reason=reason,
            )
        ]
        unhealthy_applications.append(item)
    return OverviewResponse(
        counts=OverviewCounts(
            servers=server_counts,
            applications=application_counts,
        ),
        unhealthy_servers=unhealthy_servers,
        unhealthy_applications=unhealthy_applications,
        active_jobs=active_jobs,
        recent_events=[_event_read(event) for event in recent_events],
    )


@router.post(
    "/refresh",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_act)],
)
def request_refresh(
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_act),
) -> JobResponse:
    return _queue_refresh(
        server_id=None,
        actor=principal,
        idempotency_key=idempotency_key,
        db=db,
    )


@router.post(
    "/servers/{server_id}/refresh",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_act)],
)
def request_server_refresh(
    server_id: str,
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_act),
) -> JobResponse:
    server = db.get(Server, server_id)
    if server is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "server_not_found", "message": "Server not found"},
        )
    if not server.enabled:
        raise HTTPException(
            status_code=403,
            detail={"code": "server_disabled", "message": "Server is disabled"},
        )
    return _queue_refresh(
        server_id=server_id,
        actor=principal,
        idempotency_key=idempotency_key,
        db=db,
    )


@router.get("/jobs", response_model=Page[JobResponse])
def list_jobs(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> Page[JobResponse]:
    query = db.query(Job)
    if status_filter:
        query = query.filter(Job.status == status_filter)
    if server_filter:
        query = query.filter(Job.payload["server_id"].astext == server_filter)
    if app_filter:
        query = query.filter(Job.payload["application_id"].astext == app_filter)
    if since:
        query = query.filter(Job.created_at >= since)
    if cursor:
        query = query.filter(Job.id > cursor)
    rows = query.order_by(Job.id).limit(limit + 1).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return Page(
        items=rows,
        next_cursor=rows[-1].id if has_more and rows else None,
        limit=limit,
    )


@router.get("/jobs/{job_id}", response_model=JobDetailResponse)
def get_job(
    job_id: str,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> JobDetailResponse:
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "job_not_found", "message": "Job not found"},
        )
    return JobDetailResponse(
        **JobResponse.model_validate(job).model_dump(),
        events=[
            JobEventRead.model_validate(event)
            for event in sorted(job.events, key=lambda item: (item.timestamp, item.id))
        ],
    )


@router.post(
    "/stream-tickets",
    response_model=StreamTicketResponse,
    status_code=201,
)
def create_stream_ticket(
    payload: StreamTicketRequest,
    request: Request,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_read),
) -> StreamTicketResponse:
    if payload.stream_type == "logs":
        if not payload.server_id or not payload.container_id:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "invalid_stream_target",
                    "message": "Log tickets require server_id and container_id",
                },
            )
        server = db.get(Server, payload.server_id)
        if server is None or not server.enabled:
            raise HTTPException(
                status_code=404,
                detail={"code": "server_not_found", "message": "Server not found"},
            )
        target = {
            "server_id": payload.server_id,
            "container_id": payload.container_id,
        }
    else:
        if payload.server_id or payload.container_id:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "invalid_stream_target",
                    "message": "Event tickets do not accept a resource target",
                },
            )
        target = {}

    raw_ticket = secrets.token_urlsafe(32)
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=TICKET_TTL_SECONDS)
    db.add(
        StreamTicket(
            token_id=principal.id,
            ticket_hash=hash_token(raw_ticket),
            stream_type=payload.stream_type,
            target=target,
            expires_at=expires_at,
        )
    )
    db.add(
        AuditEvent(
            actor=principal.name,
            action="create_stream_ticket",
            target=payload.stream_type,
            result="created",
            request_metadata={"expires_at": expires_at.isoformat()},
        )
    )
    db.commit()
    request.state.api_token_name = principal.name
    return StreamTicketResponse(
        ticket=raw_ticket,
        expires_at=expires_at,
        stream_type=payload.stream_type,
    )


def _consume_ticket(
    ticket: str,
    expected_type: str,
    db: Session,
    expected_target: dict | None = None,
) -> StreamTicket:
    record = (
        db.query(StreamTicket)
        .filter(StreamTicket.ticket_hash == hash_token(ticket))
        .with_for_update()
        .one_or_none()
    )
    now = datetime.now(timezone.utc)
    if (
        record is None
        or record.consumed_at is not None
        or record.expires_at <= now
        or record.stream_type != expected_type
    ):
        raise HTTPException(
            status_code=401,
            detail={"code": "invalid_stream_ticket", "message": "Stream ticket is invalid or expired"},
        )
    if expected_target is not None and record.target != expected_target:
        raise HTTPException(
            status_code=403,
            detail={"code": "stream_ticket_target_mismatch", "message": "Stream ticket does not match this target"},
        )
    token = db.get(ApiToken, record.token_id)
    if token is None or token.revoked_at is not None:
        raise HTTPException(
            status_code=401,
            detail={"code": "invalid_stream_ticket", "message": "Stream ticket is invalid or expired"},
        )
    record.consumed_at = now
    db.commit()
    return record


def _initial_event_id(last_event_id: str | None, after: int) -> int:
    value = last_event_id if last_event_id is not None else str(after)
    try:
        event_id = int(value)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail={"code": "invalid_event_id", "message": "Last-Event-ID must be an integer"},
        ) from None
    if event_id < 0:
        raise HTTPException(
            status_code=400,
            detail={"code": "invalid_event_id", "message": "Last-Event-ID must be non-negative"},
        )
    return event_id


def _event_stream(
    after: int,
    stream_slots: threading.BoundedSemaphore,
    max_seconds: int,
    idle_seconds: int,
):
    started = time.monotonic()
    last_seen = started
    cursor = after
    try:
        while time.monotonic() - started < max_seconds:
            with SessionLocal() as db:
                events = (
                    db.query(SystemEvent)
                    .filter(SystemEvent.id > cursor)
                    .order_by(SystemEvent.id)
                    .limit(100)
                    .all()
                )
                payloads = [event_payload(event) for event in events]
                ids = [event.id for event in events]
            if payloads:
                for event_id, payload in zip(ids, payloads, strict=True):
                    cursor = event_id
                    last_seen = time.monotonic()
                    yield f"id: {event_id}\nevent: update\ndata: {payload}\n\n"
            else:
                if time.monotonic() - last_seen >= idle_seconds:
                    return
                yield ": keepalive\n\n"
                time.sleep(1)
    finally:
        stream_slots.release()


def _enqueue_log_stream_item(
    chunks: queue.Queue[bytes | None | Exception],
    item: bytes | None | Exception,
    stop: threading.Event,
    backpressure_logged: threading.Event,
) -> bool:
    while not stop.is_set():
        try:
            chunks.put(item, timeout=0.5)
            return True
        except queue.Full:
            if not backpressure_logged.is_set():
                log.debug("Docker log stream queue is full; applying backpressure")
                backpressure_logged.set()
    return False


def _produce_log_chunks(
    docker_stream: Iterable[bytes],
    chunks: queue.Queue[bytes | None | Exception],
    stop: threading.Event,
    backpressure_logged: threading.Event,
) -> None:
    try:
        for line in docker_stream:
            if stop.is_set():
                break
            if not _enqueue_log_stream_item(
                chunks,
                line[:65536],
                stop,
                backpressure_logged,
            ):
                break
    except Exception as exc:
        if not stop.is_set():
            _enqueue_log_stream_item(chunks, exc, stop, backpressure_logged)
    finally:
        _enqueue_log_stream_item(chunks, None, stop, backpressure_logged)


def _log_stream(
    docker_stream: Iterable[bytes],
    client: DockerClient,
    stream_slots: threading.BoundedSemaphore,
    max_seconds: int,
    idle_seconds: int,
) -> Generator[str, None, None]:
    stop = threading.Event()
    chunks: queue.Queue[bytes | None | Exception] = queue.Queue(maxsize=256)
    started = time.monotonic()
    last_seen = started
    max_bytes = 2 * 1024 * 1024
    sent_bytes = 0
    backpressure_logged = threading.Event()

    producer = threading.Thread(
        target=_produce_log_chunks,
        args=(docker_stream, chunks, stop, backpressure_logged),
        daemon=True,
        name="devbox-log-stream",
    )
    producer.start()
    try:
        while time.monotonic() - started < max_seconds and sent_bytes < max_bytes:
            try:
                item = chunks.get(timeout=5)
            except queue.Empty:
                if time.monotonic() - last_seen >= idle_seconds:
                    return
                yield ": keepalive\n\n"
                continue
            if item is None:
                return
            if isinstance(item, Exception):
                log.error(
                    "Docker log stream failed",
                    exc_info=(type(item), item, item.__traceback__),
                )
                yield (
                    "event: error\ndata: "
                    '{"error":{"code":"log_stream_failed",'
                    '"message":"Log stream failed"}}\n\n'
                )
                return
            last_seen = time.monotonic()
            sent_bytes += len(item)
            entry = LogService.parse_log_line(item.decode("utf-8", errors="replace"))
            yield f"event: log\ndata: {json.dumps(entry, separators=(',', ':'))}\n\n"
    finally:
        stop.set()
        try:
            docker_stream.close()
        finally:
            try:
                client.close()
            finally:
                stream_slots.release()


@router.get(
    "/events/stream",
    response_class=StreamingResponse,
    responses={
        200: {"content": {"text/event-stream": {"schema": {"type": "string"}}}},
        401: {"model": ErrorEnvelope},
        429: {"model": ErrorEnvelope},
    },
)
def stream_events(
    request: Request,
    ticket: Annotated[str, Query(min_length=20, max_length=128)],
    after: int = Query(0, ge=0),
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    settings = request.app.state.settings
    stream_slots = request.app.state.stream_slots
    if not stream_slots.acquire(blocking=False):
        raise HTTPException(
            status_code=429,
            detail={"code": "stream_limit_reached", "message": "Concurrent stream limit reached"},
        )
    try:
        _consume_ticket(ticket, "events", db)
        cursor = _initial_event_id(last_event_id, after)
    except Exception:
        stream_slots.release()
        raise
    return StreamingResponse(
        _event_stream(
            cursor,
            stream_slots,
            settings.stream_max_seconds,
            settings.stream_idle_seconds,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-store",
            "X-Accel-Buffering": "no",
            "X-Content-Type-Options": "nosniff",
        },
    )


@router.get(
    "/servers/{server_id}/containers/{container_id}/logs/stream",
    response_class=StreamingResponse,
    responses={
        200: {"content": {"text/event-stream": {"schema": {"type": "string"}}}},
        401: {"model": ErrorEnvelope},
        404: {"model": ErrorEnvelope},
        429: {"model": ErrorEnvelope},
        502: {"model": ErrorEnvelope},
    },
)
def stream_container_logs(
    request: Request,
    server_id: str,
    container_id: str,
    ticket: Annotated[str, Query(min_length=20, max_length=128)],
    db: Session = Depends(get_db),
) -> StreamingResponse:
    server = db.get(Server, server_id)
    if server is None or not server.enabled:
        raise HTTPException(
            status_code=404,
            detail={"code": "server_not_found", "message": "Server not found"},
        )
    settings = request.app.state.settings
    stream_slots = request.app.state.stream_slots
    if not stream_slots.acquire(blocking=False):
        raise HTTPException(
            status_code=429,
            detail={"code": "stream_limit_reached", "message": "Concurrent stream limit reached"},
        )
    client = None
    try:
        _consume_ticket(
            ticket,
            "logs",
            db,
            {"server_id": server_id, "container_id": container_id},
        )
        client = client_for(server)
        client.connect()
        if client.client is None:
            raise ConnectionError("Docker connection is not available")
        container = client.client.containers.get(container_id)
        docker_stream = container.logs(
            stream=True,
            follow=True,
            tail=50,
            timestamps=True,
        )
    except docker.errors.NotFound:
        if client:
            client.close()
        stream_slots.release()
        raise HTTPException(
            status_code=404,
            detail={"code": "container_not_found", "message": "Container not found"},
        ) from None
    except HTTPException:
        if client:
            client.close()
        stream_slots.release()
        raise
    except (docker.errors.DockerException, ConnectionError, ValueError) as exc:
        if client:
            client.close()
        stream_slots.release()
        log.error("Docker log stream unavailable (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=502,
            detail={"code": "docker_unavailable", "message": "Docker host unavailable"},
        ) from None
    return StreamingResponse(
        _log_stream(
            docker_stream,
            client,
            stream_slots,
            settings.stream_max_seconds,
            settings.stream_idle_seconds,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-store",
            "X-Accel-Buffering": "no",
            "X-Content-Type-Options": "nosniff",
        },
    )
