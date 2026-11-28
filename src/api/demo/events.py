import hashlib
import json
import secrets
from datetime import datetime, timedelta, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from fastapi.responses import StreamingResponse

from src.api.demo.common import _require_act, _require_read
from src.database.models.schemas import (
    JobDetailResponse,
    JobResponse,
    OverviewCounts,
    OverviewResponse,
    Page,
    RestartRequest,
    StreamTicketRequest,
    StreamTicketResponse,
    SystemEventRead,
)
from src.services.demo_state import state
from src.services.logging_service import LogService

router = APIRouter()

@router.get("/events", response_model=Page[SystemEventRead])
def list_events(
    after: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    _actor: str = Depends(_require_read),
) -> Page[SystemEventRead]:
    items = [event for event in state.events_snapshot() if int(event.id) > after]
    if status_filter:
        items = [event for event in items if event.data.get("status") == status_filter]
    if server_filter:
        items = [
            event for event in items
            if event.target_id == server_filter or server_filter in event.data.get("server_ids", [])
        ]
    if app_filter:
        items = [event for event in items if event.target_type == "application" and event.target_id == app_filter]
    if since:
        items = [event for event in items if event.created_at >= since]
    items.sort(key=lambda event: int(event.id))
    has_more = len(items) > limit
    page = items[:limit]
    return Page(
        items=page,
        next_cursor=page[-1].id if has_more and page else None,
        limit=limit,
    )

@router.get("/overview", response_model=OverviewResponse)
def overview(_actor: str = Depends(_require_read)) -> OverviewResponse:
    servers = state.servers_snapshot()
    applications = state.applications_snapshot()
    jobs, _targets = state.jobs_snapshot()
    events = state.events_snapshot()
    return OverviewResponse(
        counts=OverviewCounts(
            servers={"healthy": 1, "unreachable": 1},
            applications={"running": 1, "unknown": 1},
        ),
        unhealthy_servers=[
            server for server in servers if server.status != "healthy"
        ],
        unhealthy_applications=[
            app
            for app in applications
            if app.status not in {"running", "healthy"}
        ],
        active_jobs=[job for job in jobs if job.status in {"queued", "running"}],
        recent_events=list(reversed(events[-10:])),
    )

@router.post(
    "/refresh",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def refresh(
    actor: str = Depends(_require_act),
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
) -> JobResponse:
    return state.idempotent("status_refresh", actor, idempotency_key, {"target": "all"}) or state.make_job(
        "status_refresh", {"target": "all"}, actor
    )

@router.post(
    "/servers/{server_id}/refresh",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def refresh_server(
    server_id: str,
    actor: str = Depends(_require_act),
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
) -> JobResponse:
    state.get_server(server_id)
    payload = {"target": server_id, "server_id": server_id}
    return state.idempotent("status_refresh", actor, idempotency_key, payload) or state.make_job(
        "status_refresh", payload, actor
    )

@router.post("/stream-tickets", response_model=StreamTicketResponse, status_code=201)
def create_ticket(
    payload: StreamTicketRequest,
    actor: str = Depends(_require_read),
) -> StreamTicketResponse:
    if payload.stream_type == "logs" and not (payload.server_id and payload.container_id):
        raise HTTPException(status_code=422, detail={"code": "invalid_stream_target", "message": "Log tickets require server_id and container_id"})
    if payload.stream_type == "events" and (payload.server_id or payload.container_id):
        raise HTTPException(status_code=422, detail={"code": "invalid_stream_target", "message": "Event tickets do not accept a resource target"})
    target = {}
    if payload.stream_type == "logs":
        state.get_server(payload.server_id)
        target = {"server_id": payload.server_id, "container_id": payload.container_id}
    ticket = secrets.token_urlsafe(32)
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=60)
    state.issue_ticket(
        hashlib.sha256(ticket.encode()).hexdigest(),
        actor,
        payload.stream_type,
        target,
        expires_at,
    )
    return StreamTicketResponse(
        ticket=ticket,
        expires_at=expires_at,
        stream_type=payload.stream_type,
    )

@router.get(
    "/events/stream",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {"schema": {"type": "string"}}}}},
)
def stream_events(
    ticket: Annotated[str, Query(min_length=20, max_length=128)],
    after: int = Query(0, ge=0),
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    if not state.acquire_stream_slot():
        raise HTTPException(status_code=429, detail={"code": "stream_limit_reached", "message": "Concurrent stream limit reached"})
    try:
        state.consume_ticket(ticket, "events")
    except HTTPException:
        state.release_stream_slot()
        raise
    try:
        cursor = int(last_event_id) if last_event_id is not None else after
        if cursor < 0:
            raise ValueError
    except ValueError:
        state.release_stream_slot()
        raise HTTPException(status_code=400, detail={"code": "invalid_event_id", "message": "Last-Event-ID must be a non-negative integer"}) from None
    return StreamingResponse(
        state.event_stream(cursor),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )

@router.get(
    "/servers/{server_id}/containers/{container_id}/logs/stream",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {"schema": {"type": "string"}}}}},
)
def stream_logs(
    server_id: str,
    container_id: str,
    ticket: Annotated[str, Query(min_length=20, max_length=128)],
) -> StreamingResponse:
    if not state.acquire_stream_slot():
        raise HTTPException(status_code=429, detail={"code": "stream_limit_reached", "message": "Concurrent stream limit reached"})
    try:
        state.consume_ticket(
            ticket,
            "logs",
            {"server_id": server_id, "container_id": container_id},
        )
    except HTTPException:
        state.release_stream_slot()
        raise

    def generate():
        try:
            for entry in state.logs_snapshot():
                yield f"event: log\ndata: {json.dumps(entry.model_dump(), separators=(',', ':'))}\n\n"
        finally:
            state.release_stream_slot()

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )

@router.post(
    "/servers/{server_id}/containers/restart",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def restart_container(
    server_id: str,
    payload: RestartRequest,
    actor: str = Depends(_require_act),
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
) -> JobResponse:
    state.get_server(server_id)
    items = state.containers_snapshot(server_id)
    container = next(
        (
            item for item in items
            if payload.container_id in {item.id, item.name, item.id[:12]}
        ),
        None,
    )
    if container is None:
        raise HTTPException(status_code=404, detail={"code": "container_not_found", "message": "Container not found"})
    if container.protected:
        raise HTTPException(status_code=403, detail={"code": "protected_container", "message": "Container is protected"})
    request_data = {
        "target": f"{server_id}:{container.name}",
        "server_id": server_id,
        "reason": LogService.redact_secrets(payload.reason),
    }
    return state.idempotent("container_restart", actor, idempotency_key, request_data) or state.make_job(
        "container_restart", request_data, actor
    )

@router.get("/jobs", response_model=Page[JobResponse])
def list_jobs(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> Page[JobResponse]:
    jobs, targets = state.jobs_snapshot()
    if status_filter:
        jobs = [job for job in jobs if job.status == status_filter]
    if server_filter:
        jobs = [
            job
            for job in jobs
            if targets.get(job.id, {}).get("server_id") == server_filter
        ]
    if app_filter:
        jobs = [
            job
            for job in jobs
            if targets.get(job.id, {}).get("application_id") == app_filter
        ]
    if since:
        jobs = [job for job in jobs if job.created_at >= since]
    return state.page(jobs, limit, cursor)

@router.get("/jobs/{job_id}", response_model=JobDetailResponse)
def get_job(
    job_id: str, _actor: str = Depends(_require_read)
) -> JobDetailResponse:
    job = state.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail={"code": "job_not_found", "message": "Job not found"})
    return job
