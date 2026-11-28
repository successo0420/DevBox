from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query

from src.api.demo.common import _require_read, _utc_datetime
from src.database.models.schemas import (
    ApplicationHealthResponse,
    ApplicationRead,
    ContainerPage,
    LogsResponse,
    Page,
    ServerRead,
)
from src.services.demo_state import state

router = APIRouter()

@router.get("/servers", response_model=Page[ServerRead])
def list_servers(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> Page[ServerRead]:
    items = state.servers_snapshot()
    if status_filter:
        items = [item for item in items if item.status == status_filter]
    if server_filter:
        items = [item for item in items if item.id == server_filter]
    if app_filter:
        app = state.get_application(app_filter)
        items = [item for item in items if app and item.id in app.allowed_hosts]
    if since:
        items = [
            item for item in items if item.last_seen_at and item.last_seen_at >= since
        ]
    return state.page(items, limit, cursor)

@router.get("/applications", response_model=Page[ApplicationRead])
def list_applications(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> Page[ApplicationRead]:
    items = state.applications_snapshot()
    if status_filter:
        items = [item for item in items if item.status == status_filter]
    if server_filter:
        items = [item for item in items if server_filter in item.allowed_hosts]
    if app_filter:
        items = [item for item in items if item.id == app_filter]
    if since:
        items = [item for item in items if item.last_checked_at and item.last_checked_at >= since]
    return state.page(items, limit, cursor)

@router.get("/applications/{application_id}", response_model=ApplicationRead)
def get_application(
    application_id: str, _actor: str = Depends(_require_read)
) -> ApplicationRead:
    application = state.get_application(application_id)
    if application is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "application_not_found", "message": "Application not found"},
        )
    return application

@router.get("/applications/{application_id}/health", response_model=ApplicationHealthResponse)
def application_health(
    application_id: str, _actor: str = Depends(_require_read)
) -> ApplicationHealthResponse:
    app = state.get_application(application_id)
    if app is None:
        raise HTTPException(status_code=404, detail={"code": "application_not_found", "message": "Application not found"})
    return ApplicationHealthResponse(
        application_id=app.id,
        health_status=app.health_status or "not_configured",
        status_code=app.health_status_code,
        checked_at=app.health_checked_at,
        status_since=app.health_status_since,
    )

@router.get("/servers/{server_id}/containers", response_model=ContainerPage)
def list_containers(
    server_id: str,
    status_filter: str | None = Query(None, alias="status"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> ContainerPage:
    state.get_server(server_id)
    items = state.containers_snapshot(server_id)
    if status_filter:
        items = [item for item in items if item.status == status_filter]
    if app_filter:
        items = items if app_filter == "email-budget-tracker" else []
    if since:
        since_utc = _utc_datetime(since)
        items = [
            item
            for item in items
            if item.created
            and _utc_datetime(datetime.fromisoformat(item.created.replace("Z", "+00:00")))
            >= since_utc
        ]
    page = state.page(items, limit, cursor)
    return ContainerPage(server_id=server_id, **page.model_dump())

@router.get(
    "/servers/{server_id}/containers/{container_id}/logs",
    response_model=LogsResponse,
)
def container_logs(
    server_id: str,
    container_id: str,
    tail: int = Query(100, ge=1, le=500),
    level: str | None = None,
    search: str | None = None,
    _actor: str = Depends(_require_read),
) -> LogsResponse:
    state.get_server(server_id)
    entries = state.logs_snapshot(tail)
    if level:
        entries = [entry for entry in entries if entry.level == level.upper()]
    if search:
        entries = [entry for entry in entries if search.lower() in entry.message.lower()]
    return LogsResponse(
        server_id=server_id,
        container_id=container_id,
        tail=tail,
        count=len(entries),
        entries=entries,
    )
