import hashlib
import json
import logging
import re
from datetime import datetime, timezone

import docker
from docker.models.containers import Container
from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from sqlalchemy.orm import Session

from src.api.auth import ApiToken, require_act, require_read
from src.clients.docker_client import MAX_LOG_LINES, DockerClient, client_for
from src.contracts.jobs import ContainerRestartJobPayload
from src.database.database import get_db
from src.database.models.entities import (
    Application,
    AuditEvent,
    IdempotencyRecord,
    Job,
    JobEvent,
    Server,
    SystemEvent,
)
from src.database.models.schemas import (
    ActionRead,
    ApplicationHealthResponse,
    ApplicationRead,
    ContainerPage,
    ErrorEnvelope,
    JobResponse,
    LogsResponse,
    Page,
    RestartRequest,
    ServerRead,
)
from src.services.container_actions import (
    ProtectedContainerError,
    protected_container_names,
    resolve_restart_target,
)
from src.services.deployments.policy import deployment_action_reason
from src.services.logging_service import LogService

router = APIRouter(
    prefix="/api/v1",
    tags=["containers"],
    dependencies=[Depends(require_read)],
    responses={
        code: {"model": ErrorEnvelope}
        for code in (400, 401, 403, 404, 409, 422, 429, 500, 502, 503)
    },
)
log = logging.getLogger(__name__)


def get_valid_server(server_id: str, db: Session = Depends(get_db)) -> Server:
    server = db.get(Server, server_id)
    if not server:
        raise HTTPException(
            status_code=404,
            detail={"code": "server_not_found", "message": "Server not found"},
        )
    if not server.enabled:
        raise HTTPException(
            status_code=403,
            detail={"code": "server_disabled", "message": "Server is disabled"},
        )
    return server


def ensure_restart_allowed(
    client: DockerClient,
    container_id: str,
    protected_names: set[str],
) -> Container:
    try:
        return resolve_restart_target(client, container_id, protected_names)
    except ProtectedContainerError as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "protected_container",
                "message": "Container is protected",
                "details": {"container": exc.container_name},
            },
        ) from None


def _created_since(created: str | None, since: datetime) -> bool:
    if not created:
        return False
    try:
        created_at = datetime.fromisoformat(created.replace("Z", "+00:00"))
    except ValueError:
        return False
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    return created_at >= since


def _page(items: list[dict], limit: int, cursor: str | None) -> tuple[list[dict], str | None]:
    if cursor:
        items = [item for item in items if item["id"] > cursor]
    items.sort(key=lambda item: item["id"])
    has_more = len(items) > limit
    result = items[:limit]
    return result, result[-1]["id"] if has_more and result else None


def _matches_protected_container(container: dict, configured: set[str]) -> bool:
    container_name = container["name"].lstrip("/").lower()
    container_id = container["id"].lower()
    return container_name in configured or any(
        re.fullmatch(r"[a-f0-9]{12,64}", protected_id)
        and (
            container_id.startswith(protected_id)
            or protected_id.startswith(container_id)
        )
        for protected_id in configured
    )


def _filter_containers(
    containers: list[dict],
    status_filter: str | None,
    app_filter: str | None,
    since: datetime | None,
) -> list[dict]:
    if status_filter:
        containers = [c for c in containers if c["status"] == status_filter]
    if app_filter:
        containers = [
            c for c in containers
            if (c.get("labels") or {}).get("com.docker.compose.project") == app_filter
        ]
    if since:
        containers = [c for c in containers if _created_since(c.get("created"), since)]
    return containers


def _add_container_actions(
    containers: list[dict],
    protected_names: set[str],
    server: Server,
    principal: ApiToken,
) -> None:
    configured = {name.lstrip("/").lower() for name in protected_names}
    for container in containers:
        container["protected"] = _matches_protected_container(container, configured)
        reason = (
            "protected_container"
            if container["protected"]
            else "read_only_connector"
            if server.connector_type == "http"
            else "insufficient_scope"
            if "act" not in principal.scopes
            else None
        )
        container["actions"] = [
            {"name": "restart", "allowed": reason is None, "reason": reason}
        ]


@router.get("/servers", response_model=Page[ServerRead])
def list_servers(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
) -> Page[ServerRead]:
    query = db.query(Server)
    if status_filter:
        query = query.filter(Server.status == status_filter)
    if server_filter:
        query = query.filter(Server.id == server_filter)
    if app_filter:
        app_entry = db.get(Application, app_filter)
        if not app_entry:
            query = query.filter(False)
        else:
            query = query.filter(Server.id.in_(app_entry.allowed_hosts or []))
    if since:
        query = query.filter(Server.last_seen_at >= since)
    if cursor:
        query = query.filter(Server.id > cursor)
    rows = query.order_by(Server.id).limit(limit + 1).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return Page(
        items=rows,
        next_cursor=rows[-1].id if has_more and rows else None,
        limit=limit,
    )


@router.get("/applications", response_model=Page[ApplicationRead])
def list_applications(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_read),
) -> Page[ApplicationRead]:
    query = db.query(Application)
    if status_filter:
        query = query.filter(Application.status == status_filter)
    if server_filter:
        query = query.filter(Application.allowed_hosts.contains([server_filter]))
    if app_filter:
        query = query.filter(Application.id == app_filter)
    if since:
        query = query.filter(Application.last_checked_at >= since)
    if cursor:
        query = query.filter(Application.id > cursor)
    rows = query.order_by(Application.id).limit(limit + 1).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    items = []
    for row in rows:
        item = ApplicationRead.model_validate(row)
        reason = deployment_action_reason(db, row, principal.scopes)
        item.actions = [
            ActionRead(
                name="deploy",
                allowed=reason is None,
                reason=reason,
            )
        ]
        items.append(item)
    return Page(
        items=items,
        next_cursor=rows[-1].id if has_more and rows else None,
        limit=limit,
    )


@router.get("/applications/{application_id}", response_model=ApplicationRead)
def get_application(
    application_id: str,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_read),
) -> ApplicationRead:
    application = db.get(Application, application_id)
    if application is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "application_not_found", "message": "Application not found"},
        )
    item = ApplicationRead.model_validate(application)
    reason = deployment_action_reason(db, application, principal.scopes)
    item.actions = [
        ActionRead(name="deploy", allowed=reason is None, reason=reason)
    ]
    return item


@router.get(
    "/applications/{application_id}/health",
    response_model=ApplicationHealthResponse,
)
def get_application_health(
    application_id: str,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> ApplicationHealthResponse:
    application = db.get(Application, application_id)
    if application is None:
        raise HTTPException(
            status_code=404,
            detail={
                "code": "application_not_found",
                "message": "Application not found",
            },
        )
    return ApplicationHealthResponse(
        application_id=application.id,
        health_status=application.health_status or (
            "unknown" if application.health_check_url else "not_configured"
        ),
        status_code=application.health_status_code,
        checked_at=application.health_checked_at,
        status_since=application.health_status_since,
    )


@router.get("/servers/{server_id}/containers", response_model=ContainerPage)
def list_containers(
    server: Server = Depends(get_valid_server),
    status_filter: str | None = Query(None, alias="status"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_read),
) -> ContainerPage:
    client = None
    try:
        protected = protected_container_names(db, server.id)
        client = client_for(server)
        client.connect()
        containers = _filter_containers(
            client.list_containers(),
            status_filter,
            app_filter,
            since,
        )
        _add_container_actions(containers, protected, server, principal)
        items, next_cursor = _page(containers, limit, cursor)
        return {
            "server_id": server.id,
            "items": items,
            "next_cursor": next_cursor,
            "limit": limit,
        }
    except (docker.errors.DockerException, ConnectionError, ValueError) as exc:
        log.error("Docker container listing failed (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=502,
            detail={"code": "docker_unavailable", "message": "Docker host unavailable"},
        ) from None
    finally:
        if client:
            client.close()


@router.get(
    "/servers/{server_id}/containers/{container_id}/logs",
    response_model=LogsResponse,
)
def get_container_logs(
    container_id: str,
    tail: int = Query(100, ge=1, le=MAX_LOG_LINES),
    level: str | None = None,
    search: str | None = None,
    server: Server = Depends(get_valid_server),
) -> LogsResponse:
    client = None
    try:
        client = client_for(server)
        client.connect()
        entries = LogService.get_structured_logs(client, container_id, tail, level, search)
        return {"server_id": server.id, "container_id": container_id, "tail": tail,
                "count": len(entries), "entries": entries}
    except docker.errors.NotFound:
        raise HTTPException(
            status_code=404,
            detail={"code": "container_not_found", "message": "Container not found"},
        ) from None
    except (docker.errors.DockerException, ConnectionError, ValueError) as exc:
        log.error("Docker logs failed (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=502,
            detail={"code": "docker_unavailable", "message": "Docker host unavailable"},
        ) from None
    finally:
        if client:
            client.close()


@router.post(
    "/servers/{server_id}/containers/restart",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_act)],
)
def request_restart(
    payload: RestartRequest,
    idempotency_key: str | None = Header(
        None, alias="Idempotency-Key", min_length=1, max_length=128
    ),
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_act),
    server: Server = Depends(get_valid_server),
) -> JobResponse:
    fingerprint = hashlib.sha256(
        json.dumps(
            {
                "server_id": server.id,
                "container_id": payload.container_id,
                "reason": payload.reason,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    if idempotency_key:
        db.query(ApiToken).filter(ApiToken.id == principal.id).with_for_update().one()
        record = (
            db.query(IdempotencyRecord)
            .filter_by(
                token_id=principal.id,
                action="container_restart",
                key=idempotency_key,
            )
            .one_or_none()
        )
        if record:
            if record.request_hash != fingerprint:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "idempotency_conflict",
                        "message": "Idempotency-Key was already used for a different request",
                    },
                )
            return db.get(Job, record.job_id)

    if server.connector_type == "http":
        raise HTTPException(
            status_code=403,
            detail={
                "code": "read_only_connector",
                "message": "Container actions are disabled for read-only Docker connectors",
            },
        )

    client = client_for(server)
    try:
        client.connect()
        container = ensure_restart_allowed(
            client,
            payload.container_id,
            protected_container_names(db, server.id),
        )
    except ProtectedContainerError as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "protected_container",
                "message": "Container is protected",
                "details": {"container": exc.container_name},
            },
        ) from None
    except docker.errors.NotFound:
        raise HTTPException(
            status_code=404,
            detail={"code": "container_not_found", "message": "Container not found"},
        ) from None
    except (docker.errors.DockerException, ConnectionError, ValueError) as exc:
        log.error("Docker restart request validation failed (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=502,
            detail={"code": "docker_unavailable", "message": "Docker host unavailable"},
        ) from None
    finally:
        client.close()

    job = Job(
        type="container_restart",
        status="queued",
        progress=0,
        payload=ContainerRestartJobPayload(
            server_id=server.id,
            container_id=container.id,
            container_name=container.name.lstrip("/"),
            actor=principal.name,
        ).model_dump(mode="json"),
    )
    db.add(job)
    db.flush()
    db.add(
        AuditEvent(
            actor=principal.name,
            action="restart_container",
            target=f"{server.id}/{container.name.lstrip('/')}",
            result="queued",
            request_metadata={"job_id": job.id},
        )
    )
    db.add(JobEvent(job_id=job.id, message="Container restart queued"))
    db.add(
        SystemEvent(
            event_type="job_progress",
            target_type="job",
            target_id=job.id,
            data={
                "job_id": job.id,
                "status": job.status,
                "progress": job.progress,
                "message": "Container restart queued",
            },
        )
    )
    if idempotency_key:
        db.add(
            IdempotencyRecord(
                token_id=principal.id,
                action="container_restart",
                key=idempotency_key,
                request_hash=fingerprint,
                job_id=job.id,
            )
        )
    db.commit()
    db.refresh(job)
    return job
