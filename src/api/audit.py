from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import or_
from sqlalchemy.orm import Session

from src.api.auth import require_read
from src.database.database import get_db
from src.database.models.entities import AuditEvent
from src.database.models.schemas import AuditEventRead, ErrorEnvelope, Page

router = APIRouter(
    prefix="/api/v1",
    tags=["audit"],
    dependencies=[Depends(require_read)],
    responses={
        code: {"model": ErrorEnvelope}
        for code in (400, 401, 403, 404, 409, 422, 429, 500, 502, 503)
    },
)


@router.get("/audit", response_model=Page[AuditEventRead])
def list_audit_events(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
) -> Page[AuditEventRead]:
    query = db.query(AuditEvent)
    if status_filter:
        query = query.filter(AuditEvent.result == status_filter)
    if server_filter:
        query = query.filter(
            or_(
                AuditEvent.target.startswith(f"{server_filter}:"),
                AuditEvent.target.contains(f"/servers/{server_filter}/"),
            )
        )
    if app_filter:
        query = query.filter(AuditEvent.target.endswith(f":{app_filter}"))
    if since:
        query = query.filter(AuditEvent.timestamp >= since)
    if cursor:
        try:
            cursor_id = int(cursor)
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_cursor", "message": "Audit cursor must be an integer"},
            ) from None
        if cursor_id < 1:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_cursor", "message": "Audit cursor must be positive"},
            )
        query = query.filter(AuditEvent.id > cursor_id)

    events = query.order_by(AuditEvent.id).limit(limit + 1).all()
    has_more = len(events) > limit
    events = events[:limit]
    return Page(
        items=[
            AuditEventRead(
                id=str(event.id),
                actor=event.actor,
                action=event.action,
                target=event.target,
                timestamp=event.timestamp,
                result=event.result,
                request_metadata=event.request_metadata or {},
            )
            for event in events
        ],
        next_cursor=str(events[-1].id) if has_more and events else None,
        limit=limit,
    )
