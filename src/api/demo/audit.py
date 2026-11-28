from datetime import datetime

from fastapi import APIRouter, Depends, Query

from src.api.demo.common import _require_read, _utc_datetime
from src.database.models.schemas import (
    AuditEventRead,
    Page,
)
from src.services.demo_state import state

router = APIRouter()

@router.get("/audit", response_model=Page[AuditEventRead])
def list_audit(
    status_filter: str | None = Query(None, alias="status"),
    server_filter: str | None = Query(None, alias="server"),
    app_filter: str | None = Query(None, alias="app"),
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> Page[AuditEventRead]:
    items = state.audit_snapshot()
    if status_filter:
        items = [item for item in items if item.result == status_filter]
    if server_filter:
        items = [
            item
            for item in items
            if item.target.startswith(f"{server_filter}:")
            or f"/servers/{server_filter}/" in item.target
        ]
    if app_filter:
        items = [item for item in items if item.target.endswith(f":{app_filter}")]
    if since:
        since_utc = _utc_datetime(since)
        items = [
            item for item in items if _utc_datetime(item.timestamp) >= since_utc
        ]
    return state.page(items, limit, cursor)
