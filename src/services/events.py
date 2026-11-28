import json

from sqlalchemy.orm import Session

from src.database.models.entities import SystemEvent


def record_status_change(
    db: Session,
    *,
    target_type: str,
    target_id: str,
    previous_status: str,
    status: str,
    server_ids: list[str] | None = None,
) -> None:
    db.add(
        SystemEvent(
            event_type="status_changed",
            target_type=target_type,
            target_id=target_id,
            data={
                "previous_status": previous_status,
                "status": status,
                "server_ids": sorted(server_ids or []),
            },
        )
    )


def event_payload(event: SystemEvent) -> str:
    return json.dumps(
        {
            "id": str(event.id),
            "type": event.event_type,
            "target_type": event.target_type,
            "target_id": event.target_id,
            "created_at": event.created_at.isoformat(),
            "data": event.data,
        },
        separators=(",", ":"),
    )
