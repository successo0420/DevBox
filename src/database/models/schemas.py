from datetime import datetime
from typing import Any, Generic, List, Optional, TypeVar

from pydantic import BaseModel, ConfigDict, Field, computed_field

from src.contracts.api import ErrorBody, ErrorEnvelope, HealthResponse

__all__ = ["ErrorBody", "ErrorEnvelope", "HealthResponse"]

T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    items: list[T]
    next_cursor: str | None = None
    limit: int


class ActionRead(BaseModel):
    name: str
    allowed: bool
    reason: str | None = None


def _severity(status: str) -> str:
    if status in {"healthy", "running", "completed"}:
        return "ok"
    if status in {"unreachable", "stopped", "not_found", "failed"}:
        return "critical"
    return "warn"


class ContainerRead(BaseModel):
    id: str
    name: str
    status: str
    image: str
    created: str | None = None
    ports: dict[str, Any]
    protected: bool
    status_since: datetime | None = None
    actions: list[ActionRead] = Field(default_factory=list)

    @computed_field
    @property
    def severity(self) -> str:
        return _severity(self.status)


class ContainerPage(BaseModel):
    server_id: str
    items: list[ContainerRead]
    next_cursor: str | None = None
    limit: int

class ServerRead(BaseModel):
    id: str
    name: str
    address: str
    connector_type: str
    enabled: bool
    status: str
    last_seen_at: Optional[datetime] = None
    last_checked_at: datetime | None = None
    status_since: datetime | None = None
    actions: list[ActionRead] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)

    @computed_field
    @property
    def severity(self) -> str:
        return _severity(self.status)


class RestartRequest(BaseModel):
    container_id: str = Field(min_length=1, max_length=128)
    reason: str = Field(min_length=1, max_length=500)

    model_config = ConfigDict(from_attributes=True)
class ApplicationRead(BaseModel):
    id: str
    display_name: str
    management_mode: str
    repository: Optional[str] = None
    branch: str
    working_dir: str
    compose_path: str
    allowed_hosts: List[str]
    protected_containers: List[str]
    source: str = "registry"
    hostname_route: Optional[str] = None
    upstream_port: Optional[int] = None
    health_status: str | None = None
    health_status_code: int | None = None
    health_checked_at: datetime | None = None
    health_status_since: datetime | None = None
    status: str = "unknown"
    last_seen_host: Optional[str] = None
    last_checked_at: Optional[datetime] = None
    status_since: datetime | None = None
    actions: list[ActionRead] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)

    @computed_field
    @property
    def severity(self) -> str:
        return _severity(self.status)


class JobResponse(BaseModel):
    id: str
    type: str
    status: str
    progress: int
    error_summary: Optional[str] = None
    created_at: datetime
    updated_at: datetime
    attempt_count: int
    actions: list[ActionRead] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


class JobEventRead(BaseModel):
    id: int
    timestamp: datetime
    level: str
    message: str
    safe_metadata: dict[str, Any]

    model_config = ConfigDict(from_attributes=True)


class JobDetailResponse(JobResponse):
    events: list[JobEventRead]


class DeploymentRead(BaseModel):
    id: str
    application_id: str
    host_id: str
    commit_or_digest: str | None = None
    requested_by: str
    status: str
    dry_run: bool
    started_at: datetime
    finished_at: datetime | None = None
    rollback_of: str | None = None

    model_config = ConfigDict(from_attributes=True)


class SystemEventRead(BaseModel):
    id: str
    event_type: str
    target_type: str
    target_id: str
    created_at: datetime
    data: dict[str, Any]


class OverviewCounts(BaseModel):
    servers: dict[str, int]
    applications: dict[str, int]


class OverviewResponse(BaseModel):
    counts: OverviewCounts
    unhealthy_servers: list[ServerRead]
    unhealthy_applications: list[ApplicationRead]
    active_jobs: list[JobResponse]
    recent_events: list[SystemEventRead]


class ApplicationHealthResponse(BaseModel):
    application_id: str
    health_status: str
    status_code: int | None = None
    checked_at: datetime | None = None
    status_since: datetime | None = None


class StreamTicketRequest(BaseModel):
    stream_type: str = Field(pattern="^(events|logs)$")
    server_id: str | None = Field(default=None, min_length=1, max_length=64)
    container_id: str | None = Field(default=None, min_length=1, max_length=128)


class StreamTicketResponse(BaseModel):
    ticket: str
    expires_at: datetime
    stream_type: str


class LogEntry(BaseModel):
    timestamp: str
    level: str
    message: str


class LogsResponse(BaseModel):
    server_id: str
    container_id: str
    tail: int
    count: int
    entries: list[LogEntry]


class AuditEventRead(BaseModel):
    id: str
    actor: str
    action: str
    target: str
    timestamp: datetime
    result: str
    request_metadata: dict[str, Any]