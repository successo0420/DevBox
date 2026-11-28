import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.database.database import Base


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Server(Base):
    __tablename__ = "devbox_servers"

    id: Mapped[str] = mapped_column(
        String(64), primary_key=True
    )  # e.g., "node-1", "node-2"
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    address: Mapped[str] = mapped_column(String(255), nullable=False)  # "100.92.129.59"
    connector_type: Mapped[str] = mapped_column(
        String(32), default="ssh"
    )  # "ssh" or "local_socket"
    ssh_user: Mapped[str] = mapped_column(String(64), default="devbox")
    ssh_key_path: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    status: Mapped[str] = mapped_column(
        String(32), default="unknown"
    )  # healthy, unreachable
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    status_since: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class Application(Base):
    __tablename__ = "devbox_applications"

    id: Mapped[str] = mapped_column(
        String(64), primary_key=True
    )  # e.g., "email-budget-tracker"
    display_name: Mapped[str] = mapped_column(String(128), nullable=False)
    management_mode: Mapped[str] = mapped_column(
        String(32), default="monitor_only"
    )  # "full_deploy" or "monitor_only"
    repository: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    branch: Mapped[str] = mapped_column(String(64), default="main")
    working_dir: Mapped[str] = mapped_column(
        String(255), nullable=False
    )  # e.g., "/opt/budget-tracker"
    compose_path: Mapped[str] = mapped_column(String(255), default="docker-compose.yml")
    allowed_hosts: Mapped[List[str]] = mapped_column(JSONB, default=list)  # ["node-1"]
    protected_containers: Mapped[List[str]] = mapped_column(
        JSONB, default=list
    )  # ["caddy", "vaultwarden"]
    health_check_url: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    health_status: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    health_status_code: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    health_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    health_status_since: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    hostname_route: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    upstream_port: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    source: Mapped[str] = mapped_column(String(32), default="registry")

    # --- runtime state, written by the startup seed / health probes ---
    # running, degraded, stopped, not_found, unknown
    status: Mapped[str] = mapped_column(String(32), default="unknown")
    last_seen_host: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    status_since: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class Deployment(Base):
    __tablename__ = "devbox_deployments"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    application_id: Mapped[str] = mapped_column(
        ForeignKey("devbox_applications.id"), nullable=False
    )
    host_id: Mapped[str] = mapped_column(
        ForeignKey("devbox_servers.id"), nullable=False
    )
    commit_or_digest: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    requested_by: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32), default="queued"
    )  # queued, running, healthy, failed, rolled_back
    dry_run: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    finished_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    rollback_of: Mapped[Optional[str]] = mapped_column(
        ForeignKey("devbox_deployments.id"), nullable=True
    )


class Job(Base):
    __tablename__ = "devbox_jobs"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    type: Mapped[str] = mapped_column(
        String(64), nullable=False
    )  # "container_restart", "app_deploy"
    status: Mapped[str] = mapped_column(
        String(32), default="queued"
    )  # queued, running, completed, failed
    progress: Mapped[int] = mapped_column(Integer, default=0)
    attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, default=3)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    locked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    worker_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    error_summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now
    )

    events: Mapped[List["JobEvent"]] = relationship(
        "JobEvent", back_populates="job", cascade="all, delete-orphan"
    )


class JobEvent(Base):
    __tablename__ = "devbox_job_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(
        ForeignKey("devbox_jobs.id", ondelete="CASCADE"), nullable=False
    )
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    level: Mapped[str] = mapped_column(String(16), default="INFO")  # INFO, WARN, ERROR
    message: Mapped[str] = mapped_column(Text, nullable=False)
    safe_metadata: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)

    job: Mapped["Job"] = relationship("Job", back_populates="events")


class AuditEvent(Base):
    __tablename__ = "devbox_audit_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    actor: Mapped[str] = mapped_column(
        String(128), nullable=False
    )
    action: Mapped[str] = mapped_column(
        String(64), nullable=False
    )  # "restart_container", "trigger_deploy"
    target: Mapped[str] = mapped_column(
        String(128), nullable=False
    )  # "node-1:vaultwarden"
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    result: Mapped[str] = mapped_column(
        String(32), nullable=False
    )  # "queued", "denied", "completed"
    request_metadata: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)


class ApiToken(Base):
    __tablename__ = "devbox_api_tokens"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    name: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    scopes: Mapped[List[str]] = mapped_column(JSONB, nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    revoked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class IdempotencyRecord(Base):
    __tablename__ = "devbox_idempotency_records"
    __table_args__ = (
        UniqueConstraint("token_id", "action", "key", name="uq_devbox_idempotency"),
    )

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    token_id: Mapped[str] = mapped_column(
        ForeignKey("devbox_api_tokens.id"), nullable=False
    )
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    key: Mapped[str] = mapped_column(String(128), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    job_id: Mapped[str] = mapped_column(ForeignKey("devbox_jobs.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )


class WebhookDelivery(Base):
    __tablename__ = "devbox_webhook_deliveries"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    delivery_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    job_id: Mapped[str] = mapped_column(ForeignKey("devbox_jobs.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )


class SystemEvent(Base):
    __tablename__ = "devbox_system_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, index=True
    )
    data: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)


class StreamTicket(Base):
    __tablename__ = "devbox_stream_tickets"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    token_id: Mapped[str] = mapped_column(
        ForeignKey("devbox_api_tokens.id", ondelete="CASCADE"), nullable=False
    )
    ticket_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    stream_type: Mapped[str] = mapped_column(String(16), nullable=False)
    target: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    consumed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
