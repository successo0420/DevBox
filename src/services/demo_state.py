import hashlib
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Generator, TypedDict

from fastapi import HTTPException

from src.database.models.schemas import (
    ActionRead,
    ApplicationRead,
    AuditEventRead,
    ContainerRead,
    DeploymentRead,
    JobDetailResponse,
    JobEventRead,
    LogEntry,
    Page,
    ServerRead,
    SystemEventRead,
)


class TicketRecord(TypedDict):
    actor: str
    type: str
    target: dict[str, str]
    expires: datetime


class DemoState:
    def __init__(self) -> None:
        self.started = datetime.now(timezone.utc)
        self._servers = [
            ServerRead(
                id="node-1",
                name="Core Web Services",
                address="100.92.129.59",
                connector_type="ssh",
                enabled=True,
                status="healthy",
                last_seen_at=self.started,
                last_checked_at=self.started,
                status_since=self.started - timedelta(hours=5),
                actions=[],
            ),
            ServerRead(
                id="node-2",
                name="Storage and Infrastructure",
                address="100.99.6.15",
                connector_type="http",
                enabled=True,
                status="unreachable",
                last_seen_at=self.started - timedelta(minutes=8),
                last_checked_at=self.started,
                status_since=self.started - timedelta(minutes=8),
                actions=[],
            ),
        ]
        self._applications = [
            ApplicationRead(
                id="email-budget-tracker",
                display_name="Email Budget Tracker",
                management_mode="full_deploy",
                repository="https://git.example.test/home/budget-tracker",
                branch="main",
                working_dir="/opt/budget-tracker",
                compose_path="docker-compose.yml",
                allowed_hosts=["node-1"],
                protected_containers=[],
                source="registry",
                hostname_route="docker.finance",
                upstream_port=8080,
                status="running",
                last_seen_host="node-1",
                last_checked_at=self.started,
                status_since=self.started - timedelta(hours=2),
                health_status="healthy",
                health_status_code=200,
                health_checked_at=self.started,
                health_status_since=self.started - timedelta(hours=2),
                actions=[ActionRead(name="deploy", allowed=True)],
            ),
            ApplicationRead(
                id="node-2-storage",
                display_name="Node 2 Storage Stack",
                management_mode="monitor_only",
                repository=None,
                branch="main",
                working_dir="/opt/stacks/storage",
                compose_path="docker-compose.yml",
                allowed_hosts=["node-2"],
                protected_containers=["postgres_db", "redis_cache"],
                source="registry",
                status="unknown",
                last_seen_host=None,
                last_checked_at=self.started,
                status_since=self.started - timedelta(minutes=8),
                actions=[ActionRead(name="deploy", allowed=False, reason="monitor_only")],
            ),
        ]
        self._containers = {
            "node-1": [
                ContainerRead(
                    id="9a31be7d4eaa",
                    name="budget-tracker",
                    status="running",
                    image="registry.example.test/budget-tracker:1.4.2",
                    created=(self.started - timedelta(days=4)).isoformat(),
                    ports={"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]},
                    protected=False,
                    status_since=self.started - timedelta(hours=2),
                    actions=[ActionRead(name="restart", allowed=True)],
                ),
                ContainerRead(
                    id="1bc2d3e4f567",
                    name="caddy",
                    status="running",
                    image="caddy:2",
                    created=(self.started - timedelta(days=12)).isoformat(),
                    ports={"80/tcp": [{"HostIp": "127.0.0.1", "HostPort": "80"}]},
                    protected=True,
                    status_since=self.started - timedelta(days=12),
                    actions=[ActionRead(name="restart", allowed=False, reason="protected_container")],
                ),
            ],
            "node-2": [],
        }
        self._logs = [
            LogEntry(
                timestamp=(self.started - timedelta(seconds=42)).isoformat(),
                level="INFO",
                message="HTTP server ready on port 8080",
            ),
            LogEntry(
                timestamp=(self.started - timedelta(seconds=12)).isoformat(),
                level="WARN",
                message="Database connection retry; password=[REDACTED]",
            ),
        ]
        self._events = [
            SystemEventRead(
                id="1",
                event_type="status_changed",
                target_type="server",
                target_id="node-2",
                created_at=self.started - timedelta(minutes=8),
                data={"previous_status": "healthy", "status": "unreachable", "server_ids": ["node-2"]},
            ),
            SystemEventRead(
                id="2",
                event_type="health_changed",
                target_type="application",
                target_id="email-budget-tracker",
                created_at=self.started - timedelta(hours=2),
                data={"previous_status": "unhealthy", "status": "healthy", "status_code": 200, "server_ids": ["node-1"]},
            ),
        ]
        self._tickets: dict[str, TicketRecord] = {}
        self._jobs: dict[str, JobDetailResponse] = {}
        self._job_targets: dict[str, dict] = {}
        self._deployments: dict[str, DeploymentRead] = {}
        self._audit: list[AuditEventRead] = []
        self._idempotency: dict[tuple[str, str, str], tuple[str, str]] = {}
        self._stream_slots = threading.BoundedSemaphore(8)
        self._lock = threading.RLock()

    def page(self, items: list, limit: int, cursor: str | None) -> Page:
        if cursor:
            items = [item for item in items if item.id > cursor]
        items.sort(key=lambda item: item.id)
        has_more = len(items) > limit
        page = items[:limit]
        return Page(
            items=page,
            next_cursor=page[-1].id if has_more and page else None,
            limit=limit,
        )

    @staticmethod
    def _job_event(message: str, level: str = "INFO") -> JobEventRead:
        return JobEventRead(
            id=int(time.time_ns() % 2_000_000_000),
            timestamp=datetime.now(timezone.utc),
            level=level,
            message=message,
            safe_metadata={},
        )

    def make_job(self, job_type: str, payload: dict, actor: str) -> JobDetailResponse:
        now = datetime.now(timezone.utc)
        job_id = str(uuid.uuid4())
        job = JobDetailResponse(
            id=job_id,
            type=job_type,
            status="completed",
            progress=100,
            created_at=now,
            updated_at=now,
            attempt_count=1,
            events=[
                self._job_event("Job accepted"),
                self._job_event("Demo operation completed"),
            ],
        )
        with self._lock:
            self._jobs[job_id] = job
            self._job_targets[job_id] = dict(payload)
            self._events.append(
                SystemEventRead(
                    id=str(int(self._events[-1].id) + 1),
                    event_type="job_progress",
                    target_type="job",
                    target_id=job_id,
                    created_at=now,
                    data={"job_id": job_id, "status": "completed", "progress": 100},
                )
            )
            self._audit.append(
                AuditEventRead(
                    id=str(len(self._audit) + 1),
                    actor=actor,
                    action=job_type,
                    target=payload.get("target", "demo"),
                    timestamp=now,
                    result="completed",
                    request_metadata={},
                )
            )
        return job

    def idempotent(
        self,
        action: str,
        actor: str,
        key: str | None,
        payload: dict,
    ) -> JobDetailResponse | None:
        if not key:
            return None
        fingerprint = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        identity = (actor, action, key)
        with self._lock:
            existing = self._idempotency.get(identity)
            if existing:
                prior_hash, job_id = existing
                if prior_hash != fingerprint:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "code": "idempotency_conflict",
                            "message": "Idempotency-Key was already used for a different request",
                        },
                    )
                return self._jobs[job_id]
            job = self.make_job(action, payload, actor)
            self._idempotency[identity] = (fingerprint, job.id)
            return job

    def get_server(self, server_id: str) -> ServerRead:
        with self._lock:
            server = next((server for server in self._servers if server.id == server_id), None)
        if server is None:
            raise HTTPException(
                status_code=404,
                detail={"code": "server_not_found", "message": "Server not found"},
            )
        return server

    def servers_snapshot(self) -> list[ServerRead]:
        with self._lock:
            return list(self._servers)

    def applications_snapshot(self) -> list[ApplicationRead]:
        with self._lock:
            return list(self._applications)

    def get_application(self, application_id: str) -> ApplicationRead | None:
        with self._lock:
            return next(
                (app for app in self._applications if app.id == application_id),
                None,
            )

    def containers_snapshot(self, server_id: str) -> list[ContainerRead]:
        with self._lock:
            if server_id not in self._containers:
                raise HTTPException(
                    status_code=404,
                    detail={"code": "server_not_found", "message": "Server not found"},
                )
            return list(self._containers[server_id])

    def logs_snapshot(self, tail: int | None = None) -> list[LogEntry]:
        with self._lock:
            entries = list(self._logs)
        return entries[-tail:] if tail is not None else entries

    def events_snapshot(self) -> list[SystemEventRead]:
        with self._lock:
            return list(self._events)

    def jobs_snapshot(self) -> tuple[list[JobDetailResponse], dict[str, dict]]:
        with self._lock:
            return list(self._jobs.values()), dict(self._job_targets)

    def get_job(self, job_id: str) -> JobDetailResponse | None:
        with self._lock:
            return self._jobs.get(job_id)

    def audit_snapshot(self) -> list[AuditEventRead]:
        with self._lock:
            return list(self._audit)

    def deployments_snapshot(self) -> list[DeploymentRead]:
        with self._lock:
            return list(self._deployments.values())

    def get_deployment(self, deployment_id: str) -> DeploymentRead | None:
        with self._lock:
            return self._deployments.get(deployment_id)

    def make_deployment_job(
        self,
        application_id: str,
        server_id: str,
        commit_sha: str,
        dry_run: bool,
        actor: str,
        idempotency_key: str | None,
        rollback_of: str | None = None,
    ) -> JobDetailResponse:
        now = datetime.now(timezone.utc)
        request_fingerprint = {
            "target": f"{server_id}:{application_id}",
            "application_id": application_id,
            "server_id": server_id,
            "commit_sha": commit_sha,
            "dry_run": dry_run,
            "rollback_of": rollback_of,
        }
        with self._lock:
            identity = (actor, "app_deploy", idempotency_key) if idempotency_key else None
            fingerprint = hashlib.sha256(
                json.dumps(
                    request_fingerprint,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest()
            if identity:
                existing = self._idempotency.get(identity)
                if existing:
                    prior_hash, job_id = existing
                    if prior_hash != fingerprint:
                        raise HTTPException(
                            status_code=409,
                            detail={
                                "code": "idempotency_conflict",
                                "message": "Idempotency-Key was already used for a different request",
                            },
                        )
                    return self._jobs[job_id]

            deployment_id = str(uuid.uuid4())
            payload = {**request_fingerprint, "deployment_id": deployment_id}
            deployment = DeploymentRead(
                id=deployment_id,
                application_id=application_id,
                host_id=server_id,
                commit_or_digest=commit_sha,
                requested_by=actor,
                status="dry_run" if dry_run else "healthy",
                dry_run=dry_run,
                started_at=now,
                finished_at=now,
                rollback_of=rollback_of,
            )
            job = self.make_job("app_deploy", payload, actor)
            self._deployments[deployment_id] = deployment
            if identity:
                self._idempotency[identity] = (fingerprint, job.id)
            return job

    def issue_ticket(
        self,
        token_hash: str,
        actor: str,
        stream_type: str,
        target: dict[str, str],
        expires: datetime,
    ) -> None:
        with self._lock:
            self._tickets[token_hash] = {
                "actor": actor,
                "type": stream_type,
                "target": dict(target),
                "expires": expires,
            }

    def acquire_stream_slot(self) -> bool:
        return self._stream_slots.acquire(blocking=False)

    def release_stream_slot(self) -> None:
        self._stream_slots.release()

    def consume_ticket(
        self,
        ticket: str,
        stream_type: str,
        target: dict[str, str] | None = None,
    ) -> TicketRecord:
        hashed = hashlib.sha256(ticket.encode()).hexdigest()
        with self._lock:
            value = self._tickets.pop(hashed, None)
        if (
            value is None
            or value["expires"] <= datetime.now(timezone.utc)
            or value["type"] != stream_type
            or (target is not None and value["target"] != target)
        ):
            raise HTTPException(
                status_code=401,
                detail={
                    "code": "invalid_stream_ticket",
                    "message": "Stream ticket is invalid or expired",
                },
            )
        return value

    def event_stream(self, after: int) -> Generator[str, None, None]:
        try:
            for event in self.events_snapshot():
                if int(event.id) <= after:
                    continue
                value = event.model_dump(mode="json")
                yield f"id: {event.id}\nevent: update\ndata: {json.dumps(value, separators=(',', ':'))}\n\n"
            yield ": demo stream complete\n\n"
        finally:
            self.release_stream_slot()


state = DemoState()
