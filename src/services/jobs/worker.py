import asyncio
import logging
import os
import socket
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import docker
from pydantic import ValidationError
from sqlalchemy import and_, or_
from sqlalchemy.orm import Session

from src.agent.schemas import AgentDeploymentRequest, AgentDeploymentResponse
from src.clients.docker_client import client_for
from src.contracts.jobs import (
    AppDeployJobPayload,
    ContainerRestartJobPayload,
    StatusRefreshJobPayload,
)
from src.database.database import SessionLocal
from src.database.models.entities import (
    AuditEvent,
    Deployment,
    Job,
    JobEvent,
    Server,
    SystemEvent,
)
from src.services.container_actions import (
    ProtectedContainerError,
    protected_container_names,
    resolve_restart_target,
)
from src.services.deployments.agent import (
    DeploymentAgentConfigurationError,
    DeploymentAgentError,
    DeploymentAgentUnavailable,
    deploy_to_agent,
)
from src.services.deployments.policy import (
    DeploymentPolicyError,
    load_deployment_config,
)
from src.services.health_checks import probe_health_checks
from src.services.startup_seed import probe_infrastructure

log = logging.getLogger(__name__)
JOB_LEASE_SECONDS = 1800
POLL_INTERVAL_SECONDS = 0.5


class PermanentJobError(Exception):
    pass


def _record_event(db: Session, job: Job, message: str, level: str = "INFO") -> None:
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


def _claim_job(worker_id: str, session_factory=SessionLocal) -> tuple[str, str, dict] | None:
    now = datetime.now(timezone.utc)
    expired_before = now - timedelta(seconds=JOB_LEASE_SECONDS)
    with session_factory() as db:
        stale = (
            db.query(Job)
            .filter(
                Job.status == "running",
                Job.locked_at < expired_before,
                Job.attempt_count >= Job.max_attempts,
            )
            .with_for_update(skip_locked=True)
            .all()
        )
        for job in stale:
            job.status = "failed"
            job.finished_at = now
            job.locked_at = None
            job.worker_id = None
            job.error_summary = "Worker lease expired after maximum attempts"
            _record_event(db, job, job.error_summary, "ERROR")

        job = (
            db.query(Job)
            .filter(
                or_(
                    and_(Job.status == "queued", Job.available_at <= now),
                    and_(
                        Job.status == "running",
                        Job.locked_at < expired_before,
                        Job.attempt_count < Job.max_attempts,
                    ),
                )
            )
            .order_by(Job.created_at, Job.id)
            .with_for_update(skip_locked=True)
            .first()
        )
        if job is None:
            db.commit()
            return None
        job.status = "running"
        job.progress = max(job.progress, 5)
        job.attempt_count += 1
        job.locked_at = now
        job.worker_id = worker_id
        job.updated_at = now
        job.error_summary = None
        deployment_id = (job.payload or {}).get("deployment_id")
        if deployment_id:
            deployment = db.get(Deployment, deployment_id)
            if deployment:
                deployment.status = "running"
                deployment.started_at = now
        _record_event(db, job, "Job execution started")
        result = (job.id, job.type, dict(job.payload or {}))
        db.commit()
        return result


def _restart_container(
    payload: ContainerRestartJobPayload, session_factory=SessionLocal
) -> None:
    server_id = payload.server_id
    container_id = payload.container_id
    with session_factory() as db:
        server = db.get(Server, server_id)
        if server is None or not server.enabled:
            raise PermanentJobError("Target server is unavailable")
        if server.connector_type == "http":
            raise PermanentJobError("Read-only Docker connectors cannot restart containers")
        server_config = SimpleNamespace(
            address=server.address,
            ssh_user=server.ssh_user,
            ssh_key_path=server.ssh_key_path,
            connector_type=server.connector_type,
        )
        protected = protected_container_names(db, server_id)

    client = client_for(server_config)
    try:
        client.connect()
        container = resolve_restart_target(client, container_id, protected)
        container.restart(timeout=10)
    except ProtectedContainerError as exc:
        raise PermanentJobError("Protected containers cannot be restarted") from exc
    except docker.errors.NotFound as exc:
        raise PermanentJobError("Container no longer exists") from exc
    finally:
        client.close()


def _execute_job(
    job_type: str,
    payload: dict,
    job_id: str,
    session_factory=SessionLocal,
) -> AgentDeploymentResponse | None:
    payload_models = {
        "container_restart": ContainerRestartJobPayload,
        "status_refresh": StatusRefreshJobPayload,
        "app_deploy": AppDeployJobPayload,
    }
    payload_model = payload_models.get(job_type)
    if payload_model is None:
        raise PermanentJobError("Unsupported job type")
    try:
        typed_payload = payload_model.model_validate(payload)
    except ValidationError:
        raise PermanentJobError("Invalid job payload") from None
    if isinstance(typed_payload, ContainerRestartJobPayload):
        _restart_container(typed_payload, session_factory)
    elif isinstance(typed_payload, StatusRefreshJobPayload):
        probe_infrastructure(
            {typed_payload.server_id} if typed_payload.server_id else None
        )
        probe_health_checks()
    else:
        return _deploy_application(typed_payload, job_id, session_factory)


def _prepare_agent_deployment(
    payload: AppDeployJobPayload,
    job_id: str,
    session_factory=SessionLocal,
) -> tuple[str, AgentDeploymentRequest]:
    application_id = payload.application_id
    server_id = payload.server_id
    deployment_id = payload.deployment_id
    request_data = payload.request
    with session_factory() as db:
        try:
            application, server, configured = load_deployment_config(
                db,
                application_id,
                server_id,
                request_data.commit_sha,
                request_data.dry_run,
            )
        except DeploymentPolicyError as exc:
            raise PermanentJobError(exc.message) from exc
        if configured != request_data:
            raise PermanentJobError("Application deployment configuration changed after queuing")
        protected = sorted(
            set(payload.protected_containers)
            | protected_container_names(db, server_id)
        )
        if application.id.lower() in {name.lower().lstrip("/") for name in protected}:
            raise PermanentJobError("Protected applications cannot be deployed")
        deployment = db.get(Deployment, deployment_id)
        if deployment is None:
            raise PermanentJobError("Deployment record is missing")
        repository = application.repository

    previous_commit = payload.previous_commit
    if previous_commit == request_data.commit_sha:
        previous_commit = None
    if not repository:
        raise PermanentJobError("Application repository is missing")
    try:
        agent_payload = AgentDeploymentRequest(
            job_id=job_id,
            deployment_id=deployment_id,
            manifest=request_data.manifest,
            repository=repository,
            commit_sha=request_data.commit_sha,
            previous_commit=previous_commit,
            protected_containers=protected,
            dry_run=request_data.dry_run,
        )
    except ValidationError:
        raise PermanentJobError("Invalid deployment agent request") from None
    return server_id, agent_payload


def _deploy_application(
    payload: AppDeployJobPayload,
    job_id: str,
    session_factory=SessionLocal,
) -> AgentDeploymentResponse:
    server_id, agent_payload = _prepare_agent_deployment(
        payload,
        job_id,
        session_factory,
    )
    try:
        result = deploy_to_agent(server_id, agent_payload)
    except DeploymentAgentConfigurationError as exc:
        raise PermanentJobError(str(exc)) from exc
    except DeploymentAgentUnavailable:
        raise
    except DeploymentAgentError:
        raise PermanentJobError("Deployment agent rejected the request") from None
    if result.status == "failed":
        raise PermanentJobError("Deployment health checks failed and rollback was unsuccessful")
    return result


def _finish_rolled_back(
    db: Session,
    job: Job,
    deployment: Deployment | None,
    now: datetime,
) -> None:
    job.status = "failed"
    job.progress = 100
    job.error_summary = "Deployment failed; the previous release was restored"
    job.finished_at = now
    if deployment:
        deployment.status = "rolled_back"
        deployment.rollback_of = (job.payload or {}).get("previous_deployment_id")
        deployment.finished_at = now
    _record_event(db, job, job.error_summary, "ERROR")


def _finish_success(
    db: Session,
    job: Job,
    deployment: Deployment | None,
    outcome: AgentDeploymentResponse | None,
    now: datetime,
) -> None:
    job.status = "completed"
    job.progress = 100
    job.error_summary = None
    job.finished_at = now
    if deployment:
        deployment.status = "dry_run" if outcome and outcome.status == "dry_run" else "healthy"
        deployment.finished_at = now
    _record_event(db, job, "Job completed")


def _failure_message(error: Exception) -> str:
    if isinstance(error, PermanentJobError):
        return str(error) or "Job execution failed"
    if isinstance(error, (docker.errors.DockerException, ConnectionError, OSError)):
        return "Docker host is temporarily unavailable"
    return "Job execution failed"


def _finish_failure(
    db: Session,
    job: Job,
    deployment: Deployment | None,
    error: Exception,
    now: datetime,
) -> None:
    message = _failure_message(error)
    if not isinstance(error, PermanentJobError) and job.attempt_count < job.max_attempts:
        job.status = "queued"
        job.available_at = now + timedelta(seconds=min(60, 2 ** job.attempt_count))
        job.error_summary = message
        if deployment:
            deployment.status = "queued"
        _record_event(db, job, "Temporary failure; retry scheduled", "WARN")
        return
    job.status = "failed"
    job.progress = 100
    job.error_summary = message
    job.finished_at = now
    if deployment:
        deployment.status = "failed"
        deployment.finished_at = now
    _record_event(db, job, message, "ERROR")


def _record_terminal_audit(db: Session, job: Job) -> None:
    if job.status not in {"completed", "failed"} or not (job.payload or {}).get("actor"):
        return
    action = {
        "app_deploy": "deploy_application",
        "container_restart": "restart_container",
        "status_refresh": "refresh_status",
    }.get(job.type, "run_job")
    target_id = (
        (job.payload or {}).get("application_id")
        or (job.payload or {}).get("container_name")
        or (job.payload or {}).get("server_id")
        or "unknown"
    )
    db.add(
        AuditEvent(
            actor=job.payload["actor"],
            action=action,
            target=f"{(job.payload or {}).get('server_id', 'unknown')}:{target_id}",
            result=job.status,
            request_metadata={"job_id": job.id},
        )
    )


def _finish_job(
    job_id: str,
    error: Exception | None,
    outcome: AgentDeploymentResponse | None = None,
    session_factory=SessionLocal,
) -> None:
    now = datetime.now(timezone.utc)
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is None or job.status != "running":
            return
        deployment_id = (job.payload or {}).get("deployment_id")
        deployment = db.get(Deployment, deployment_id) if deployment_id else None
        if error is None and outcome and outcome.status == "rolled_back":
            _finish_rolled_back(db, job, deployment, now)
        elif error is None:
            _finish_success(db, job, deployment, outcome, now)
        else:
            _finish_failure(db, job, deployment, error, now)
        job.locked_at = None
        job.worker_id = None
        job.updated_at = now
        _record_terminal_audit(db, job)
        db.commit()


def process_next_job(worker_id: str, session_factory=SessionLocal) -> bool:
    claimed = _claim_job(worker_id, session_factory)
    if claimed is None:
        return False
    job_id, job_type, payload = claimed
    try:
        outcome = _execute_job(
            job_type,
            payload,
            job_id,
            session_factory,
        )
    except Exception as exc:
        log.error("Job %s failed (%s)", job_id, type(exc).__name__)
        _finish_job(job_id, exc, session_factory=session_factory)
    else:
        _finish_job(job_id, None, outcome, session_factory)
    return True


async def worker_loop() -> None:
    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    while True:
        try:
            processed = await asyncio.to_thread(process_next_job, worker_id)
        except Exception as exc:
            log.error("Job worker poll failed (%s)", type(exc).__name__)
            processed = False
        if not processed:
            await asyncio.sleep(POLL_INTERVAL_SECONDS)
