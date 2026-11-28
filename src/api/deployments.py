import hashlib
import hmac
import json
import time
from dataclasses import dataclass
from datetime import datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from src.api.auth import ApiToken, check_mutation_rate, require_deploy, require_read
from src.config import get_settings
from src.contracts.deployment import (
    DeploymentWebhookRequest,
    DeployRequest,
)
from src.contracts.jobs import AppDeployJobPayload
from src.database.database import get_db
from src.database.models.entities import (
    Application,
    AuditEvent,
    Deployment,
    IdempotencyRecord,
    Job,
    JobEvent,
    Server,
    SystemEvent,
    WebhookDelivery,
)
from src.database.models.schemas import (
    DeploymentRead,
    ErrorEnvelope,
    JobResponse,
    Page,
)
from src.services.container_actions import protected_container_names
from src.services.deployments.policy import (
    DeploymentPolicyError,
    load_deployment_config,
)

router = APIRouter(
    prefix="/api/v1",
    tags=["deployments"],
    responses={
        code: {"model": ErrorEnvelope}
        for code in (400, 401, 403, 404, 409, 422, 429, 500, 502, 503)
    },
)
WEBHOOK_TTL_SECONDS = 300
MAX_WEBHOOK_BODY_BYTES = 256 * 1024


@dataclass(frozen=True)
class TokenIdempotency:
    token_id: str
    key: str | None


@dataclass(frozen=True)
class WebhookIdempotency:
    key: str


def _lock(key: str, db: Session) -> None:
    db.execute(
        text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
        {"lock_key": key},
    )


def _load_config(
    db: Session,
    application_id: str,
    server_id: str,
    commit_sha: str,
    dry_run: bool,
    *,
    required_source: str | None = None,
) -> tuple[Application, Server, DeploymentWebhookRequest]:
    try:
        return load_deployment_config(
            db,
            application_id,
            server_id,
            commit_sha=commit_sha,
            dry_run=dry_run,
            required_source=required_source,
        )
    except DeploymentPolicyError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"code": exc.code, "message": exc.message},
        ) from None


def _deployment_fingerprint(
    request_data: DeploymentWebhookRequest,
    rollback_of: str | None,
) -> str:
    request = {
        "request": request_data.model_dump(mode="json"),
        "rollback_of": rollback_of,
    }
    return hashlib.sha256(
        json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _idempotent_job(
    db: Session,
    token_id: str,
    action: str,
    key: str | None,
    fingerprint: str,
) -> Job | None:
    if not key:
        return None
    db.query(ApiToken).filter(ApiToken.id == token_id).with_for_update().one()
    record = (
        db.query(IdempotencyRecord)
        .filter_by(token_id=token_id, action=action, key=key)
        .one_or_none()
    )
    if record is None:
        return None
    if record.request_hash != fingerprint:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "idempotency_conflict",
                "message": "Idempotency-Key was already used for a different request",
            },
        )
    return db.get(Job, record.job_id)


def _active_deployment(db: Session, app_id: str) -> bool:
    return (
        db.query(Job.id)
        .filter(
            Job.type == "app_deploy",
            Job.status.in_(("queued", "running")),
            Job.payload["application_id"].astext == app_id,
        )
        .first()
        is not None
    )


def _previous_good_deployment(
    db: Session,
    application_id: str,
    commit_sha: str,
) -> Deployment | None:
    return (
        db.query(Deployment)
        .filter(
            Deployment.application_id == application_id,
            Deployment.status == "healthy",
            Deployment.commit_or_digest != commit_sha,
        )
        .order_by(Deployment.started_at.desc(), Deployment.id.desc())
        .first()
    )


def _existing_webhook_job(
    db: Session,
    key: str,
    fingerprint: str,
) -> Job | None:
    delivery = db.query(WebhookDelivery).filter_by(delivery_key=key).one_or_none()
    if delivery is None:
        return None
    if delivery.request_hash != fingerprint:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "idempotency_conflict",
                "message": "Webhook delivery key was already used for a different request",
            },
        )
    return db.get(Job, delivery.job_id)


def _existing_idempotent_job(
    db: Session,
    idempotency: TokenIdempotency | WebhookIdempotency,
    fingerprint: str,
) -> Job | None:
    if isinstance(idempotency, TokenIdempotency) and idempotency.key:
        return _idempotent_job(
            db, idempotency.token_id, "deploy", idempotency.key, fingerprint
        )
    if isinstance(idempotency, WebhookIdempotency):
        return _existing_webhook_job(db, idempotency.key, fingerprint)
    return None


def _record_idempotency(
    db: Session,
    idempotency: TokenIdempotency | WebhookIdempotency,
    fingerprint: str,
    job_id: str,
) -> None:
    if isinstance(idempotency, TokenIdempotency) and idempotency.key:
        db.add(
            IdempotencyRecord(
                token_id=idempotency.token_id,
                action="deploy",
                key=idempotency.key,
                request_hash=fingerprint,
                job_id=job_id,
            )
        )
    elif isinstance(idempotency, WebhookIdempotency):
        db.add(
            WebhookDelivery(
                delivery_key=idempotency.key,
                request_hash=fingerprint,
                job_id=job_id,
            )
        )


def _queue_deployment(
    *,
    db: Session,
    application: Application,
    server: Server,
    request_data: DeploymentWebhookRequest,
    actor: str,
    idempotency: TokenIdempotency | WebhookIdempotency,
    rollback_of: str | None = None,
) -> Job:
    _lock(f"devbox-deploy-app:{application.id}", db)
    fingerprint = _deployment_fingerprint(request_data, rollback_of)
    previous_job = _existing_idempotent_job(db, idempotency, fingerprint)
    if previous_job:
        return previous_job
    if _active_deployment(db, application.id):
        raise HTTPException(
            status_code=409,
            detail={"code": "deployment_in_progress", "message": "A deployment is already queued or running for this application"},
        )

    previous = (
        _previous_good_deployment(db, application.id, request_data.commit_sha)
        if not request_data.dry_run
        else None
    )
    deployment = Deployment(
        application_id=application.id,
        host_id=server.id,
        commit_or_digest=request_data.commit_sha,
        requested_by=actor,
        status="queued",
        dry_run=request_data.dry_run,
        rollback_of=rollback_of,
    )
    db.add(deployment)
    db.flush()
    protected = sorted(protected_container_names(db, server.id))
    job = Job(
        type="app_deploy",
        status="queued",
        payload=AppDeployJobPayload(
            application_id=application.id,
            server_id=server.id,
            deployment_id=deployment.id,
            actor=actor,
            request=request_data,
            previous_commit=previous.commit_or_digest if previous else None,
            previous_deployment_id=previous.id if previous else None,
            protected_containers=protected,
        ).model_dump(mode="json"),
    )
    db.add(job)
    db.flush()
    db.add(
        AuditEvent(
            actor=actor,
            action="deploy_application",
            target=f"{server.id}:{application.id}",
            result="queued",
            request_metadata={"job_id": job.id, "deployment_id": deployment.id},
        )
    )
    db.add(JobEvent(job_id=job.id, message="Deployment queued"))
    db.add(
        SystemEvent(
            event_type="job_progress",
            target_type="job",
            target_id=job.id,
            data={
                "job_id": job.id,
                "status": "queued",
                "progress": 0,
                "message": "Deployment queued",
            },
        )
    )
    _record_idempotency(db, idempotency, fingerprint, job.id)
    db.commit()
    db.refresh(job)
    return job


@router.post(
    "/deployments",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_deploy)],
)
def request_deployment(
    payload: DeployRequest,
    idempotency_key: str | None = Header(
        None, alias="Idempotency-Key", min_length=1, max_length=128
    ),
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_deploy),
) -> JobResponse:
    server_id = payload.target_host
    app_config, server, deploy_request = _load_config(
        db,
        payload.app_id,
        server_id,
        payload.commit_sha,
        payload.dry_run,
    )
    return _queue_deployment(
        db=db,
        application=app_config,
        server=server,
        request_data=deploy_request,
        actor=principal.name,
        idempotency=TokenIdempotency(principal.id, idempotency_key),
    )


@router.get("/deployments", response_model=Page[DeploymentRead])
def list_deployments(
    status_filter: str | None = Query(None, alias="status"),
    server: str | None = Query(None),
    app: str | None = Query(None),
    since: datetime | None = Query(None),
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> Page[DeploymentRead]:
    query = db.query(Deployment)
    if status_filter:
        query = query.filter(Deployment.status == status_filter)
    if server:
        query = query.filter(Deployment.host_id == server)
    if app:
        query = query.filter(Deployment.application_id == app)
    if since:
        query = query.filter(Deployment.started_at >= since)
    if cursor:
        query = query.filter(Deployment.id > cursor)
    rows = query.order_by(Deployment.id).limit(limit + 1).all()
    more = len(rows) > limit
    rows = rows[:limit]
    return Page(
        items=rows,
        next_cursor=rows[-1].id if more and rows else None,
        limit=limit,
    )


@router.get("/deployments/{deployment_id}", response_model=DeploymentRead)
def get_deployment(
    deployment_id: str,
    db: Session = Depends(get_db),
    _principal: ApiToken = Depends(require_read),
) -> DeploymentRead:
    deployment = db.get(Deployment, deployment_id)
    if deployment is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "deployment_not_found", "message": "Deployment not found"},
        )
    return deployment


@router.post(
    "/deployments/{deployment_id}/rollback",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_deploy)],
)
def rollback_deployment(
    deployment_id: str,
    idempotency_key: str | None = Header(
        None, alias="Idempotency-Key", min_length=1, max_length=128
    ),
    db: Session = Depends(get_db),
    principal: ApiToken = Depends(require_deploy),
) -> JobResponse:
    deployment = db.get(Deployment, deployment_id)
    if deployment is None or deployment.status != "healthy":
        raise HTTPException(
            status_code=404,
            detail={"code": "deployment_not_available", "message": "A successful deployment was not found"},
        )
    application, server, request_data = _load_config(
        db,
        deployment.application_id,
        deployment.host_id,
        deployment.commit_or_digest or "",
        False,
    )
    return _queue_deployment(
        db=db,
        application=application,
        server=server,
        request_data=request_data,
        actor=principal.name,
        idempotency=TokenIdempotency(principal.id, idempotency_key),
        rollback_of=deployment.id,
    )


async def _verify_ci_webhook_request(
    request: Request,
    idempotency_key: str | None,
    timestamp: str | None,
    signature: str | None,
) -> str:
    secret = get_settings().ci_webhook_secret
    if len(secret.encode()) < 32:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "webhook_unavailable",
                "message": "CI webhook authentication is not configured",
            },
        )
    if not idempotency_key or not timestamp or not signature:
        raise HTTPException(
            status_code=401,
            detail={
                "code": "invalid_webhook_signature",
                "message": "CI webhook signature is invalid or expired",
            },
        )
    try:
        sent_at = int(timestamp)
    except ValueError:
        sent_at = 0
    if abs(int(time.time()) - sent_at) > WEBHOOK_TTL_SECONDS:
        raise HTTPException(
            status_code=401,
            detail={
                "code": "invalid_webhook_signature",
                "message": "CI webhook signature is invalid or expired",
            },
        )
    body = await request.body()
    if len(body) > MAX_WEBHOOK_BODY_BYTES:
        raise HTTPException(
            status_code=413,
            detail={
                "code": "request_too_large",
                "message": "Webhook request body is too large",
            },
        )
    signed = timestamp.encode() + b"." + idempotency_key.encode() + b"." + body
    expected = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature):
        raise HTTPException(
            status_code=401,
            detail={
                "code": "invalid_webhook_signature",
                "message": "CI webhook signature is invalid or expired",
            },
        )
    request.state.api_token_name = "ci-webhook"
    return idempotency_key


def _load_ci_webhook_target(
    db: Session,
    payload: DeploymentWebhookRequest,
) -> tuple[Application, Server]:
    application, server, expected_request = _load_config(
        db,
        payload.manifest.app_id,
        payload.manifest.target_host,
        payload.commit_sha,
        payload.dry_run,
        required_source="ci",
    )
    if (
        payload.manifest != expected_request.manifest
        or payload.repository != expected_request.repository
        or payload.branch != expected_request.branch
    ):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "manifest_mismatch",
                "message": "CI manifest does not match the configured application",
            },
        )
    return application, server


@router.post(
    "/webhooks/ci-deploy",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={401: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
)
async def handle_ci_deploy(
    payload: DeploymentWebhookRequest,
    request: Request,
    idempotency_key: str | None = Header(
        None, alias="Idempotency-Key", min_length=1, max_length=128
    ),
    timestamp: str | None = Header(None, alias="X-DevBox-Timestamp"),
    signature: str | None = Header(None, alias="X-DevBox-Signature"),
    db: Session = Depends(get_db),
) -> JobResponse:
    idempotency_key = await _verify_ci_webhook_request(
        request,
        idempotency_key,
        timestamp,
        signature,
    )
    if not check_mutation_rate("ci-webhook"):
        raise HTTPException(
            status_code=429,
            detail={"code": "rate_limit_exceeded", "message": "Mutation rate limit exceeded"},
        )
    _lock(f"devbox-webhook:{idempotency_key}", db)
    _lock(f"devbox-deploy-app:{payload.manifest.app_id}", db)
    fingerprint = _deployment_fingerprint(payload, None)
    existing = _existing_webhook_job(db, idempotency_key, fingerprint)
    if existing:
        return existing

    application, server = _load_ci_webhook_target(db, payload)
    return _queue_deployment(
        db=db,
        application=application,
        server=server,
        request_data=payload,
        actor="ci-webhook",
        idempotency=WebhookIdempotency(idempotency_key),
    )
