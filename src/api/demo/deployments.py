from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status

from src.api.demo.common import _require_deploy, _require_read
from src.contracts.deployment import DeployRequest
from src.database.models.schemas import (
    DeploymentRead,
    JobResponse,
    Page,
)
from src.services.demo_state import state

router = APIRouter()

@router.post("/deployments", response_model=JobResponse, status_code=status.HTTP_202_ACCEPTED)
def deploy(
    payload: DeployRequest,
    actor: str = Depends(_require_deploy),
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
) -> JobResponse:
    application = state.get_application(payload.app_id)
    if application is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "application_not_found", "message": "Application not found"},
        )
    if application.management_mode != "full_deploy":
        raise HTTPException(
            status_code=403,
            detail={"code": "monitor_only", "message": "This application is monitor-only"},
        )
    if payload.target_host not in application.allowed_hosts:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "target_host_not_allowed",
                "message": "Target server is not allowed for this application",
            },
        )
    state.get_server(payload.target_host)
    if payload.app_id in application.protected_containers:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "protected_container",
                "message": "Protected applications cannot be deployed",
            },
        )
    return state.make_deployment_job(
        payload.app_id,
        payload.target_host,
        payload.commit_sha,
        payload.dry_run,
        actor,
        idempotency_key,
    )

@router.get("/deployments", response_model=Page[DeploymentRead])
def list_deployments(
    status_filter: str | None = Query(None, alias="status"),
    server: str | None = None,
    app: str | None = None,
    since: datetime | None = None,
    limit: int = Query(50, ge=1, le=100),
    cursor: str | None = None,
    _actor: str = Depends(_require_read),
) -> Page[DeploymentRead]:
    deployments = state.deployments_snapshot()
    if status_filter:
        deployments = [
            item for item in deployments if item.status == status_filter
        ]
    if server:
        deployments = [item for item in deployments if item.host_id == server]
    if app:
        deployments = [
            item for item in deployments if item.application_id == app
        ]
    if since:
        deployments = [
            item for item in deployments if item.started_at >= since
        ]
    return state.page(deployments, limit, cursor)

@router.get("/deployments/{deployment_id}", response_model=DeploymentRead)
def get_deployment(
    deployment_id: str,
    _actor: str = Depends(_require_read),
) -> DeploymentRead:
    deployment = state.get_deployment(deployment_id)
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
)
def rollback_deployment(
    deployment_id: str,
    actor: str = Depends(_require_deploy),
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ] = None,
) -> JobResponse:
    deployment = state.get_deployment(deployment_id)
    if deployment is None or deployment.status != "healthy":
        raise HTTPException(
            status_code=404,
            detail={
                "code": "deployment_not_available",
                "message": "A successful deployment was not found",
            },
        )
    application = state.get_application(deployment.application_id)
    if application is None or application.management_mode != "full_deploy":
        raise HTTPException(
            status_code=403,
            detail={"code": "monitor_only", "message": "This application is monitor-only"},
        )
    if deployment.host_id not in application.allowed_hosts:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "target_host_not_allowed",
                "message": "Target server is not allowed for this application",
            },
        )
    if application.id in application.protected_containers:
        raise HTTPException(
            status_code=403,
            detail={
                "code": "protected_container",
                "message": "Protected applications cannot be deployed",
            },
        )
    state.get_server(deployment.host_id)
    return state.make_deployment_job(
        deployment.application_id,
        deployment.host_id,
        deployment.commit_or_digest or "",
        False,
        actor,
        idempotency_key,
        rollback_of=deployment.id,
    )
