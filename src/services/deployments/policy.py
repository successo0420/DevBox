from urllib.parse import urlsplit

from sqlalchemy.orm import Session

from src.contracts.deployment import (
    DeploymentManifest,
    DeploymentWebhookRequest,
)
from src.database.models.entities import Application, Job, Server
from src.services.container_actions import protected_container_names
from src.services.deployments.agent import agent_is_configured


class DeploymentPolicyError(Exception):
    def __init__(self, code: str, message: str, status_code: int):
        self.code = code
        self.message = message
        self.status_code = status_code
        super().__init__(message)


def _base_action_reason(application: Application, scopes: list[str]) -> str | None:
    if application.management_mode != "full_deploy":
        return "monitor_only"
    if application.source not in {"registry", "ci"}:
        return "application_not_deployable"
    if "deploy" not in scopes:
        return "insufficient_scope"
    if not all(
        (
            application.repository,
            application.hostname_route,
            application.upstream_port,
            application.health_check_url,
            application.allowed_hosts,
        )
    ):
        return "deployment_not_configured"
    return None


def _has_active_deployment(db: Session, application_id: str) -> bool:
    active_job = (
        db.query(Job.id)
        .filter(
            Job.type == "app_deploy",
            Job.status.in_(("queued", "running")),
            Job.payload["application_id"].astext == application_id,
        )
        .first()
    )
    return active_job is not None


def _host_action_reason(db: Session, application: Application) -> str | None:
    eligible_hosts = []
    protected_hosts = 0
    enabled_hosts = 0
    for server_id in application.allowed_hosts:
        server = db.get(Server, server_id)
        if server is None or not server.enabled:
            continue
        enabled_hosts += 1
        protected = {
            name.lower().lstrip("/")
            for name in protected_container_names(db, server_id)
        }
        if application.id.lower() in protected:
            protected_hosts += 1
            continue
        if agent_is_configured(server_id):
            eligible_hosts.append(server_id)
    if eligible_hosts:
        return None
    if protected_hosts and protected_hosts == len(application.allowed_hosts):
        return "protected_container"
    if not enabled_hosts:
        return "server_unavailable"
    return "deployment_agent_unavailable"


def deployment_action_reason(
    db: Session,
    application: Application,
    scopes: list[str],
) -> str | None:
    reason = _base_action_reason(application, scopes)
    if reason:
        return reason
    if _has_active_deployment(db, application.id):
        return "deployment_in_progress"
    return _host_action_reason(db, application)


def _validate_deployment_source(
    application: Application,
    required_source: str | None,
) -> None:
    if required_source and application.source != required_source:
        code = (
            "registry_app_protected"
            if application.source == "registry"
            else "application_not_deployable"
        )
        raise DeploymentPolicyError(
            code,
            "Application is not configured for this deployment source",
            403,
        )
    if application.management_mode != "full_deploy":
        raise DeploymentPolicyError(
            "monitor_only",
            "This application is monitor-only",
            403,
        )
    if application.source not in {"registry", "ci"}:
        raise DeploymentPolicyError(
            "application_not_deployable",
            "Application is not configured for deployment",
            403,
        )


def _resolve_deployment_server(
    db: Session,
    application: Application,
    server_id: str,
) -> Server:
    if server_id not in (application.allowed_hosts or []):
        raise DeploymentPolicyError(
            "target_host_not_allowed",
            "Target server is not allowed for this application",
            403,
        )
    server = db.get(Server, server_id)
    if server is None or not server.enabled:
        raise DeploymentPolicyError(
            "server_not_found",
            "Target server is unavailable",
            404,
        )
    protected = {name.lower().lstrip("/") for name in protected_container_names(db, server_id)}
    if application.id.lower() in protected:
        raise DeploymentPolicyError(
            "protected_container",
            "Protected applications cannot be deployed",
            403,
        )
    return server


def _build_deployment_request(
    application: Application,
    server_id: str,
    commit_sha: str,
    dry_run: bool,
) -> DeploymentWebhookRequest:
    if (
        not application.repository
        or not application.hostname_route
        or not application.upstream_port
        or not application.health_check_url
    ):
        raise DeploymentPolicyError(
            "deployment_not_configured",
            "Application is missing deployment or health-check configuration",
            409,
        )
    health_url = urlsplit(application.health_check_url)
    if (
        health_url.scheme != "https"
        or health_url.hostname is None
        or health_url.hostname.lower() != application.hostname_route.lower()
        or health_url.query
        or health_url.fragment
    ):
        raise DeploymentPolicyError(
            "deployment_not_configured",
            "Health-check URL must use the configured application hostname",
            409,
        )
    try:
        manifest = DeploymentManifest(
            app_id=application.id,
            display_name=application.display_name,
            target_host=server_id,
            compose_file=application.compose_path,
            routing={
                "hostname": application.hostname_route,
                "upstream_port": application.upstream_port,
            },
            health_check={
                "path": health_url.path or "/",
                "port": health_url.port,
            },
        )
        return DeploymentWebhookRequest(
            manifest=manifest,
            repository=application.repository,
            branch=application.branch,
            commit_sha=commit_sha,
            dry_run=dry_run,
        )
    except ValueError:
        raise DeploymentPolicyError(
            "deployment_not_configured",
            "Application deployment configuration is invalid",
            409,
        ) from None


def load_deployment_config(
    db: Session,
    application_id: str,
    server_id: str,
    commit_sha: str,
    dry_run: bool,
    *,
    required_source: str | None = None,
) -> tuple[Application, Server, DeploymentWebhookRequest]:
    application = db.get(Application, application_id)
    if application is None:
        raise DeploymentPolicyError(
            "application_not_found",
            "Application not found",
            404,
        )
    _validate_deployment_source(application, required_source)
    server = _resolve_deployment_server(db, application, server_id)
    request = _build_deployment_request(
        application,
        server_id,
        commit_sha,
        dry_run,
    )
    return application, server, request
