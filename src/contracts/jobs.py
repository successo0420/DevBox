from pydantic import BaseModel, ConfigDict

from src.contracts.deployment import DeploymentWebhookRequest


class JobPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")


class StatusRefreshJobPayload(JobPayload):
    server_id: str | None
    actor: str


class ContainerRestartJobPayload(JobPayload):
    server_id: str
    container_id: str
    container_name: str
    actor: str


class AppDeployJobPayload(JobPayload):
    application_id: str
    server_id: str
    deployment_id: str
    actor: str
    request: DeploymentWebhookRequest
    previous_commit: str | None = None
    previous_deployment_id: str | None = None
    protected_containers: list[str]
