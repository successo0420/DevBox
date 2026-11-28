from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.contracts.deployment import DeploymentManifest, is_valid_commit


class AgentDeploymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(min_length=36, max_length=36)
    deployment_id: str = Field(min_length=36, max_length=36)
    manifest: DeploymentManifest
    repository: str = Field(min_length=1, max_length=255)
    commit_sha: str
    previous_commit: str | None = None
    protected_containers: list[str] = Field(default_factory=list, max_length=256)
    dry_run: bool = False

    @field_validator("commit_sha", "previous_commit")
    @classmethod
    def validate_commit(cls, value: str | None) -> str | None:
        if value is not None and not is_valid_commit(value):
            raise ValueError("Commit must be a full lowercase Git hash")
        return value

    @field_validator("repository")
    @classmethod
    def validate_repository(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or parsed.port not in {None, 443}
            or not parsed.path.strip("/")
        ):
            raise ValueError("Repository must be a credential-free HTTPS Git URL")
        return value.rstrip("/")


class AgentDeploymentResponse(BaseModel):
    status: Literal["healthy", "failed", "rolled_back", "dry_run"]
