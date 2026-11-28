import re
from pathlib import PurePosixPath
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

APP_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
COMMIT_PATTERN = re.compile(r"^(?:[a-f0-9]{40}|[a-f0-9]{64})$")
_BRANCH = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
_HOSTNAME = re.compile(
    r"^(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)"
    r"(?:\.(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$"
)


def is_valid_commit(value: str) -> bool:
    return bool(COMMIT_PATTERN.fullmatch(value))


def is_valid_app_id(value: str) -> bool:
    return bool(APP_ID_PATTERN.fullmatch(value))


class RoutingManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hostname: str = Field(min_length=1, max_length=253)
    upstream_port: int = Field(ge=1, le=65535)

    @field_validator("hostname")
    @classmethod
    def validate_hostname(cls, value: str) -> str:
        if not _HOSTNAME.fullmatch(value) or value.lower() == "localhost":
            raise ValueError("routing hostname must be a DNS hostname")
        return value.lower()


class HealthCheckManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = Field(min_length=1, max_length=256)
    port: int | None = Field(default=None, ge=1, le=65535)

    @field_validator("path")
    @classmethod
    def validate_path(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            not value.startswith("/")
            or value.startswith("//")
            or parsed.scheme
            or parsed.netloc
            or parsed.query
            or parsed.fragment
            or "\\" in value
            or any(part in {".", ".."} for part in PurePosixPath(value).parts)
            or any(ord(char) < 32 for char in value)
        ):
            raise ValueError("health-check path must be a safe absolute path")
        return value


class DeploymentManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    app_id: str = Field(pattern=APP_ID_PATTERN.pattern)
    display_name: str = Field(min_length=1, max_length=128)
    target_host: str = Field(pattern=APP_ID_PATTERN.pattern)
    compose_file: str = Field(min_length=1, max_length=255)
    routing: RoutingManifest
    health_check: HealthCheckManifest

    @field_validator("compose_file")
    @classmethod
    def validate_compose_file(cls, value: str) -> str:
        path = PurePosixPath(value)
        if (
            value.startswith("/")
            or "\\" in value
            or any(part in {"", ".", ".."} for part in value.split("/"))
            or path.suffix not in {".yml", ".yaml"}
            or any(ord(char) < 32 for char in value)
        ):
            raise ValueError("compose_file must be a safe relative YAML path")
        return value


class DeployRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    app_id: str = Field(pattern=APP_ID_PATTERN.pattern)
    target_host: str = Field(pattern=APP_ID_PATTERN.pattern)
    commit_sha: str
    dry_run: bool = False

    @field_validator("commit_sha")
    @classmethod
    def validate_commit(cls, value: str) -> str:
        if not is_valid_commit(value):
            raise ValueError("commit_sha must be a full lowercase Git commit hash")
        return value


class DeploymentWebhookRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    manifest: DeploymentManifest
    repository: str = Field(min_length=1, max_length=255)
    branch: str = Field(min_length=1, max_length=128)
    commit_sha: str
    dry_run: bool = False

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
            raise ValueError("repository must be a credential-free HTTPS Git URL")
        return value.rstrip("/")

    @field_validator("branch")
    @classmethod
    def validate_branch(cls, value: str) -> str:
        if (
            not _BRANCH.fullmatch(value)
            or ".." in value
            or "//" in value
            or "@{" in value
            or value.endswith((".", "/"))
            or value.endswith(".lock")
            or any(part in {".", ".."} for part in value.split("/"))
        ):
            raise ValueError("branch is not a valid Git ref")
        return value

    @field_validator("commit_sha")
    @classmethod
    def validate_commit(cls, value: str) -> str:
        if not is_valid_commit(value):
            raise ValueError("commit_sha must be a full lowercase Git commit hash")
        return value
