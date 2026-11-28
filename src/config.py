from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

HEALTH_REQUEST_TIMEOUT_SECONDS = 5


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="DEVBOX_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str | None = Field(default=None, validation_alias="DATABASE_URL")
    demo: bool = False
    skip_startup_seed: bool = False
    skip_startup_probe: bool = False
    probe_interval_seconds: int = Field(default=60, ge=10, le=86400)
    probe_timeout: int = Field(default=20, ge=1, le=300)
    disable_job_worker: bool = False
    cors_origins: str = ""
    enable_api_explorer: bool = False
    max_streams: int = Field(default=8, ge=1, le=100)
    stream_max_seconds: int = Field(default=900, ge=30, le=86400)
    stream_idle_seconds: int = Field(default=300, ge=10, le=3600)
    agent_endpoints: str = ""
    agent_secrets: str = ""
    ci_webhook_secret: str = ""
    agent_bind_host: str = "127.0.0.1"
    agent_port: int = Field(default=8090, ge=1, le=65535)
    agent_server_id: str = ""
    agent_secret: str = ""
    agent_allowed_git_hosts: str = ""
    agent_deploy_root: Path = Path("/opt/devbox/apps")


def get_settings() -> Settings:
    return Settings()
