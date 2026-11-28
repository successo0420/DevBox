import re

from docker.models.containers import Container
from sqlalchemy.orm import Session

from src.clients.docker_client import DockerClient
from src.database.models.entities import Application


class ProtectedContainerError(Exception):
    def __init__(self, container_name: str):
        self.container_name = container_name
        super().__init__("Container is protected")


def protected_container_names(db: Session, server_id: str) -> set[str]:
    apps = db.query(Application).filter(
        Application.allowed_hosts.contains([server_id])
    ).all()
    return {name.lstrip("/") for app in apps for name in (app.protected_containers or [])}


def resolve_restart_target(
    client: DockerClient,
    container_id: str,
    protected_names: set[str],
) -> Container:
    if not client.client:
        raise ConnectionError("Docker client is not connected")
    container = client.client.containers.get(container_id)
    canonical_name = container.name.lstrip("/").lower()
    canonical_id = container.id.lower()
    configured = {name.lstrip("/").lower() for name in protected_names}
    protected_by_name = canonical_name in configured
    protected_by_id = any(
        re.fullmatch(r"[a-f0-9]{12,64}", configured_id)
        and (
            canonical_id.startswith(configured_id)
            or configured_id.startswith(canonical_id)
        )
        for configured_id in configured
    )
    if protected_by_name or protected_by_id:
        raise ProtectedContainerError(container.name.lstrip("/"))
    return container
