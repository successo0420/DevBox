from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlsplit

import docker
from docker.errors import NotFound

LOCAL_SOCKET_URL = "unix:///var/run/docker.sock"
MAX_LOG_LINES = 500
MAX_LOG_BYTES = 256 * 1024


@dataclass(frozen=True)
class ContainerSnapshot:
    """Lightweight, thread-safe view of a container."""

    name: str
    state: str
    labels: dict[str, str] = field(default_factory=dict)


class DockerServer(Protocol):
    address: str
    ssh_user: str
    ssh_key_path: str | None
    connector_type: str


class DockerClient:
    def __init__(
        self,
        host_address: str,
        ssh_user: str = "devbox",
        ssh_key_path: str | None = None,
        connector_type: str = "ssh",
    ):
        self.host_address = host_address
        self.ssh_user = ssh_user
        self.ssh_key_path = ssh_key_path
        self.connector_type = connector_type
        if connector_type == "local_socket":
            if ssh_key_path:
                raise ValueError("ssh_key_path cannot be used with local_socket")
            self.base_url = LOCAL_SOCKET_URL
        elif connector_type == "ssh":
            if ssh_key_path:
                raise ValueError(
                    "Configure SSH identity files in ~/.ssh/config, not ssh_key_path"
                )
            self.base_url = f"ssh://{ssh_user}@{host_address}"
        elif connector_type == "http":
            address = (
                host_address if "://" in host_address else f"http://{host_address}"
            )
            parsed = urlsplit(address)
            try:
                port = parsed.port
            except ValueError as exc:
                raise ValueError("Invalid Docker HTTP host port") from exc
            if (
                parsed.scheme != "http"
                or not parsed.hostname
                or parsed.username
                or parsed.password
                or parsed.path not in {"", "/"}
                or parsed.query
                or parsed.fragment
                or ssh_key_path
                or (port is not None and not 1 <= port <= 65535)
            ):
                raise ValueError(
                    "http connector requires a plain HTTP host:port endpoint"
                )
            self.base_url = address.rstrip("/")
        else:
            raise ValueError(f"Unsupported Docker connector: {connector_type}")
        self.client: docker.DockerClient | None = None

    def connect(self) -> None:
        """Create and verify the configured Docker connection."""
        try:
            kwargs: dict[str, Any] = {"timeout": 10}
            if self.connector_type == "ssh":
                kwargs["use_ssh_client"] = True
            self.client = docker.DockerClient(base_url=self.base_url, **kwargs)
            self.client.ping()
        except docker.errors.DockerException as exc:
            self.close()
            raise ConnectionError(
                f"Failed to connect to Docker host {self.host_address}"
            ) from exc

    def close(self) -> None:
        if self.client:
            try:
                self.client.close()
            finally:
                self.client = None

    def snapshot_containers(self) -> list[ContainerSnapshot]:
        """Read all container states and labels with one Docker API request."""
        if not self.client:
            self.connect()
        return [
            ContainerSnapshot(
                name=(container.get("Names") or ["/unknown"])[0].lstrip("/"),
                state=container.get("State", "unknown"),
                labels=container.get("Labels") or {},
            )
            for container in self.client.api.containers(all=True)
        ]

    def list_containers(self) -> list[dict[str, Any]]:
        if not self.client:
            raise ConnectionError("Docker client is not connected")
        containers = self.client.containers.list(all=True)
        return [
            {
                "id": container.id,
                "name": container.name,
                "status": container.status,
                "image": (
                    container.image.tags[0]
                    if container.image.tags
                    else container.image.short_id
                ),
                "created": container.attrs.get("Created"),
                "ports": container.attrs.get("NetworkSettings", {}).get("Ports", {}),
                "labels": container.attrs.get("Config", {}).get("Labels") or {},
            }
            for container in containers
        ]

    def get_bounded_logs(self, container_id: str, tail: int = 100) -> str:
        if not 1 <= tail <= MAX_LOG_LINES:
            raise ValueError(f"tail must be between 1 and {MAX_LOG_LINES}")
        if not self.client:
            self.connect()
        stream = self.client.containers.get(container_id).logs(
            tail=tail,
            stream=True,
            follow=False,
            timestamps=True,
        )
        chunks = []
        remaining = MAX_LOG_BYTES
        try:
            for chunk in stream:
                chunks.append(chunk[:remaining])
                remaining -= len(chunks[-1])
                if remaining == 0:
                    break
        finally:
            stream.close()
        return b"".join(chunks).decode("utf-8", errors="replace")

    def restart_container(self, container_id: str, timeout: int = 10) -> None:
        if not self.client:
            self.connect()
        try:
            self.client.containers.get(container_id).restart(timeout=timeout)
        except NotFound:
            raise RuntimeError("Container not found") from None
        except docker.errors.DockerException as exc:
            raise RuntimeError("Docker restart failed") from exc


def client_for(server: DockerServer) -> DockerClient:
    """Create the Docker client using the server's declared connector."""
    return DockerClient(
        host_address=server.address,
        ssh_user=server.ssh_user,
        ssh_key_path=server.ssh_key_path,
        connector_type=server.connector_type,
    )
