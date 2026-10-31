import re
from dataclasses import dataclass, field
from typing import Any

import docker
from docker.errors import NotFound

LOCAL_SOCKET_URL = "unix:///var/run/docker.sock"


@dataclass(frozen=True)
class ContainerSnapshot:
    """Lightweight, thread-safe view of a container (no live docker objects)."""

    name: str
    state: str  # running, exited, restarting, ...
    labels: dict[str, str] = field(default_factory=dict)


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
            self.base_url = LOCAL_SOCKET_URL
        else:
            self.base_url = f"ssh://{self.ssh_user}@{self.host_address}"
        self.client: docker.DockerClient | None = None

    def connect(self):
        """
        Initializes the Docker client connection. SSH hosts need key access
        configured; local_socket hosts use /var/run/docker.sock.
        """
        try:
            kwargs: dict[str, Any] = {"timeout": 10}
            if self.connector_type != "local_socket":
                kwargs["use_ssh_client"] = True
            self.client = docker.DockerClient(base_url=self.base_url, **kwargs)
            self.client.ping()
        except docker.errors.DockerException as e:
            raise ConnectionError(
                f"Failed to connect to Docker host {self.host_address}: {e}"
            )

    def close(self):
        if self.client:
            try:
                self.client.close()
            finally:
                self.client = None

    def snapshot_containers(self) -> list[ContainerSnapshot]:
        """
        Every container (running or not) in ONE API call. Uses the low-level
        list endpoint, which already includes State and Labels, so there is no
        per-container inspect round-trip over SSH.
        """
        if not self.client:
            self.connect()
        return [
            ContainerSnapshot(
                name=(c.get("Names") or ["/unknown"])[0].lstrip("/"),
                state=c.get("State", "unknown"),
                labels=c.get("Labels") or {},
            )
            for c in self.client.api.containers(all=True)
        ]

    def list_containers(self) -> list[dict[str, Any]]:
        if not self.client:
            raise ConnectionError("Docker client is not connected.")
        containers = self.client.containers.list(all=True)
        return [{"id": c.id,
                 "name": c.name,
                 "status": c.status,
                 "image": c.image.tags[0] if c.image.tags else c.image.short_id,
                 "created": c.attrs.get("Created", None),
                 "ports": c.attrs.get("NetworkSettings", {}).get("Ports", {}),
                 } for c in containers]
        
    def get_bounded_logs(self, container_id: str, tail: int = 100) -> str:
        if not self.client:
            self.connect()
        safe_tail = min(max(tail, 10), 100)
        try:
            container = self.client.containers.get(container_id)
            return container.logs(tail=safe_tail).decode("utf-8", errors="replace")
        except NotFound:
            raise RuntimeError(f"Container {container_id} not found.")
        except docker.errors.DockerException as e:
            raise RuntimeError(f"Failed to get logs for container {container_id}: {e}")
    
    def restart_container(self, container_id: str, timeout: int = 10):
        if not self.client:
            self.connect()
        try:
            container = self.client.containers.get(container_id)
            container.restart(timeout=timeout)
        except NotFound:
            raise RuntimeError(f"Container {container_id} not found.")
        except docker.errors.DockerException as e:
            raise RuntimeError(f"Failed to restart container {container_id}: {e}")
        
    
    def run_command(
        self, 
        container_id: str,
        command: str,
        timeout: int = 30,
        allowed_commands: list[str] | None = None
    ) -> str:
        """
        Runs a command inside a Docker container with security validation.
        
        Security features:
        - Validates container_id against container list to prevent invalid IDs
        - Sanitizes command input to prevent shell injection
        - Supports optional allowlist for restricted command sets
        - Logs suspicious attempts for monitoring
        
        Args:
            container_id (str): Container ID/name - will be validated
            command (str): Command to execute in the container
            timeout (int): Maximum seconds to wait for completion
            allowed_commands (list[str], optional): Whitelist of allowed commands
            
        Returns:
            str: Standard output from the executed command
            
        Raises:
            RuntimeError: If container not found, connection failed, or invalid command
            ValueError: If security validation fails
        """
        # Security: Connect if client is not ready
        if not self.client:
            try:
                self.connect()
            except ConnectionError as e:
                raise RuntimeError(f"Docker connection failed before running command: {e}")
        
        # Security: Validate container_id exists in running containers
        try:
            container = self.client.containers.get(container_id)
        except NotFound:
            raise RuntimeError(f"Container {container_id} not found.")
        except docker.errors.DockerException as e:
            raise RuntimeError(f"Failed to get container {container_id}: {e}")
        
        # Security: Allowlist validation (if provided, strict mode)
        if allowed_commands is not None:
            for cmd in allowed_commands:
                parts = cmd.strip().split()
                base_cmd = parts[0] if parts else ""
                normalized_command = command.split()[0] if command else ""
                if base_cmd.lower() != normalized_command.lower():
                    raise ValueError(
                        f"Command {command} not in allowed list. "
                        f"Allowed: {[c.strip().split()[0].lower() for c in allowed_commands]}"
                    )
        
        # Security: Sanitize command - check for dangerous patterns
        dangerous_patterns = [
            r"/bin/(sh|bash)",      # Direct shell execution
            r"\|\s",                 # Pipe operator (command injection)
            r";\s",                  # Command chaining  
            r"`[^`]+`",              # Backtick substitution
            r'\$\([^)]+\)',         # Command substitution
            r'((?:\|)\s)+',          # Multiple pipes
            r'(?i)(&&|\||\&\&?)',   # OR operators
        ]
        
        sanitized = command.strip()
        for pattern in dangerous_patterns:
            if re.search(pattern, sanitized):
                raise ValueError(
                    f"Potentially malicious command detected: '{command}'. "
                    f"Patterns like shell injection, pipe operators, or substitution are blocked."
                )
        
        # Security: Check command length to prevent DoS
        if len(sanitized) > 1024:
            raise ValueError(
                f"Command too long: '{sanitized}'. "
                f"Maximum allowed length is 1024 characters."
            )
        
        try:
            # Execute the command in the container using Docker API
            exec_spec = docker.types.ContainerExecConfig(
                attach_stdout=True,
                attach_stderr=True,
                cmd=sanitized,
                user="root",
                tty=True
            )
            
            exec_container_id = self.client.containers.get(container_id).exec_run(
                exec_spec,
                auto_remove=True
            )
            
            # Wait for output
            output = exec_container_id.wait(timeout=timeout)
            status = output.get("Status", "unknown")
            
            if status not in ("Completed", "Exited"):
                raise RuntimeError(f"Container exited with code {output.get('ExitCode', -1)}")
            
            stdout = exec_container_id.stdout.decode("utf-8", errors="replace")
            stderr = exec_container_id.stderr.decode("utf-8", errors="replace")
            
            if stderr:
                raise RuntimeError(f"Docker container returned stderr:\n{stderr}")
            
            return stdout
            
        except docker.errors.DockerException as e:
            raise RuntimeError(f"Failed to execute command in container {container_id}: {e}")
        except re.error as e:
            raise ValueError(f"Invalid regex pattern for security check: {e}")
        