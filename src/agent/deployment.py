import fcntl
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from src.agent.schemas import AgentDeploymentRequest, AgentDeploymentResponse
from src.config import HEALTH_REQUEST_TIMEOUT_SECONDS, get_settings
from src.contracts.deployment import is_valid_app_id, is_valid_commit

COMMAND_TIMEOUT_SECONDS = 300
HEALTH_WAIT_SECONDS = 120


class AgentOperationError(Exception):
    def __init__(self, summary: str):
        self.summary = summary
        super().__init__(summary)


def _validate_repository(repository: str) -> str:
    parsed = urlsplit(repository)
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
        raise AgentOperationError("Repository URL is invalid")
    allowed_hosts = {
        host.strip().lower()
        for host in get_settings().agent_allowed_git_hosts.split(",")
        if host.strip()
    }
    if not allowed_hosts or parsed.hostname.lower() not in allowed_hosts:
        raise AgentOperationError("Repository host is not allowed")
    return repository.rstrip("/")


def _safe_app_path(app_id: str) -> tuple[Path, Path, Path]:
    if not is_valid_app_id(app_id):
        raise AgentOperationError("Application id is invalid")
    root = get_settings().agent_deploy_root.resolve()
    root.mkdir(parents=True, exist_ok=True, mode=0o750)
    app_dir = root / app_id
    repo_dir = app_dir / "repo"
    lock_dir = root / ".locks"
    lock_dir.mkdir(mode=0o700, exist_ok=True)
    for candidate in (app_dir, repo_dir, lock_dir):
        if candidate.is_symlink():
            raise AgentOperationError("Deployment path cannot contain symlinks")
    if not app_dir.resolve().is_relative_to(root) or not repo_dir.resolve().is_relative_to(root):
        raise AgentOperationError("Deployment path escaped its configured root")
    lock_path = lock_dir / f"{app_id}.lock"
    if lock_path.is_symlink():
        raise AgentOperationError("Deployment lock path cannot be a symlink")
    return app_dir, repo_dir, lock_path


@contextmanager
def _app_lock(lock_path: Path):
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _run_deployment_command(
    args: list[str],
    *,
    cwd: Path | None = None,
    timeout: int = COMMAND_TIMEOUT_SECONDS,
    capture_output: bool = False,
) -> subprocess.CompletedProcess:
    environment = os.environ.copy()
    environment["GIT_TERMINAL_PROMPT"] = "0"
    try:
        result = subprocess.run(
            args,
            cwd=cwd,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture_output else subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            timeout=timeout,
            shell=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise AgentOperationError("Deployment command could not be completed") from None
    if result.returncode:
        raise AgentOperationError("Deployment command failed")
    return result


def _checkout(repo_dir: Path, repository: str, commit_sha: str) -> None:
    if not is_valid_commit(commit_sha):
        raise AgentOperationError("Commit hash is invalid")
    if repo_dir.exists():
        git_marker = repo_dir / ".git"
        if (
            repo_dir.is_symlink()
            or git_marker.is_symlink()
            or not git_marker.exists()
        ):
            raise AgentOperationError("Deployment directory is not a trusted Git checkout")
        remote = _run_deployment_command(
            ["git", "-C", str(repo_dir), "remote", "get-url", "origin"],
            capture_output=True,
        ).stdout.decode("utf-8", errors="replace").strip()
        if remote.rstrip("/") != repository:
            raise AgentOperationError("Git remote does not match the configured repository")
    else:
        repo_dir.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
        _run_deployment_command(
            ["git", "clone", "--no-checkout", repository, str(repo_dir)],
            timeout=COMMAND_TIMEOUT_SECONDS,
        )
    _run_deployment_command(
        ["git", "-C", str(repo_dir), "fetch", "--depth=1", "origin", commit_sha],
        timeout=COMMAND_TIMEOUT_SECONDS,
    )
    resolved = _run_deployment_command(
        ["git", "-C", str(repo_dir), "rev-parse", "--verify", f"{commit_sha}^{{commit}}"],
        capture_output=True,
    ).stdout.decode("ascii", errors="replace").strip()
    if resolved != commit_sha:
        raise AgentOperationError("Fetched commit did not match the requested commit")
    _run_deployment_command(
        ["git", "-C", str(repo_dir), "checkout", "--detach", commit_sha],
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


def _compose_base(
    app_id: str,
    repo_dir: Path,
    compose_file: str,
    app_dir: Path,
) -> list[str]:
    relative = PurePosixPath(compose_file)
    if relative.is_absolute() or any(part in {"", ".", ".."} for part in compose_file.split("/")):
        raise AgentOperationError("Compose file path is invalid")
    compose_path = repo_dir.joinpath(*relative.parts).resolve(strict=True)
    if not compose_path.is_relative_to(repo_dir.resolve()):
        raise AgentOperationError("Compose file escaped the checked-out repository")
    if compose_path.suffix not in {".yml", ".yaml"} or not compose_path.is_file():
        raise AgentOperationError("Compose file is invalid")
    args = ["docker", "compose", "--project-name", app_id]
    host_env_file = app_dir / ".env"
    if host_env_file.is_file() and not host_env_file.is_symlink():
        args.extend(["--env-file", str(host_env_file)])
    args.extend(["--file", str(compose_path)])
    return args


def _validate_compose(
    compose_args: list[str],
    app_id: str,
    protected_containers: list[str],
) -> None:
    result = _run_deployment_command(
        [*compose_args, "config", "--format", "json"],
        timeout=30,
        capture_output=True,
    )
    try:
        config = json.loads(result.stdout)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise AgentOperationError("Compose configuration is invalid") from None
    services = config.get("services", {}) if isinstance(config, dict) else {}
    if not isinstance(services, dict):
        raise AgentOperationError("Compose configuration is invalid")
    protected = {name.lstrip("/").lower() for name in protected_containers}
    for service_name, service in services.items():
        if not isinstance(service, dict):
            raise AgentOperationError("Compose configuration is invalid")
        explicit_name = service.get("container_name")
        generated_names = {
            f"{app_id}-{service_name}-1".lower(),
            f"{app_id}_{service_name}_1".lower(),
        }
        if explicit_name and explicit_name.lstrip("/").lower() in protected:
            raise AgentOperationError("Compose configuration targets a protected container")
        if generated_names & protected:
            raise AgentOperationError("Compose configuration targets a protected container")


def _health_check(hostname: str, path: str, port: int | None) -> bool:
    authority = f"{hostname}:{port}" if port is not None else hostname
    url = f"https://{authority}{path}"
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _NoRedirect(),
    )
    try:
        with opener.open(
            urllib.request.Request(url, headers={"Accept": "*/*"}),
            timeout=HEALTH_REQUEST_TIMEOUT_SECONDS,
        ) as response:
            return 200 <= response.status < 300
    except (OSError, urllib.error.URLError, ValueError):
        return False


def _wait_healthy(hostname: str, path: str, port: int | None) -> bool:
    deadline = time.monotonic() + HEALTH_WAIT_SECONDS
    while time.monotonic() < deadline:
        if _health_check(hostname, path, port):
            return True
        time.sleep(2)
    return False


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _apply_compose_deployment(compose_args: list[str], repo_dir: Path) -> None:
    _run_deployment_command([*compose_args, "pull"], cwd=repo_dir)
    _run_deployment_command([*compose_args, "up", "--detach"], cwd=repo_dir)


def deploy(request_data: AgentDeploymentRequest) -> AgentDeploymentResponse:
    repository = _validate_repository(request_data.repository)
    manifest = request_data.manifest
    app_id = manifest.app_id
    app_dir, repo_dir, lock_path = _safe_app_path(app_id)
    with _app_lock(lock_path):
        _checkout(repo_dir, repository, request_data.commit_sha)
        compose_args = _compose_base(
            app_id,
            repo_dir,
            manifest.compose_file,
            app_dir,
        )
        _validate_compose(
            compose_args,
            app_id,
            request_data.protected_containers,
        )
        if request_data.dry_run:
            return AgentDeploymentResponse(status="dry_run")

        _apply_compose_deployment(compose_args, repo_dir)
        hostname = manifest.routing.hostname
        path = manifest.health_check.path
        port = manifest.health_check.port
        if _wait_healthy(hostname, path, port):
            return AgentDeploymentResponse(status="healthy")

        previous_commit = request_data.previous_commit
        if not previous_commit or previous_commit == request_data.commit_sha:
            return AgentDeploymentResponse(status="failed")
        try:
            _checkout(repo_dir, repository, previous_commit)
            rollback_args = _compose_base(
                app_id,
                repo_dir,
                manifest.compose_file,
                app_dir,
            )
            _validate_compose(
                rollback_args,
                app_id,
                request_data.protected_containers,
            )
            _apply_compose_deployment(rollback_args, repo_dir)
        except AgentOperationError:
            return AgentDeploymentResponse(status="failed")
        return AgentDeploymentResponse(
            status="rolled_back"
            if _wait_healthy(hostname, path, port)
            else "failed"
        )
