import json
import subprocess

import pytest

from src.agent import __main__ as agent_entrypoint
from src.agent import deployment


def test_agent_workspace_is_jailed_and_app_ids_are_validated(tmp_path, monkeypatch):
    monkeypatch.setenv("DEVBOX_AGENT_DEPLOY_ROOT", str(tmp_path / "apps"))
    app_dir, repo_dir, lock_path = deployment._safe_app_path("budget-tracker")
    assert app_dir.parent == tmp_path / "apps"
    assert repo_dir.parent == app_dir
    assert lock_path.parent == tmp_path / "apps" / ".locks"
    with pytest.raises(deployment.AgentOperationError):
        deployment._safe_app_path("../outside")


def test_agent_compose_path_cannot_escape_repository(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "compose.yml"
    outside.write_text("services: {}", encoding="utf-8")
    with pytest.raises(deployment.AgentOperationError):
        deployment._compose_base("safe-app", repo, "../compose.yml", tmp_path)


def test_agent_rejects_compose_that_names_a_protected_container(monkeypatch, tmp_path):
    response = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=json.dumps(
            {"services": {"database": {"container_name": "postgres_db"}}}
        ).encode(),
    )
    monkeypatch.setattr(
        deployment,
        "_run_deployment_command",
        lambda *_args, **_kwargs: response,
    )
    with pytest.raises(deployment.AgentOperationError, match="protected container"):
        deployment._validate_compose(
            ["docker", "compose"], "safe-app", ["postgres_db"]
        )


def test_agent_repository_host_must_be_allowlisted(monkeypatch):
    monkeypatch.setenv("DEVBOX_AGENT_ALLOWED_GIT_HOSTS", "git.example.test")
    assert deployment._validate_repository(
        "https://git.example.test/group/app.git"
    ) == "https://git.example.test/group/app.git"
    with pytest.raises(deployment.AgentOperationError, match="not allowed"):
        deployment._validate_repository("https://other.example.test/group/app.git")


def test_agent_command_runner_disables_shell_and_suppresses_command_output(monkeypatch):
    observed = {}

    def fake_run(args, **kwargs):
        observed["args"] = args
        observed["kwargs"] = kwargs
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(deployment.subprocess, "run", fake_run)
    deployment._run_deployment_command(["git", "status"])

    assert observed["args"] == ["git", "status"]
    assert observed["kwargs"]["shell"] is False
    assert observed["kwargs"]["stdin"] is subprocess.DEVNULL
    assert observed["kwargs"]["stdout"] is subprocess.DEVNULL
    assert observed["kwargs"]["stderr"] is subprocess.DEVNULL


def test_agent_health_check_uses_manifest_port(monkeypatch):
    observed = {}

    class Opener:
        def open(self, request, timeout):
            observed["url"] = request.full_url

            class Response:
                status = 200

                def __enter__(self):
                    return self

                def __exit__(self, *_args):
                    return None

            return Response()

    monkeypatch.setattr(
        deployment.urllib.request,
        "build_opener",
        lambda *_handlers: Opener(),
    )

    assert deployment._health_check("app.example.test", "/health", 8443)
    assert observed["url"] == "https://app.example.test:8443/health"


@pytest.mark.parametrize(
    ("bind_host", "expected"),
    [
        ("127.0.0.1", "127.0.0.1"),
        ("100.92.129.59", "100.92.129.59"),
        ("fd7a:115c:a1e0::1", "fd7a:115c:a1e0::1"),
    ],
)
def test_agent_bind_address_allows_only_loopback_or_tailscale(
    monkeypatch, bind_host, expected
):
    monkeypatch.setenv("DEVBOX_AGENT_BIND_HOST", bind_host)
    assert agent_entrypoint._bind_address() == expected


@pytest.mark.parametrize("bind_host", ["0.0.0.0", "192.0.2.10", "agent.example.test"])
def test_agent_bind_address_rejects_untrusted_interfaces(monkeypatch, bind_host):
    monkeypatch.setenv("DEVBOX_AGENT_BIND_HOST", bind_host)
    with pytest.raises(SystemExit, match="loopback or a Tailscale address|IP address"):
        agent_entrypoint._bind_address()


def test_agent_entrypoint_uses_the_restricted_bind_address(monkeypatch):
    observed = {}
    monkeypatch.setenv("DEVBOX_AGENT_BIND_HOST", "127.0.0.1")
    monkeypatch.setenv("DEVBOX_AGENT_PORT", "8090")
    monkeypatch.setattr(
        agent_entrypoint.uvicorn,
        "run",
        lambda application, **kwargs: observed.update(
            application=application,
            **kwargs,
        ),
    )

    agent_entrypoint.main()

    assert observed == {
        "application": "src.agent.api:app",
        "host": "127.0.0.1",
        "port": 8090,
        "access_log": False,
    }
