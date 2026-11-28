import hashlib
import hmac
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone

import docker
import pytest
from alembic import command
from alembic.config import Config
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

from src.api import deployments as deployment_api
from src.api.audit import list_audit_events
from src.api.auth import MUTATION_LIMIT, check_mutation_rate
from src.api.containers import ensure_restart_allowed
from src.auth.tokens import create_api_token, hash_token
from src.clients.docker_client import (
    MAX_LOG_BYTES,
    MAX_LOG_LINES,
    ContainerSnapshot,
    DockerClient,
    client_for,
)
from src.config import get_settings
from src.contracts.deployment import DeploymentWebhookRequest
from src.database.database import get_db
from src.database.models.entities import (
    ApiToken,
    Application,
    AuditEvent,
    Deployment,
    IdempotencyRecord,
    Job,
    JobEvent,
    Server,
    StreamTicket,
    SystemEvent,
    WebhookDelivery,
)
from src.database.models.schemas import ActionRead, ContainerRead
from src.main import app, parse_cors_origins
from src.services import startup_seed
from src.services.auto_discovery import register_discovered_projects
from src.services.container_actions import (
    ProtectedContainerError,
    protected_container_names,
    resolve_restart_target,
)
from src.services.deployments.policy import deployment_action_reason
from src.services.events import event_payload, record_status_change
from src.services.health_checks import probe_health_checks
from src.services.logging_service import LogService
from src.services.registry.registry_sync import sync_registry_from_yaml
from src.web import dev_explorer

READ_TOKEN = "read-token-for-tests-that-is-at-least-32-chars"
ADMIN_TOKEN = "admin-token-for-tests-that-is-at-least-32-chars"


@pytest.fixture(scope="module")
def database():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.fail("TEST_DATABASE_URL must point to an isolated disposable PostgreSQL database")
    admin = create_engine(url)
    if admin.dialect.name != "postgresql":
        pytest.fail("TEST_DATABASE_URL must use PostgreSQL")
    schema = f"devbox_test_{uuid.uuid4().hex}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        config = Config("alembic.ini")
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
        yield sessionmaker(bind=engine, expire_on_commit=False)
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


@pytest.fixture
def db(database):
    with database() as session:
        session.query(Deployment).update({Deployment.rollback_of: None})
        for model in (
            StreamTicket,
            WebhookDelivery,
            IdempotencyRecord,
            JobEvent,
            Job,
            SystemEvent,
            AuditEvent,
            ApiToken,
            Deployment,
            Application,
            Server,
        ):
            session.query(model).delete()
        session.add_all([
            Server(id="local", name="Local", address="unused", connector_type="local_socket", ssh_user="u", enabled=True),
            Server(id="remote", name="Remote", address="example", connector_type="ssh", ssh_user="alice", enabled=True),
            Server(id="proxy", name="Proxy", address="proxy:2375", connector_type="http", ssh_user="unused", enabled=True),
            Server(id="off", name="Off", address="unused", connector_type="ssh", ssh_user="u", enabled=False),
            Application(id="app", display_name="App", working_dir="/app",
                        allowed_hosts=["local"], protected_containers=["critical"]),
            ApiToken(
                name="read-test",
                token_hash=hash_token(READ_TOKEN),
                scopes=["read"],
            ),
            ApiToken(
                name="admin-test",
                token_hash=hash_token(ADMIN_TOKEN),
                scopes=["read", "act", "deploy"],
            ),
        ])
        session.commit()
        yield session


@pytest.fixture
def worker_sessions(monkeypatch, database):
    monkeypatch.setattr("src.api.events.SessionLocal", database)
    monkeypatch.setattr("src.services.jobs.worker.SessionLocal", database)
    monkeypatch.setattr("src.services.startup_seed.SessionLocal", database)
    monkeypatch.setattr("src.services.health_checks.SessionLocal", database)
    return database


class LogStream:
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.closed = False

    def __iter__(self):
        return self.chunks

    def close(self):
        self.closed = True


class FakeContainer:
    id = "abcdef123456"
    name = "critical"
    status = "running"
    attrs = {"Created": "now", "NetworkSettings": {"Ports": {}}}

    class image:
        tags = ["image:latest"]
        short_id = "image-id"

    def __init__(self):
        self.log_args = None
        self.stream = None
        self.chunks = [b"2026-01-01T00:00:00Z INFO token=secret\n"]

    def logs(self, **kwargs):
        self.log_args = kwargs
        self.stream = LogStream(self.chunks)
        return self.stream

    def restart(self, timeout):
        self.restart_timeout = timeout
        self.restart_calls = getattr(self, "restart_calls", 0) + 1


class FakeDocker:
    def __init__(self, container):
        self.container = container
        self.containers = self
        self.api = FakeDockerAPI(container)
        self.closed = False

    def ping(self):
        return True

    def close(self):
        self.closed = True

    def list(self, all):
        return [self.container]

    def get(self, identifier):
        if identifier in ("critical", "/critical", "abcdef", "abcdef123456"):
            return self.container
        raise docker.errors.NotFound("missing")


class FakeDockerAPI:
    def __init__(self, container):
        self.container = container

    def containers(self, all):
        return [
            {
                "Names": [f"/{self.container.name}"],
                "State": self.container.status,
                "Labels": {},
            }
        ]


@pytest.fixture
def client(db, monkeypatch):
    container = FakeContainer()
    connections = []

    def factory(**kwargs):
        connection = FakeDocker(container)
        connections.append((kwargs, connection))
        return connection

    monkeypatch.setattr(docker, "DockerClient", factory)
    monkeypatch.setenv("DEVBOX_SKIP_STARTUP_SEED", "1")
    monkeypatch.setenv("DEVBOX_SKIP_STARTUP_PROBE", "1")
    monkeypatch.setenv("DEVBOX_DISABLE_JOB_WORKER", "1")
    app.state.settings = get_settings()
    app.state.stream_slots = threading.BoundedSemaphore(app.state.settings.max_streams)
    app.dependency_overrides[get_db] = lambda: db
    monkeypatch.setattr("src.main.SessionLocal", lambda: db)
    with TestClient(
        app,
        client=("127.0.0.1", 54321),
        headers={"Authorization": f"Bearer {READ_TOKEN}"},
    ) as test_client:
        yield test_client, container, connections
    app.dependency_overrides.clear()


def test_routes_and_connector_selection(client, db):
    http, _, connections = client
    assert http.get("/api/v1/servers").status_code == 200
    server_page = http.get("/api/v1/servers").json()
    assert server_page["items"][0]["severity"] == "warn"
    assert server_page["items"][0]["status_since"] is None
    assert http.get("/api/v1/applications").status_code == 200
    application_detail = http.get("/api/v1/applications/app")
    assert application_detail.status_code == 200
    assert application_detail.json()["id"] == "app"
    assert http.get("/api/v1/applications/missing").status_code == 404
    assert http.get("/api/v1/applications/app/health").status_code == 200
    assert http.get(
        "/api/v1/applications/app/health",
        headers={"Authorization": ""},
    ).status_code == 401
    response = http.get("/api/v1/servers/local/containers")
    assert response.status_code == 200
    assert response.json()["items"][0]["protected"] is True
    assert response.json()["items"][0]["actions"] == [
        {"name": "restart", "allowed": False, "reason": "protected_container"}
    ]
    assert connections[-1][0] == {"base_url": "unix:///var/run/docker.sock", "timeout": 10}
    assert connections[-1][1].closed
    remote = http.get("/api/v1/servers/remote/containers").json()["items"][0]
    assert remote["protected"] is False
    assert remote["actions"][0] == {
        "name": "restart",
        "allowed": False,
        "reason": "insufficient_scope",
    }
    assert connections[-1][0] == {"base_url": "ssh://alice@example", "timeout": 10, "use_ssh_client": True}
    proxy = http.get("/api/v1/servers/proxy/containers").json()["items"][0]
    assert proxy["actions"][0]["reason"] == "read_only_connector"
    assert connections[-1][0] == {"base_url": "http://proxy:2375", "timeout": 10}
    allowed = http.get(
        "/api/v1/servers/remote/containers",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    ).json()["items"][0]
    assert allowed["actions"][0] == {
        "name": "restart",
        "allowed": True,
        "reason": None,
    }
    app_info = http.get("/api/v1/applications").json()["items"][0]
    assert app_info["actions"] == [
        {"name": "deploy", "allowed": False, "reason": "monitor_only"}
    ]
    assert http.get("/api/v1/servers/off/containers").status_code == 403
    assert http.get("/api/v1/servers/missing/containers").status_code == 404
    db.expire_all()
    assert db.get(Server, "local").status == "unknown"


def test_deployment_actions_explain_scope_agent_and_protection(client, db, monkeypatch):
    http, _, _ = client
    application = db.get(Application, "app")
    application.management_mode = "full_deploy"
    application.source = "ci"
    application.repository = "https://git.example.test/org/app"
    application.hostname_route = "app.example.test"
    application.upstream_port = 8080
    application.health_check_url = "https://app.example.test/health"
    db.commit()
    assert deployment_action_reason(db, application, ["read"]) == "insufficient_scope"
    monkeypatch.setenv(
        "DEVBOX_AGENT_ENDPOINTS", '{"local":"http://127.0.0.1:8090"}'
    )
    monkeypatch.setenv(
        "DEVBOX_AGENT_SECRETS", '{"local":"local-test-agent-secret-32-bytes"}'
    )

    read_action = http.get("/api/v1/applications").json()["items"][0]["actions"][0]
    assert read_action == {
        "name": "deploy",
        "allowed": False,
        "reason": "insufficient_scope",
    }
    deploy_action = http.get(
        "/api/v1/applications",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    ).json()["items"][0]["actions"][0]
    assert deploy_action == {"name": "deploy", "allowed": True, "reason": None}

    application.protected_containers = ["app"]
    db.commit()
    protected_action = http.get(
        "/api/v1/applications",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    ).json()["items"][0]["actions"][0]
    assert protected_action == {
        "name": "deploy",
        "allowed": False,
        "reason": "protected_container",
    }


def test_deployment_fingerprint_is_stable_and_includes_rollback_target():
    request = DeploymentWebhookRequest.model_validate(_webhook_body())
    fingerprint = deployment_api._deployment_fingerprint(request, None)

    assert deployment_api._deployment_fingerprint(request, None) == fingerprint
    assert deployment_api._deployment_fingerprint(request, "previous-deployment") != fingerprint


def test_protection_resolves_short_and_full_ids(client, db):
    _, container, _ = client
    connection = client_for(db.get(Server, "local"))
    connection.client = FakeDocker(container)
    protected = protected_container_names(db, "local")
    assert protected == {"critical"}
    for identifier in ("critical", "/critical", "abcdef", "abcdef123456"):
        with pytest.raises(HTTPException) as exc:
            ensure_restart_allowed(connection, identifier, protected)
        assert exc.value.status_code == 403
    with pytest.raises(ProtectedContainerError):
        resolve_restart_target(connection, "abcdef", protected)
    with pytest.raises(HTTPException) as exc:
        ensure_restart_allowed(connection, "abcdef", {"abcdef123456"})
    assert exc.value.status_code == 403
    ensure_restart_allowed(connection, "abcdef", protected_container_names(db, "remote"))
    with pytest.raises(docker.errors.NotFound):
        ensure_restart_allowed(connection, "missing", protected)


def test_logs_bounded_redacted_and_closed(client):
    http, container, connections = client
    url = "/api/v1/servers/local/containers/abcdef/logs"
    result = http.get(url, params={"tail": MAX_LOG_LINES}).json()
    assert result["tail"] == MAX_LOG_LINES
    assert result["entries"][0]["message"] == "INFO token=[REDACTED]"
    assert container.log_args == {"tail": MAX_LOG_LINES, "stream": True, "follow": False, "timestamps": True}
    assert container.stream.closed and connections[-1][1].closed
    assert http.get(url, params={"tail": 0}).status_code == 422
    assert http.get(url, params={"tail": MAX_LOG_LINES + 1}).status_code == 422
    assert http.get("/api/v1/servers/local/containers/missing/logs").status_code == 404
    assert connections[-1][1].closed
    container.chunks = [b"x" * (MAX_LOG_BYTES + 100), b"never read"]
    response = http.get(url)
    assert len(response.json()["entries"][0]["message"]) == MAX_LOG_BYTES
    assert container.stream.closed


def test_invalid_deployment_payload_and_stream_ticket_have_no_host_side_effects(
    client, db
):
    http, _, connections = client
    for path in (
        "/api/v1/deployments",
        "/api/v1/webhooks/ci-deploy",
    ):
        response = http.post(
            path,
            json={},
            headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
        )
        assert response.status_code == 422
    response = http.get("/api/v1/servers/local/containers/abcdef/logs/stream")
    assert response.status_code == 422
    response = http.get(
        "/api/v1/events/stream",
        params={"ticket": "x" * 43},
    )
    assert response.status_code == 401
    assert not connections
    assert db.scalar(select(func.count()).select_from(Job)) == 0
    assert db.scalar(select(func.count()).select_from(AuditEvent)) == 2


def test_authentication_and_read_only_scope(client, db):
    http, _, _ = client
    unauthenticated = TestClient(app).get("/api/v1/servers")
    assert unauthenticated.status_code == 401
    assert unauthenticated.json()["error"]["code"] == "authentication_required"
    assert http.post(
        "/api/v1/servers/local/containers/restart",
        json={"container_id": "critical", "reason": "test"},
    ).status_code == 403
    assert http.post(
        "/api/v1/servers/local/containers/restart",
        json={"container_id": "", "reason": "test"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    ).status_code == 422
    no_auth_client = TestClient(app)
    denied_write = no_auth_client.post(
        "/api/v1/servers/local/containers/restart",
        json={"container_id": "critical", "reason": "unauthenticated"},
    )
    assert denied_write.status_code == 401
    assert http.get("/api/v1/servers", params={"limit": 101}).json()["error"]["code"] == "validation_error"
    db.expire_all()
    assert db.scalar(select(func.count()).select_from(Job)) == 0
    denied = db.query(AuditEvent).filter_by(actor="unauthenticated").one()
    assert denied.result == "denied"


def test_restart_requires_act_and_queues_audited_job(client, db):
    http, _, connections = client
    read_only_response = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "Routine restart"},
        headers={"Authorization": f"Bearer {READ_TOKEN}"},
    )
    assert read_only_response.status_code == 403
    response = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "Routine restart"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 202
    assert response.json()["status"] == "queued"
    assert len(connections) == 1
    db.expire_all()
    assert db.scalar(select(func.count()).select_from(Job)) == 1
    audit = db.query(AuditEvent).filter_by(actor="admin-test").one()
    assert audit.actor == "admin-test" and audit.result == "queued"
    assert "secret123" not in str(audit.request_metadata)


def test_protected_restart_is_denied_before_a_job_is_created(client, db):
    http, _, connections = client
    response = http.post(
        "/api/v1/servers/local/containers/restart",
        json={"container_id": "abcdef", "reason": "try protected"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "protected_container"
    assert len(connections) == 1
    assert db.scalar(select(func.count()).select_from(Job)) == 0
    audit = db.query(AuditEvent).one()
    assert audit.actor == "admin-test" and audit.result == "denied"
    audit_page = http.get(
        "/api/v1/audit",
        params={"server": "local"},
    )
    assert audit_page.status_code == 200
    assert audit_page.json()["items"][0]["actor"] == "admin-test"


def test_revoked_tokens_are_rejected(client, db):
    http, _, _ = client
    token = db.query(ApiToken).filter_by(name="read-test").one()
    token.revoked_at = datetime.now(timezone.utc)
    db.commit()
    response = http.get(
        "/api/v1/servers",
        headers={"Authorization": f"Bearer {READ_TOKEN}"},
    )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "invalid_token"


def test_restart_idempotency_key_returns_the_same_job(client, db):
    http, _, connections = client
    request = {
        "container_id": "abcdef",
        "reason": "Routine restart",
    }
    headers = {
        "Authorization": f"Bearer {ADMIN_TOKEN}",
        "Idempotency-Key": "restart-test-key",
    }
    first = http.post("/api/v1/servers/remote/containers/restart", json=request, headers=headers)
    second = http.post("/api/v1/servers/remote/containers/restart", json=request, headers=headers)
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert len(connections) == 1
    assert db.scalar(select(func.count()).select_from(Job)) == 1
    assert db.scalar(select(func.count()).select_from(AuditEvent)) == 1
    conflict = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "different request"},
        headers=headers,
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"


def test_cursor_pagination_and_contract(client):
    http, _, _ = client
    first = http.get("/api/v1/servers", params={"limit": 1})
    assert first.status_code == 200
    first_page = first.json()
    assert len(first_page["items"]) == 1
    assert first_page["next_cursor"] == first_page["items"][0]["id"]
    second = http.get(
        "/api/v1/servers",
        params={"limit": 1, "cursor": first_page["next_cursor"]},
    ).json()
    assert second["items"][0]["id"] != first_page["items"][0]["id"]
    assert http.get("/openapi.json").status_code == 200
    assert http.get("/docs").status_code == 200
    schema = http.get("/openapi.json").json()
    assert all(path.startswith("/api/v1/") or path == "/healthz" for path in schema["paths"])


def test_token_creation_stores_only_hash(db):
    token_record, raw_token = create_api_token(db, "browser-client", ["read"])
    assert token_record.name == "browser-client"
    assert token_record.scopes == ["read"]
    assert token_record.token_hash == hash_token(raw_token)
    assert raw_token not in token_record.token_hash
    with pytest.raises(ValueError, match="Scopes"):
        create_api_token(db, "bad-scopes", ["admin"])


def test_mutations_are_rate_limited_per_token(client):
    http, _, connections = client
    headers = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    for attempt in range(10):
        response = http.post(
            "/api/v1/servers/remote/containers/restart",
            json={"container_id": "abcdef", "reason": f"restart {attempt}"},
            headers=headers,
        )
        assert response.status_code == 202
    limited = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "one too many"},
        headers=headers,
    )
    assert limited.status_code == 429
    assert limited.json()["error"]["code"] == "rate_limit_exceeded"
    assert len(connections) == 10


def test_read_only_connector_rejects_restart(client, db):
    http, _, connections = client
    response = http.post(
        "/api/v1/servers/proxy/containers/restart",
        json={"container_id": "abcdef", "reason": "Connection test"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "read_only_connector"
    assert connections == []
    db.expire_all()
    audit = db.query(AuditEvent).one()
    assert audit.actor == "admin-test"
    assert audit.result == "denied"


def test_cors_configuration_requires_exact_origins():
    assert parse_cors_origins("https://dashboard.example, http://localhost:3000") == [
        "https://dashboard.example",
        "http://localhost:3000",
    ]
    for invalid in ("*", "https://dashboard.example/path", "ftp://dashboard.example"):
        with pytest.raises(RuntimeError, match="exact HTTP"):
            parse_cors_origins(invalid)


def test_api_explorer_is_opt_in_and_loopback_host_only(client, monkeypatch):
    http, _, _ = client
    monkeypatch.delenv("DEVBOX_ENABLE_API_EXPLORER", raising=False)
    assert http.get("/__dev", headers={"Host": "localhost:8085"}).status_code == 404

    monkeypatch.setenv("DEVBOX_ENABLE_API_EXPLORER", "1")
    page = http.get("/__dev", headers={"Host": "127.0.0.1:8085"})
    assert page.status_code == 200
    assert "DevBox API Explorer" in page.text
    assert page.headers["cache-control"] == "no-store"
    assert "frame-ancestors 'none'" in page.headers["content-security-policy"]

    assert http.get("/__dev", headers={"Host": "api.example.test"}).status_code == 404
    assert http.get(
        "/__dev/app.js", headers={"Host": "localhost:8085"}
    ).status_code == 200
    assert http.get(
        "/__dev/unknown.js", headers={"Host": "localhost:8085"}
    ).status_code == 404
    with TestClient(app, client=("198.51.100.42", 12345)) as remote_client:
        assert remote_client.get(
            "/__dev", headers={"Host": "localhost:8085"}
        ).status_code == 404


def test_core_module_contracts_and_helpers(db, monkeypatch):
    token_id = f"rate-limit-{uuid.uuid4()}"
    assert all(check_mutation_rate(token_id) for _ in range(MUTATION_LIMIT))
    assert not check_mutation_rate(token_id)

    container = ContainerRead(
        id="container-id",
        name="api",
        status="running",
        image="api:latest",
        ports={},
        protected=False,
        actions=[ActionRead(name="restart", allowed=True)],
    )
    assert container.severity == "ok"

    parsed = LogService.parse_log_line(
        '2026-01-01T00:00:00Z ERROR password="hidden"'
    )
    assert parsed == {
        "timestamp": "2026-01-01T00:00:00Z",
        "level": "ERROR",
        "message": 'ERROR password="[REDACTED]"',
    }

    record_status_change(
        db,
        target_type="application",
        target_id="api",
        previous_status="stopped",
        status="running",
        server_ids=["node-2", "node-1"],
    )
    db.flush()
    event = db.query(SystemEvent).one()
    payload = json.loads(event_payload(event))
    assert payload["data"] == {
        "previous_status": "stopped",
        "status": "running",
        "server_ids": ["node-1", "node-2"],
    }

    db.add(
        AuditEvent(
            actor="admin-test",
            action="restart_container",
            target="local:api",
            result="completed",
        )
    )
    db.flush()
    audit_page = list_audit_events(
        status_filter="completed",
        server_filter="local",
        app_filter=None,
        since=None,
        limit=10,
        cursor=None,
        db=db,
    )
    assert [item.actor for item in audit_page.items] == ["admin-test"]

    request = Request(
        {
            "type": "http",
            "headers": [(b"host", b"localhost:8085")],
            "client": ("127.0.0.1", 54321),
        }
    )
    monkeypatch.setattr(
        dev_explorer,
        "get_settings",
        lambda: type("Settings", (), {"enable_api_explorer": True})(),
    )
    dev_explorer._require_local_explorer(request)
    remote_request = Request(
        {
            "type": "http",
            "headers": [(b"host", b"api.example.test")],
            "client": ("127.0.0.1", 54321),
        }
    )
    with pytest.raises(HTTPException) as exc_info:
        dev_explorer._require_local_explorer(remote_request)
    assert exc_info.value.status_code == 404


def test_status_refresh_records_transitions_and_overview(client, db, worker_sessions):
    from src.services.jobs.worker import process_next_job

    http, _, _ = client
    response = http.post(
        "/api/v1/refresh",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 202
    job_id = response.json()["id"]
    assert process_next_job("test-worker", worker_sessions)
    db.expire_all()
    job = db.get(Job, job_id)
    assert job.status == "completed"
    assert job.attempt_count == 1
    assert db.query(JobEvent).filter_by(job_id=job_id).count() == 3
    events = http.get("/api/v1/events", params={"status": "healthy"})
    assert events.status_code == 200
    assert events.json()["items"]
    overview = http.get("/api/v1/overview")
    assert overview.status_code == 200
    assert overview.json()["counts"]["servers"]["healthy"] == 3
    assert overview.json()["active_jobs"] == []
    assert len(overview.json()["recent_events"]) <= 10


def test_server_refresh_is_idempotent_and_validates_target(client, db, worker_sessions):
    http, _, _ = client
    headers = {
        "Authorization": f"Bearer {ADMIN_TOKEN}",
        "Idempotency-Key": "server-refresh-once",
    }
    response = http.post("/api/v1/servers/local/refresh", headers=headers)
    assert response.status_code == 202
    repeated = http.post("/api/v1/servers/local/refresh", headers=headers)
    assert repeated.status_code == 202
    assert repeated.json()["id"] == response.json()["id"]
    assert http.post("/api/v1/servers/missing/refresh", headers=headers).status_code == 404


def _configured_app(db, *, source="registry", mode="full_deploy"):
    app_config = db.get(Application, "app")
    app_config.source = source
    app_config.management_mode = mode
    app_config.repository = "https://git.example.test/home/app.git"
    app_config.branch = "main"
    app_config.allowed_hosts = ["remote"]
    app_config.compose_path = "compose.yml"
    app_config.health_check_url = "https://app.example.test/health"
    app_config.hostname_route = "app.example.test"
    app_config.upstream_port = 8080
    db.commit()
    return app_config


def test_deployment_health_check_preserves_configured_port(client, db):
    http, _, _ = client
    app_config = _configured_app(db)
    app_config.health_check_url = "https://app.example.test:8443/health"
    db.commit()

    accepted = http.post(
        "/api/v1/deployments",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
        json={
            "app_id": "app",
            "target_host": "remote",
            "commit_sha": "b" * 40,
        },
    )
    assert accepted.status_code == 202
    job = db.get(Job, accepted.json()["id"])
    assert job.payload["request"]["manifest"]["health_check"] == {
        "path": "/health",
        "port": 8443,
    }


def _webhook_body(app_id="app", compose_file="compose.yml"):
    return {
        "manifest": {
            "app_id": app_id,
            "display_name": "App",
            "target_host": "remote",
            "compose_file": compose_file,
            "routing": {"hostname": "app.example.test", "upstream_port": 8080},
            "health_check": {"path": "/health"},
        },
        "repository": "https://git.example.test/home/app.git",
        "branch": "main",
        "commit_sha": "a" * 40,
        "dry_run": True,
    }


def _signed_webhook_headers(payload, secret, key="test-delivery"):
    body = json.dumps(payload, separators=(",", ":")).encode()
    timestamp = str(int(time.time()))
    message = timestamp.encode() + b"." + key.encode() + b"." + body
    signature = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
    return body, {
        "Content-Type": "application/json",
        "Idempotency-Key": key,
        "X-DevBox-Timestamp": timestamp,
        "X-DevBox-Signature": signature,
    }


def test_manual_deployment_queues_idempotent_deployment_and_history(client, db):
    http, _, _ = client
    _configured_app(db)
    headers = {
        "Authorization": f"Bearer {ADMIN_TOKEN}",
        "Idempotency-Key": "manual-deploy-once",
    }
    request = {
        "app_id": "app",
        "target_host": "remote",
        "commit_sha": "b" * 40,
        "dry_run": True,
    }
    accepted = http.post("/api/v1/deployments", headers=headers, json=request)
    repeated = http.post("/api/v1/deployments", headers=headers, json=request)
    assert accepted.status_code == repeated.status_code == 202
    assert accepted.json()["id"] == repeated.json()["id"]
    assert db.query(Deployment).one().status == "queued"
    assert db.query(Deployment).one().dry_run is True
    assert http.get("/api/v1/deployments?app=app").json()["items"][0]["application_id"] == "app"
    conflict = http.post(
        "/api/v1/deployments",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}", "Idempotency-Key": "another-key"},
        json={**request, "commit_sha": "c" * 40},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "deployment_in_progress"


def test_ci_webhook_is_hmac_authenticated_idempotent_and_preserves_registry_apps(
    client, db, monkeypatch
):
    http, _, _ = client
    secret = "ci-webhook-secret-for-tests-32-bytes"
    monkeypatch.setenv("DEVBOX_CI_WEBHOOK_SECRET", secret)
    _configured_app(db, source="registry")
    payload = _webhook_body()
    body, headers = _signed_webhook_headers(payload, secret)
    denied = http.post("/api/v1/webhooks/ci-deploy", content=body, headers=headers)
    assert denied.status_code == 403
    assert denied.json()["error"]["code"] == "registry_app_protected"
    assert db.query(Deployment).count() == 0
    app_config = db.get(Application, "app")
    assert app_config.source == "registry"
    assert app_config.allowed_hosts == ["remote"]

    invalid = http.post(
        "/api/v1/webhooks/ci-deploy",
        content=body,
        headers={**headers, "X-DevBox-Signature": "0" * 64, "Idempotency-Key": "invalid"},
    )
    assert invalid.status_code == 401
    assert invalid.json()["error"]["code"] == "invalid_webhook_signature"


def test_ci_webhook_accepts_only_preconfigured_ci_application(client, db, monkeypatch):
    http, _, _ = client
    secret = "ci-webhook-secret-for-tests-32-bytes"
    monkeypatch.setenv("DEVBOX_CI_WEBHOOK_SECRET", secret)
    _configured_app(db, source="ci")
    payload = _webhook_body()
    body, headers = _signed_webhook_headers(payload, secret)
    first = http.post("/api/v1/webhooks/ci-deploy", content=body, headers=headers)
    second = http.post("/api/v1/webhooks/ci-deploy", content=body, headers=headers)
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert db.query(Deployment).one().requested_by == "ci-webhook"
    assert db.query(WebhookDelivery).one().job_id == first.json()["id"]
    assert db.get(Application, "app").allowed_hosts == ["remote"]


def test_deploy_worker_uses_last_healthy_commit_and_records_success(
    client, db, worker_sessions, monkeypatch
):
    from src.services.jobs import worker as job_worker

    http, _, _ = client
    _configured_app(db)
    previous = Deployment(
        application_id="app",
        host_id="remote",
        commit_or_digest="a" * 40,
        requested_by="admin-test",
        status="healthy",
    )
    db.add(previous)
    db.commit()
    calls = []
    monkeypatch.setattr(
        job_worker,
        "deploy_to_agent",
        lambda server_id, payload: calls.append((server_id, payload))
        or job_worker.AgentDeploymentResponse(status="healthy"),
    )
    accepted = http.post(
        "/api/v1/deployments",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
        json={
            "app_id": "app",
            "target_host": "remote",
            "commit_sha": "b" * 40,
        },
    )
    assert accepted.status_code == 202
    assert job_worker.process_next_job("test-worker", worker_sessions)
    db.expire_all()
    deployment = db.query(Deployment).filter_by(commit_or_digest="b" * 40).one()
    assert deployment.status == "healthy"
    assert calls[0][0] == "remote"
    assert calls[0][1].previous_commit == "a" * 40
    assert calls[0][1].manifest.target_host == "remote"
    audit = db.query(AuditEvent).filter_by(action="deploy_application").order_by(AuditEvent.id.desc()).first()
    assert audit.result == "completed" and audit.actor == "admin-test"
    assert http.get(f"/api/v1/deployments/{deployment.id}").status_code == 200


def test_deploy_worker_marks_automatic_rollback_and_links_deployment(
    client, db, worker_sessions, monkeypatch
):
    from src.services.jobs import worker as job_worker

    http, _, _ = client
    _configured_app(db)
    previous = Deployment(
        application_id="app",
        host_id="remote",
        commit_or_digest="a" * 40,
        requested_by="admin-test",
        status="healthy",
    )
    db.add(previous)
    db.commit()
    monkeypatch.setattr(
        job_worker,
        "deploy_to_agent",
        lambda *_args: job_worker.AgentDeploymentResponse(status="rolled_back"),
    )
    accepted = http.post(
        "/api/v1/deployments",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
        json={
            "app_id": "app",
            "target_host": "remote",
            "commit_sha": "b" * 40,
        },
    )
    assert accepted.status_code == 202
    assert job_worker.process_next_job("test-worker", worker_sessions)
    db.expire_all()
    failed = db.query(Deployment).filter_by(commit_or_digest="b" * 40).one()
    job = db.get(Job, accepted.json()["id"])
    assert failed.status == "rolled_back"
    assert failed.rollback_of == previous.id
    assert job.status == "failed"
    assert "previous release was restored" in job.error_summary


def test_deploy_worker_fails_closed_without_a_configured_agent(
    client, db, worker_sessions, monkeypatch
):
    from src.services.jobs import worker as job_worker

    http, _, _ = client
    _configured_app(db)
    monkeypatch.delenv("DEVBOX_AGENT_ENDPOINTS", raising=False)
    monkeypatch.delenv("DEVBOX_AGENT_SECRETS", raising=False)
    accepted = http.post(
        "/api/v1/deployments",
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
        json={
            "app_id": "app",
            "target_host": "remote",
            "commit_sha": "b" * 40,
        },
    )
    assert accepted.status_code == 202
    assert job_worker.process_next_job("test-worker", worker_sessions)
    db.expire_all()
    assert db.get(Job, accepted.json()["id"]).status == "failed"
    assert db.query(Deployment).one().status == "failed"


def test_deployment_manifest_rejects_unsafe_paths_and_nonfull_commits():
    from pydantic import ValidationError

    from src.contracts.deployment import DeploymentWebhookRequest

    payload = _webhook_body()
    payload["manifest"]["compose_file"] = "../compose.yml"
    with pytest.raises(ValidationError):
        DeploymentWebhookRequest.model_validate(payload)
    payload = _webhook_body()
    payload["manifest"]["health_check"]["path"] = "/../../etc/passwd"
    with pytest.raises(ValidationError):
        DeploymentWebhookRequest.model_validate(payload)
    payload = _webhook_body()
    payload["commit_sha"] = "deadbeef"
    with pytest.raises(ValidationError):
        DeploymentWebhookRequest.model_validate(payload)


def test_node_agent_requires_valid_hmac_and_rejects_replays(monkeypatch):
    from fastapi.testclient import TestClient as AgentTestClient

    from src.agent.api import app as agent_app
    from src.agent.schemas import AgentDeploymentRequest, AgentDeploymentResponse

    secret = "node-agent-test-secret-with-32-bytes"
    deploy_requests = []

    def fake_deploy(payload):
        deploy_requests.append(payload)
        return AgentDeploymentResponse(status="dry_run")

    monkeypatch.setenv("DEVBOX_AGENT_SECRET", secret)
    monkeypatch.setenv("DEVBOX_AGENT_SERVER_ID", "remote")
    monkeypatch.setattr("src.agent.api.deploy", fake_deploy)
    payload = {
        "job_id": str(uuid.uuid4()),
        "deployment_id": str(uuid.uuid4()),
        "manifest": _webhook_body()["manifest"],
        "repository": "https://git.example.test/home/app.git",
        "commit_sha": "a" * 40,
        "previous_commit": None,
        "protected_containers": [],
        "dry_run": True,
    }
    body = json.dumps(payload, separators=(",", ":")).encode()
    timestamp = str(int(time.time()))
    signature = hmac.new(
        secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
    ).hexdigest()
    headers = {
        "Content-Type": "application/json",
        "X-DevBox-Timestamp": timestamp,
        "X-DevBox-Signature": signature,
    }
    with AgentTestClient(agent_app) as client:
        accepted = client.post("/v1/deployments", content=body, headers=headers)
        replay = client.post("/v1/deployments", content=body, headers=headers)
    assert accepted.status_code == 200
    assert accepted.json() == {"status": "dry_run"}
    assert isinstance(deploy_requests[0], AgentDeploymentRequest)
    assert replay.status_code == 401
    assert replay.json()["error"]["code"] == "replayed_agent_request"


def test_restart_worker_executes_and_exposes_job_history(client, db, worker_sessions):
    from src.services.jobs.worker import process_next_job

    http, container, _ = client
    response = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "operator request"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 202
    job_id = response.json()["id"]
    assert process_next_job("test-worker", worker_sessions)
    db.expire_all()
    job = db.get(Job, job_id)
    assert job.status == "completed"
    assert job.attempt_count == 1
    assert container.restart_calls == 1
    detail = http.get(f"/api/v1/jobs/{job_id}")
    assert detail.status_code == 200
    assert detail.json()["status"] == "completed"
    assert [event["message"] for event in detail.json()["events"]] == [
        "Container restart queued",
        "Job execution started",
        "Job completed",
    ]
    assert http.get("/api/v1/jobs", params={"status": "completed"}).json()["items"][0]["id"] == job_id


def test_restart_worker_rechecks_protection_before_touching_docker(
    client, db, worker_sessions
):
    from src.services.jobs.worker import process_next_job

    http, container, _ = client
    response = http.post(
        "/api/v1/servers/remote/containers/restart",
        json={"container_id": "abcdef", "reason": "queued before protection change"},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert response.status_code == 202
    app_config = db.get(Application, "app")
    app_config.allowed_hosts = ["remote"]
    db.commit()
    assert process_next_job("test-worker", worker_sessions)
    db.expire_all()
    job = db.get(Job, response.json()["id"])
    assert job.status == "failed"
    assert "cannot be restarted" in job.error_summary
    assert getattr(container, "restart_calls", 0) == 0


def test_job_worker_retries_transient_failures(client, db, worker_sessions, monkeypatch):
    from src.services.jobs import worker as job_worker

    job = Job(type="container_restart", status="queued", payload={"server_id": "remote"})
    db.add(job)
    db.commit()
    monkeypatch.setattr(
        job_worker,
        "_execute_job",
        lambda *_args: (_ for _ in ()).throw(ConnectionError("secret details")),
    )
    assert job_worker.process_next_job("test-worker", worker_sessions)
    db.expire_all()
    retried = db.get(Job, job.id)
    assert retried.status == "queued"
    assert retried.attempt_count == 1
    assert retried.error_summary == "Docker host is temporarily unavailable"
    assert db.query(JobEvent).filter_by(job_id=job.id).count() == 2


def test_stream_ticket_is_bound_to_type_and_single_use(client, db):
    from src.api.events import _consume_ticket

    http, _, _ = client
    response = http.post(
        "/api/v1/stream-tickets",
        json={"stream_type": "events"},
        headers={"Authorization": f"Bearer {READ_TOKEN}"},
    )
    assert response.status_code == 201
    ticket_data = response.json()
    assert ticket_data["ticket"] not in str(db.query(StreamTicket).one().ticket_hash)
    consumed = _consume_ticket(ticket_data["ticket"], "events", db)
    assert consumed.consumed_at is not None
    with pytest.raises(HTTPException) as exc:
        _consume_ticket(ticket_data["ticket"], "events", db)
    assert exc.value.status_code == 401
    assert http.post(
        "/api/v1/stream-tickets",
        json={"stream_type": "logs"},
        headers={"Authorization": "Bearer " + READ_TOKEN},
    ).status_code == 422


def test_ticketed_log_stream_redacts_and_closes_docker_stream(client):
    http, container, connections = client
    issued = http.post(
        "/api/v1/stream-tickets",
        json={
            "stream_type": "logs",
            "server_id": "local",
            "container_id": "abcdef",
        },
    )
    assert issued.status_code == 201
    ticket = issued.json()["ticket"]
    response = http.get(
        "/api/v1/servers/local/containers/abcdef/logs/stream",
        params={"ticket": ticket},
        headers={},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "token=[REDACTED]" in response.text
    assert "token=secret" not in response.text
    assert container.stream.closed
    assert connections[-1][1].closed
    replay = http.get(
        "/api/v1/servers/local/containers/abcdef/logs/stream",
        params={"ticket": ticket},
        headers={},
    )
    assert replay.status_code == 401
    assert len(connections) == 1


def test_event_sse_resumes_after_last_event_id(client, db, monkeypatch, database):
    from src.api.events import _event_stream

    monkeypatch.setattr("src.api.events.SessionLocal", database)
    event = SystemEvent(
        event_type="status_changed",
        target_type="server",
        target_id="local",
        data={"previous_status": "unknown", "status": "healthy"},
    )
    db.add(event)
    db.flush()
    event_id = event.id
    db.commit()
    stream_slots = app.state.stream_slots
    assert stream_slots.acquire(blocking=False)
    stream = _event_stream(event_id - 1, stream_slots, 30, 10)
    first = next(stream)
    stream.close()
    assert f"id: {event_id}" in first
    assert '"status":"healthy"' in first


def test_log_stream_failure_is_reported_without_leaking_details():
    from src.api.events import _log_stream

    class BrokenStream:
        def __iter__(self):
            raise RuntimeError("private token=should-not-leak")

        def close(self):
            self.closed = True

    class Client:
        def close(self):
            self.closed = True

    slots = threading.BoundedSemaphore(1)
    assert slots.acquire(blocking=False)
    stream = _log_stream(BrokenStream(), Client(), slots, 30, 10)
    frame = next(stream)
    stream.close()

    assert "event: error" in frame
    assert "log_stream_failed" in frame
    assert "should-not-leak" not in frame


def test_registry_seed_upserts_pinned_configuration(db, worker_sessions, tmp_path, monkeypatch):
    registry = tmp_path / "registry.yaml"
    registry.write_text(
        """\
servers:
  - id: local
    name: Seeded Local
    address: unused
    connector_type: local_socket
    ssh_user: unused
    enabled: true
applications:
  - id: app
    display_name: Pinned App
    management_mode: monitor_only
    working_dir: /pinned
    allowed_hosts: [local]
    protected_containers: [critical]
""",
        encoding="utf-8",
    )
    monkeypatch.setattr(startup_seed, "REGISTRY_PATH", registry)

    sync_registry_from_yaml(db, str(registry))
    db.expire_all()
    assert db.get(Server, "local").name == "Seeded Local"
    app_config = db.get(Application, "app")
    assert app_config.display_name == "Pinned App"
    assert app_config.source == "registry"
    assert app_config.management_mode == "monitor_only"


@pytest.mark.parametrize("reachable", [True, False])
def test_infrastructure_probe_reconciles_status_with_fake_docker(
    db, worker_sessions, monkeypatch, reachable
):
    class FakeProbeClient:
        def connect(self):
            if not reachable:
                raise ConnectionError("simulated offline host")

        def snapshot_containers(self):
            return []

        def close(self):
            pass

    monkeypatch.setattr(
        startup_seed,
        "client_for",
        lambda _server: FakeProbeClient(),
    )

    result = startup_seed.probe_infrastructure({"local"}, timeout_seconds=1)
    db.expire_all()
    assert result["servers"]["local"] == ("healthy" if reachable else "unreachable")
    assert db.get(Server, "local").status == result["servers"]["local"]
    assert db.get(Application, "app").status == ("not_found" if reachable else "unknown")


def test_health_checks_are_restricted_and_emit_transitions(
    client, db, monkeypatch, worker_sessions
):
    http, _, _ = client
    application = db.get(Application, "app")
    application.hostname_route = "health.example.test"
    application.health_check_url = "https://health.example.test/ready"
    db.commit()
    codes = iter((200, 503))

    class Response:
        def __init__(self, status):
            self.status = status

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    class Opener:
        def open(self, request, timeout):
            assert request.full_url == application.health_check_url
            assert timeout == 5
            return Response(next(codes))

    monkeypatch.setattr(
        "src.services.health_checks.urllib.request.build_opener",
        lambda *_handlers: Opener(),
    )
    assert probe_health_checks() == {"app": "healthy"}
    assert probe_health_checks() == {"app": "unhealthy"}
    db.expire_all()
    application = db.get(Application, "app")
    assert application.health_status_code == 503
    assert db.query(SystemEvent).filter_by(event_type="health_changed").count() == 2
    assert http.get("/api/v1/applications/app/health").json()["health_status"] == "unhealthy"


def test_health_check_rejects_unconfigured_destinations(client, db, monkeypatch, database):
    from src.services.health_checks import _request_health

    application = db.get(Application, "app")
    application.health_check_url = "http://attacker.example.test/"
    servers = {server.id: server for server in db.query(Server).all()}
    monkeypatch.setattr(
        "src.services.health_checks.urllib.request.build_opener",
        lambda *_args: pytest.fail("unapproved health URL must not be requested"),
    )
    assert _request_health(application.health_check_url, application, servers) == (
        "unhealthy",
        None,
    )


def test_auto_discovery_refreshes_discovered_labels_but_preserves_registry(db):
    discovered = Application(
        id="demo",
        display_name="Old name",
        management_mode="full_deploy",
        working_dir="/opt/demo",
        allowed_hosts=["local"],
        protected_containers=[],
        source="discovered",
    )
    registry = Application(
        id="pinned",
        display_name="Pinned name",
        management_mode="monitor_only",
        working_dir="/opt/pinned",
        allowed_hosts=["local"],
        protected_containers=[],
        source="registry",
    )
    db.add_all([discovered, registry])
    db.commit()

    def snapshot(project, workdir, labels):
        merged = {
            "com.docker.compose.project": project,
            "com.docker.compose.project.working_dir": workdir,
            **labels,
        }
        return ContainerSnapshot(name="sample", state="running", labels=merged)

    register_discovered_projects(
        db,
        "local",
        [
            snapshot("demo", "/opt/demo", {"devbox.display_name": "Updated"}),
            snapshot("pinned", "/opt/pinned", {"devbox.display_name": "Injected"}),
        ],
    )
    db.flush()
    assert db.get(Application, "demo").display_name == "Updated"
    assert db.get(Application, "demo").management_mode == "monitor_only"
    assert db.get(Application, "pinned").display_name == "Pinned name"

    register_discovered_projects(db, "remote", [snapshot("demo", "/opt/demo", {})])
    assert db.get(Application, "remote-demo") is not None


def test_invalid_connectors_fail_closed():
    with pytest.raises(ValueError, match="Unsupported"):
        DockerClient("example", connector_type="tcp")
    with pytest.raises(ValueError, match="SSH identity"):
        DockerClient("example", connector_type="ssh", ssh_key_path="/some/key")
    with pytest.raises(ValueError, match="local_socket"):
        DockerClient("example", connector_type="local_socket", ssh_key_path="/some/key")
    assert DockerClient("proxy:2375", connector_type="http").base_url == "http://proxy:2375"
    with pytest.raises(ValueError, match="plain HTTP"):
        DockerClient("https://proxy:2376", connector_type="http")
    assert not hasattr(DockerClient, "run_command")


def test_connection_failure_closes_client(monkeypatch):
    fake = FakeDocker(FakeContainer())

    def fail_ping():
        raise docker.errors.DockerException("connection failed")

    fake.ping = fail_ping
    monkeypatch.setattr(docker, "DockerClient", lambda **kwargs: fake)
    connection = DockerClient("unused", connector_type="local_socket")
    with pytest.raises(ConnectionError):
        connection.connect()
    assert fake.closed and connection.client is None


def test_log_limits_enforced_inside_client():
    connection = DockerClient("unused", connector_type="local_socket")
    connection.client = FakeDocker(FakeContainer())
    for tail in (0, MAX_LOG_LINES + 1):
        with pytest.raises(ValueError, match="tail"):
            connection.get_bounded_logs("critical", tail)
