from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials
from fastapi.testclient import TestClient

from src.api.demo import router
from src.api.demo.common import _principal, _utc_datetime
from src.database.models.schemas import AuditEventRead, SystemEventRead
from src.services.demo_state import state


def _client():
    app = FastAPI()
    app.include_router(router)
    return TestClient(app)


def test_demo_auth_helpers_enforce_scopes_and_normalize_utc():
    naive = datetime(2026, 1, 1)
    assert _utc_datetime(naive).utcoffset() == timedelta(0)
    offset = datetime.fromisoformat("2026-01-01T03:00:00+03:00")
    assert _utc_datetime(offset) == datetime(2026, 1, 1, tzinfo=timezone.utc)

    read_token = HTTPAuthorizationCredentials(
        scheme="Bearer", credentials="devbox-demo-read"
    )
    assert _principal(read_token, "read") == "demo-read"
    with pytest.raises(HTTPException) as exc_info:
        _principal(read_token, "deploy")
    assert exc_info.value.status_code == 403
    with pytest.raises(HTTPException) as exc_info:
        _principal(None, "read")
    assert exc_info.value.status_code == 401


def test_demo_api_runs_with_static_credentials_and_no_database():
    with _client() as client:
        assert client.get("/api/v1/overview").status_code == 401
        read_headers = {"Authorization": "Bearer devbox-demo-read"}
        overview = client.get("/api/v1/overview", headers=read_headers)
        assert overview.status_code == 200
        assert overview.json()["counts"]["servers"]["healthy"] == 1
        assert len(client.get("/api/v1/servers", headers=read_headers).json()["items"]) == 2
        assert client.get(
            "/api/v1/applications/email-budget-tracker",
            headers=read_headers,
        ).status_code == 200
        assert client.get(
            "/api/v1/servers",
            headers={"Authorization": "Bearer devbox-demo-act"},
        ).status_code == 200


def test_demo_stream_tickets_and_restart_idempotency():
    with _client() as client:
        read_headers = {"Authorization": "Bearer devbox-demo-read"}
        ticket = client.post(
            "/api/v1/stream-tickets",
            headers=read_headers,
            json={"stream_type": "events"},
        ).json()["ticket"]
        stream = client.get("/api/v1/events/stream", params={"ticket": ticket})
        assert stream.status_code == 200
        assert "event: update" in stream.text
        assert client.get("/api/v1/events/stream", params={"ticket": ticket}).status_code == 401

        actor_headers = {
            "Authorization": "Bearer devbox-demo-act",
            "Idempotency-Key": "safe-demo-restart",
        }
        protected = client.post(
            "/api/v1/servers/node-1/containers/restart",
            headers=actor_headers,
            json={"container_id": "1bc2d3e4f567", "reason": "demo"},
        )
        assert protected.status_code == 403
        first = client.post(
            "/api/v1/servers/node-1/containers/restart",
            headers=actor_headers,
            json={"container_id": "9a31be7d4eaa", "reason": "demo"},
        )
        second = client.post(
            "/api/v1/servers/node-1/containers/restart",
            headers=actor_headers,
            json={"container_id": "9a31be7d4eaa", "reason": "demo"},
        )
        assert first.status_code == second.status_code == 202
        assert first.json()["id"] == second.json()["id"]


def test_demo_deployment_contract_and_job_target_filters():
    with _client() as client:
        headers = {
            "Authorization": "Bearer devbox-demo-deploy",
            "Idempotency-Key": "demo-deploy-contract-test",
        }
        request = {
            "app_id": "email-budget-tracker",
            "target_host": "node-1",
            "commit_sha": "0123456789abcdef0123456789abcdef01234567",
            "dry_run": False,
        }
        first = client.post("/api/v1/deployments", headers=headers, json=request)
        retry = client.post("/api/v1/deployments", headers=headers, json=request)
        assert first.status_code == retry.status_code == 202
        assert first.json()["id"] == retry.json()["id"]

        filtered = client.get(
            "/api/v1/jobs?server=node-1&app=email-budget-tracker",
            headers=headers,
        ).json()["items"]
        assert [job["id"] for job in filtered] == [first.json()["id"]]
        history = client.get(
            "/api/v1/deployments?server=node-1&app=email-budget-tracker",
            headers=headers,
        ).json()["items"]
        assert len(history) == 1
        deployment_id = history[0]["id"]
        assert client.get(
            f"/api/v1/deployments/{deployment_id}",
            headers=headers,
        ).json()["status"] == "healthy"
        rollback_headers = {
            "Authorization": "Bearer devbox-demo-deploy",
            "Idempotency-Key": "demo-rollback-contract-test",
        }
        rolled_back = client.post(
            f"/api/v1/deployments/{deployment_id}/rollback",
            headers=rollback_headers,
        )
        retry_rollback = client.post(
            f"/api/v1/deployments/{deployment_id}/rollback",
            headers=rollback_headers,
        )
        assert rolled_back.status_code == retry_rollback.status_code == 202
        assert rolled_back.json()["id"] == retry_rollback.json()["id"]
        rollback_history = client.get(
            "/api/v1/deployments?app=email-budget-tracker",
            headers=headers,
        ).json()["items"]
        assert len(rollback_history) == 2
        assert any(
            item["rollback_of"] == deployment_id for item in rollback_history
        )

        assert client.post(
            "/api/v1/deployments",
            headers={
                "Authorization": "Bearer devbox-demo-deploy",
                "Idempotency-Key": "demo-monitor-only-test",
            },
            json={**request, "app_id": "node-2-storage"},
        ).status_code == 403


def test_demo_server_since_filter_uses_last_seen_timestamp():
    with _client() as client:
        node_two = next(
            server for server in state.servers_snapshot() if server.id == "node-2"
        )
        cutoff = node_two.last_seen_at + timedelta(seconds=1)
        response = client.get(
            "/api/v1/servers",
            params={"since": cutoff.isoformat()},
            headers={"Authorization": "Bearer devbox-demo-read"},
        )
        assert [server["id"] for server in response.json()["items"]] == ["node-1"]


def test_demo_container_since_accepts_naive_utc_timestamp():
    with _client() as client:
        container = state.containers_snapshot("node-1")[0]
        cutoff = datetime.fromisoformat(container.created) - timedelta(days=1)
        response = client.get(
            "/api/v1/servers/node-1/containers",
            params={"since": cutoff.replace(tzinfo=None).isoformat()},
            headers={"Authorization": "Bearer devbox-demo-read"},
        )
        assert response.status_code == 200
        assert [item["id"] for item in response.json()["items"]] == [container.id]


def test_demo_event_pagination_orders_numeric_ids(monkeypatch):
    events = [
        SystemEventRead(
            id=str(index),
            event_type="status_changed",
            target_type="server",
            target_id="node-1",
            created_at=datetime.now(timezone.utc),
            data={},
        )
        for index in range(1, 13)
    ]
    monkeypatch.setattr(state, "events_snapshot", lambda: events)
    with _client() as client:
        headers = {"Authorization": "Bearer devbox-demo-read"}
        first = client.get("/api/v1/events?after=9&limit=1", headers=headers)
        assert [event["id"] for event in first.json()["items"]] == ["10"]
        assert first.json()["next_cursor"] == "10"
        second = client.get("/api/v1/events?after=10&limit=1", headers=headers)
        assert [event["id"] for event in second.json()["items"]] == ["11"]


def test_demo_audit_filters_match_production_contract(monkeypatch):
    events = [
        AuditEventRead(
            id="1",
            actor="demo",
            action="deploy_application",
            target="node-1:budget-tracker",
            timestamp=datetime.now(timezone.utc),
            result="completed",
            request_metadata={},
        ),
        AuditEventRead(
            id="2",
            actor="demo",
            action="deploy_application",
            target="node-2:storage",
            timestamp=datetime.now(timezone.utc),
            result="failed",
            request_metadata={},
        ),
    ]
    monkeypatch.setattr(state, "audit_snapshot", lambda: events)
    with _client() as client:
        response = client.get(
            "/api/v1/audit?status=completed&server=node-1&app=budget-tracker",
            headers={"Authorization": "Bearer devbox-demo-read"},
        )
        assert response.status_code == 200
        assert [event["id"] for event in response.json()["items"]] == ["1"]


def test_demo_deployment_idempotency_key_length_matches_production():
    headers = {"Authorization": "Bearer devbox-demo-deploy"}
    request = {
        "app_id": "email-budget-tracker",
        "target_host": "node-1",
        "commit_sha": "0123456789abcdef0123456789abcdef01234567",
    }
    with _client() as client:
        assert client.post(
            "/api/v1/deployments",
            headers={**headers, "Idempotency-Key": ""},
            json=request,
        ).status_code == 422
        assert client.post(
            "/api/v1/deployments",
            headers={**headers, "Idempotency-Key": "x" * 129},
            json=request,
        ).status_code == 422
