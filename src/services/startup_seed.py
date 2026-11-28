"""
Startup seed
============
Runs when the API boots and answers two questions:

  1. What SHOULD exist?   -> load registry.yaml into PostgreSQL (servers + apps)
  2. What is actually UP? -> connect to every enabled server, look at its
                             containers, and record server + application status.

Statuses written
----------------
Server.status        healthy | unreachable
Application.status   running   all matching containers are running
                     degraded  some (not all) matching containers are running
                     stopped   matching containers exist but none are running
                     not_found no matching containers on any allowed host
                     unknown   an allowed host could not be reached, so we can't say

A container "belongs" to an application if ANY of these is true:
  - its Compose project label equals the application id
  - its Compose working_dir label equals the application's working_dir
  - its name is listed in the application's protected_containers

Run it by hand (no API needed):
    uv run python -m src.services.startup_seed
"""

import logging
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict

from sqlalchemy.orm import Session

from src.clients.docker_client import ContainerSnapshot, client_for
from src.config import get_settings
from src.database.database import SessionLocal
from src.database.models.entities import Application, Server
from src.services.auto_discovery import (
    COMPOSE_PROJECT,
    COMPOSE_WORKDIR,
    register_discovered_projects,
)
from src.services.events import record_status_change
from src.services.registry.registry_sync import sync_registry_from_yaml

# Child of uvicorn's logger so INFO lines show up in the normal server output.
log = logging.getLogger("uvicorn.error.devbox_seed")


class ProbeReport(TypedDict):
    servers: dict[str, str]
    applications: dict[str, str]

REGISTRY_PATH = Path(__file__).parent / "registry" / "registry.yaml"

# --------------------------------------------------------------------------- #
# Step 1: seed the registry
# --------------------------------------------------------------------------- #

def seed_registry() -> None:
    """Upsert registry.yaml after the database has been migrated."""

    if not REGISTRY_PATH.exists():
        log.warning("Registry file not found at %s - nothing seeded", REGISTRY_PATH)
        return

    with SessionLocal() as db:
        sync_registry_from_yaml(db, str(REGISTRY_PATH))
    log.info("Registry seeded from %s", REGISTRY_PATH)


# --------------------------------------------------------------------------- #
# Step 2: find out what is actually up
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class _Target:
    """Plain copy of the Server columns we need, safe to hand to a worker thread."""

    id: str
    address: str
    ssh_user: str
    connector_type: str
    ssh_key_path: str | None = None


@dataclass
class ServerProbe:
    server_id: str
    reachable: bool
    containers: list[ContainerSnapshot] = field(default_factory=list)
    error: str | None = None


def _probe_server(target: _Target) -> ServerProbe:
    client = client_for(target)
    try:
        client.connect()
        return ServerProbe(target.id, True, client.snapshot_containers())
    except Exception as e:  # ssh/auth/network/docker errors all mean "can't see it"
        return ServerProbe(target.id, False, error=str(e))
    finally:
        client.close()


def _probe_all(
    targets: list[_Target], timeout_seconds: int
) -> dict[str, ServerProbe]:
    """Probe every server in parallel, bounded by the configured timeout."""
    pool = ThreadPoolExecutor(max_workers=len(targets), thread_name_prefix="probe")
    futures = {t.id: pool.submit(_probe_server, t) for t in targets}
    wait(futures.values(), timeout=timeout_seconds)

    results: dict[str, ServerProbe] = {}
    for t in targets:
        fut = futures[t.id]
        if fut.done():
            results[t.id] = fut.result()
        else:
            results[t.id] = ServerProbe(
                t.id, False, error=f"timed out after {timeout_seconds}s"
            )
    pool.shutdown(wait=False, cancel_futures=True)
    return results


def _belongs_to(app: Application, c: ContainerSnapshot) -> bool:
    if c.labels.get(COMPOSE_PROJECT) == app.id:
        return True
    workdir = (c.labels.get(COMPOSE_WORKDIR) or "").rstrip("/")
    if workdir and workdir == (app.working_dir or "").rstrip("/"):
        return True
    return c.name in (app.protected_containers or [])


def _app_status(
    app: Application, probes: dict[str, ServerProbe]
) -> tuple[str, str | None]:
    """Returns (status, server_id where it was seen)."""
    if not app.allowed_hosts:
        return "unknown", None
    hosts = [probes[h] for h in (app.allowed_hosts or []) if h in probes]
    reachable = [p for p in hosts if p.reachable]
    missing_hosts = len(hosts) < len(app.allowed_hosts)

    matched = [
        (p.server_id, c) for p in reachable for c in p.containers if _belongs_to(app, c)
    ]

    if not matched:
        # If we couldn't look everywhere, absence proves nothing.
        return (
            "unknown"
            if missing_hosts or len(reachable) < len(hosts) or not hosts
            else "not_found"
        ), None

    running = [m for m in matched if m[1].state == "running"]
    seen_on = (running or matched)[0][0]

    if len(running) == len(matched):
        return "running", seen_on
    if running:
        return "degraded", seen_on
    return "stopped", seen_on


def _update_server_statuses(
    db: Session,
    servers: list[Server],
    probes: dict[str, ServerProbe],
    checked_at: datetime,
) -> None:
    for server in servers:
        probe = probes[server.id]
        next_status = "healthy" if probe.reachable else "unreachable"
        if server.status != next_status:
            record_status_change(
                db,
                target_type="server",
                target_id=server.id,
                previous_status=server.status,
                status=next_status,
                server_ids=[server.id],
            )
            server.status_since = checked_at
        server.status = next_status
        server.last_checked_at = checked_at
        if probe.reachable:
            server.last_seen_at = checked_at
            log.info(
                "  server %-8s healthy      (%d containers)",
                server.id,
                len(probe.containers),
            )
        else:
            log.warning("  server %-8s UNREACHABLE  (%s)", server.id, probe.error)


def _discover_reachable_projects(
    db: Session,
    servers: list[Server],
    probes: dict[str, ServerProbe],
) -> None:
    for server in servers:
        probe = probes[server.id]
        if probe.reachable:
            register_discovered_projects(db, server.id, probe.containers)


def _update_application_statuses(
    db: Session,
    probes: dict[str, ServerProbe],
    server_ids: set[str] | None,
    checked_at: datetime,
) -> dict[str, str]:
    app_status: dict[str, str] = {}
    for application in db.query(Application).all():
        if (
            server_ids is not None
            and not set(application.allowed_hosts or []).issubset(probes)
        ):
            continue
        status, seen_on = _app_status(application, probes)
        if application.status != status:
            record_status_change(
                db,
                target_type="application",
                target_id=application.id,
                previous_status=application.status,
                status=status,
                server_ids=application.allowed_hosts or [],
            )
            application.status_since = checked_at
        application.status = status
        application.last_checked_at = checked_at
        if seen_on:
            application.last_seen_host = seen_on
        app_status[application.id] = status
        log.info(
            "  app    %-22s %-10s %s",
            application.id,
            status,
            f"on {seen_on}" if seen_on else "",
        )
    return app_status


def probe_infrastructure(
    server_ids: set[str] | None = None,
    *,
    timeout_seconds: int | None = None,
) -> ProbeReport:
    """
    Connect to every enabled server, then update Server + Application status.
    Blocking (SSH) - call it from a thread / background task, not the event loop.
    Never raises for an unreachable host; that's just a status.
    """
    with SessionLocal() as db:
        server_query = db.query(Server).filter(Server.enabled.is_(True))
        if server_ids is not None:
            server_query = server_query.filter(Server.id.in_(server_ids))
        servers = server_query.order_by(Server.id).all()
        if not servers:
            log.warning("No enabled servers in the registry - nothing to probe")
            return {"servers": {}, "applications": {}}

        configured_timeout = (
            get_settings().probe_timeout
            if timeout_seconds is None
            else timeout_seconds
        )
        probes = _probe_all(
            [
                _Target(s.id, s.address, s.ssh_user, s.connector_type, s.ssh_key_path)
                for s in servers
            ],
            configured_timeout,
        )
        now = datetime.now(timezone.utc)
        _update_server_statuses(db, servers, probes, now)
        _discover_reachable_projects(db, servers, probes)
        app_status = _update_application_statuses(db, probes, server_ids, now)
        db.commit()

        return {
            "servers": {s.id: s.status for s in servers},
            "applications": app_status,
        }


def run_startup_seed() -> ProbeReport:
    """Seed the registry, then probe. Handy for scripts and the CLI entry point."""
    seed_registry()
    return probe_infrastructure()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
    report = run_startup_seed()
    print(report)
