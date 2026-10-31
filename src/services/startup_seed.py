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
import os
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import text

from src.clients.docker_client import ContainerSnapshot, DockerClient
from src.database.database import Base, SessionLocal, engine
from src.database.models.entities import Application, Server
from src.services.auto_discovery import (
    COMPOSE_PROJECT,
    COMPOSE_WORKDIR,
    register_discovered_projects,
)
from src.services.registry.registry_sync import sync_registry_from_yaml

# Child of uvicorn's logger so INFO lines show up in the normal server output.
log = logging.getLogger("uvicorn.error.devbox_seed")

REGISTRY_PATH = Path(__file__).parent / "registry" / "registry.yaml"

# Hard ceiling for the whole probe. An unreachable Tailscale host can otherwise
# hang in the ssh connect for a long time.
PROBE_TIMEOUT_SECONDS = int(os.getenv("DEVBOX_PROBE_TIMEOUT", "20"))


# --------------------------------------------------------------------------- #
# Step 1: seed the registry
# --------------------------------------------------------------------------- #

# create_all() never alters existing tables, so columns added after the first
# run are added here. Idempotent; a no-op on a fresh database.
_ADD_COLUMNS_SQL = [
    "ALTER TABLE devbox_applications "
    "ADD COLUMN IF NOT EXISTS status VARCHAR(32) NOT NULL DEFAULT 'unknown'",
    "ALTER TABLE devbox_applications "
    "ADD COLUMN IF NOT EXISTS last_seen_host VARCHAR(64)",
    "ALTER TABLE devbox_applications "
    "ADD COLUMN IF NOT EXISTS last_checked_at TIMESTAMPTZ",
]


def _ensure_columns() -> None:
    if engine.dialect.name != "postgresql":
        return
    with engine.begin() as conn:
        for stmt in _ADD_COLUMNS_SQL:
            conn.execute(text(stmt))


def seed_registry() -> None:
    """Create tables, add any new columns, and upsert registry.yaml. DB only - fast."""
    Base.metadata.create_all(bind=engine)
    _ensure_columns()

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


@dataclass
class ServerProbe:
    server_id: str
    reachable: bool
    containers: list[ContainerSnapshot] = field(default_factory=list)
    error: str | None = None


def _probe_server(target: _Target) -> ServerProbe:
    client = DockerClient(
        host_address=target.address,
        ssh_user=target.ssh_user,
        connector_type=target.connector_type,
    )
    try:
        client.connect()
        return ServerProbe(target.id, True, client.snapshot_containers())
    except Exception as e:  # ssh/auth/network/docker errors all mean "can't see it"
        return ServerProbe(target.id, False, error=str(e))
    finally:
        client.close()


def _probe_all(targets: list[_Target]) -> dict[str, ServerProbe]:
    """Probe every server in parallel, bounded by PROBE_TIMEOUT_SECONDS overall."""
    pool = ThreadPoolExecutor(max_workers=len(targets), thread_name_prefix="probe")
    futures = {t.id: pool.submit(_probe_server, t) for t in targets}
    wait(futures.values(), timeout=PROBE_TIMEOUT_SECONDS)

    results: dict[str, ServerProbe] = {}
    for t in targets:
        fut = futures[t.id]
        if fut.done():
            results[t.id] = fut.result()
        else:
            results[t.id] = ServerProbe(
                t.id, False, error=f"timed out after {PROBE_TIMEOUT_SECONDS}s"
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
    hosts = [probes[h] for h in (app.allowed_hosts or []) if h in probes]
    reachable = [p for p in hosts if p.reachable]

    matched = [
        (p.server_id, c) for p in reachable for c in p.containers if _belongs_to(app, c)
    ]

    if not matched:
        # If we couldn't look everywhere, absence proves nothing.
        return (
            "unknown" if len(reachable) < len(hosts) or not hosts else "not_found"
        ), None

    running = [m for m in matched if m[1].state == "running"]
    seen_on = (running or matched)[0][0]

    if len(running) == len(matched):
        return "running", seen_on
    if running:
        return "degraded", seen_on
    return "stopped", seen_on


def probe_infrastructure() -> dict:
    """
    Connect to every enabled server, then update Server + Application status.
    Blocking (SSH) - call it from a thread / background task, not the event loop.
    Never raises for an unreachable host; that's just a status.
    """
    with SessionLocal() as db:
        servers = db.query(Server).filter(Server.enabled.is_(True)).all()
        if not servers:
            log.warning("No enabled servers in the registry - nothing to probe")
            return {"servers": {}, "applications": {}}

        probes = _probe_all(
            [_Target(s.id, s.address, s.ssh_user, s.connector_type) for s in servers]
        )
        now = datetime.now(timezone.utc)

        # --- servers ---
        for s in servers:
            p = probes[s.id]
            s.status = "healthy" if p.reachable else "unreachable"
            if p.reachable:
                s.last_seen_at = now
                log.info(
                    "  server %-8s healthy      (%d containers)",
                    s.id,
                    len(p.containers),
                )
            else:
                log.warning("  server %-8s UNREACHABLE  (%s)", s.id, p.error)

        # --- pick up Compose projects that aren't in the registry yet ---
        for s in servers:
            p = probes[s.id]
            if p.reachable:
                register_discovered_projects(db, s.id, p.containers)

        # --- applications ---
        app_status: dict[str, str] = {}
        for app in db.query(Application).all():
            status, seen_on = _app_status(app, probes)
            app.status = status
            app.last_checked_at = now
            if seen_on:
                app.last_seen_host = seen_on
            app_status[app.id] = status
            log.info(
                "  app    %-22s %-10s %s",
                app.id,
                status,
                f"on {seen_on}" if seen_on else "",
            )

        db.commit()

        return {
            "servers": {s.id: s.status for s in servers},
            "applications": app_status,
        }


def run_startup_seed() -> dict:
    """Seed the registry, then probe. Handy for scripts and the CLI entry point."""
    seed_registry()
    return probe_infrastructure()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
    report = run_startup_seed()
    print(report)
