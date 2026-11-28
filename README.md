# DevBox

DevBox is a backend/API for a single-user home lab. It has no client UI.
Keep access on a trusted Tailscale network and use HTTPS through `tailscale serve`
or Caddy. Do not expose the API directly to an untrusted network:
container logs and server metadata may be sensitive.

## API and credentials

All API resources are versioned under `/api/v1`; `/healthz`, `/docs`, and
`/openapi.json` are the unversioned health and contract endpoints. `/docs` is
the interactive API reference. `openapi.json` is committed and CI verifies it.
Responses use typed Pydantic models. Errors share the shape
`{"error":{"code":"...","message":"...","details":{}}}`.

API tokens are named records stored in PostgreSQL with only a SHA-256 hash.
Scopes are `read`, `act`, and `deploy`; `act` and `deploy` imply read access.
Create one with:

```sh
uv run python -m src.cli tokens create --name pixel-phone --scopes read,act
```

The CLI displays the raw token once in an interactive terminal and refuses to
create a token when output is redirected. Keep it in a secret manager; never
put it in a URL, source file, or logs. Revoke a token with
`uv run python -m src.cli tokens revoke --name pixel-phone`; `tokens list`
shows token metadata only. API audit actors are token names, not request-body
values. Mutating requests are limited to 10/minute per token and API process.

Set `DEVBOX_CORS_ORIGINS` to a comma-separated exact-origin allowlist to
support a browser client. Wildcard origins are not supported. CORS does not
replace authentication or network controls. For local API access, bind to
loopback as shown below; Docker Compose also publishes only on loopback.

## Setup and run

Use a dedicated PostgreSQL database and set `DATABASE_URL` in the environment
or an untracked `.env` file. Apply migrations before bootstrapping the first
token:

```sh
uv sync --locked
uv run alembic upgrade head
uv run python -m src.cli tokens create --name local-client --scopes read,act
uv run uvicorn src.main:app --host 127.0.0.1 --port 8085
```

For local endpoint testing, start the API bound to loopback with
`DEVBOX_ENABLE_API_EXPLORER=1` and open `http://127.0.0.1:8085/__dev`.
The minimal API Explorer keeps the bearer token in tab memory only, restricts
requests to the same origin, and requires explicit confirmation before
mutations. The endpoint is disabled by default and rejects non-loopback Host
headers; do not enable it in a deployed environment.

Docker Compose builds from this repository and binds `127.0.0.1:8085`. Set
`DATABASE_URL` to a database reachable from the API container, then run
`docker compose up --build`. It does not mount a Docker socket or SSH keys.
Use a trusted Docker network; `local_socket` requires explicitly provisioning
the socket inside a trusted runtime.

The available Docker connectors are `local_socket`, `ssh`, and plain `http` for a
least-privilege Docker socket proxy. Plain HTTP must remain on a trusted
Tailscale-only network; do not expose its endpoint publicly. SSH identity
and known hosts must be configured for the runtime user. `ssh_key_path` is
unsupported and fails closed.

Startup seeds the bundled registry by default; schema changes are managed only
by Alembic. It also starts the infrastructure probe in a background thread; set
`DEVBOX_SKIP_STARTUP_PROBE=1` to disable probes, or
`DEVBOX_SKIP_STARTUP_SEED=1` to disable registry seeding.
`DEVBOX_PROBE_INTERVAL_SECONDS` controls the periodic refresh interval
(10–86400 seconds, default 60).
The PostgreSQL-backed job worker starts by default. Set
`DEVBOX_DISABLE_JOB_WORKER=1` to leave queued jobs for a separately managed
worker process or maintenance window; do not use this for host actions unless
another worker is running.
Review the environment-specific `src/services/registry/registry.yaml` before
starting against a database; seeding writes to it and probing reaches
configured Docker hosts.

For offline client development, run `DEVBOX_DEMO=1 uv run uvicorn src.main:app
--host 127.0.0.1 --port 8085`. Demo mode uses no database, Docker host, or
external network. Use `devbox-demo-read` for reads and `devbox-demo-act` for
simulated restarts/refreshes; `devbox-demo-deploy` also grants the simulated
deploy scope. These fixed demo credentials are not valid in normal mode. Demo
mode includes deterministic servers, applications, containers, logs, jobs,
deployment history, simulated rollback, overview data, and a finite resumable
event feed. No notification provider is configured.

## Deployments and node agents

Read endpoints and bounded, redacted logs require a `read`-capable token.
Container restart requires `act`, refuses protected containers and read-only
Docker connectors, and returns a durable, idempotent job. The worker rechecks
those protections immediately before restart, records progress, and retries
transient failures up to three times. Event history, overview, demo mode, and
ticket-gated log streaming are also available.

Deployments require a pre-provisioned app with `management_mode: full_deploy`,
a repository, branch, route, health-check URL, and an explicit
`allowed_hosts` list. Set `source: ci` for apps eligible for CI webhook
deployments; registry-pinned apps remain protected from webhook changes. Never
allow deployments for protected infrastructure. Central API configuration:

```sh
DEVBOX_AGENT_ENDPOINTS='{"node-1":"https://node-1.tailnet:8090"}'
DEVBOX_AGENT_SECRETS='{"node-1":"a-unique-secret-of-at-least-32-bytes"}'
DEVBOX_CI_WEBHOOK_SECRET='another-secret-of-at-least-32-bytes'
```

On each target node, provision Git, Docker Compose, a restricted deploy user,
and a private jailed deployment root. Configure `DEVBOX_AGENT_SERVER_ID`,
`DEVBOX_AGENT_SECRET` (unique, at least 32 bytes),
`DEVBOX_AGENT_ALLOWED_GIT_HOSTS` (comma-separated exact hosts),
`DEVBOX_AGENT_DEPLOY_ROOT`, and optionally `DEVBOX_AGENT_BIND_HOST` and
`DEVBOX_AGENT_PORT`. Run the narrow agent with
`uv run python -m src.agent`; it binds only to loopback or a Tailscale IP.
Use HTTPS between API and agent, and firewall the agent to the API host.
Agent Git/Compose output is suppressed; secrets and environment files are not
returned. The checkout uses full commit hashes, validated relative Compose
paths, a per-app lock, configured-host health checks, and rollback to the last
healthy commit if deployment fails. `dry_run: true` validates and records a
deployment without executing host changes.

The CI webhook uses `X-DevBox-Timestamp`, `X-DevBox-Signature`, and
`Idempotency-Key`. The signature is lowercase HMAC-SHA256 hex over
`timestamp + "." + idempotency_key + "." + raw_request_body`; timestamps must
be within five minutes. See `API.md` for a signed request example.

Migrations are upgrade-only to avoid destructive rollback of persisted data.
Apply `uv run alembic upgrade head` before deploying new code. Pydantic
Settings reads `.env` and validates configuration values; environment variable
names use the `DEVBOX_` prefix, except `DATABASE_URL`.

## Tests and checks

Tests require a disposable PostgreSQL database, not SQLite or production.
This command starts a temporary, loopback-only PostgreSQL container and stops
it on exit:

```sh
pg=$(docker run -d --rm -p 127.0.0.1::5432 -e POSTGRES_USER=devbox_test -e POSTGRES_PASSWORD=devbox_test_only -e POSTGRES_DB=devbox_test postgres:16-alpine)
trap 'docker stop "$pg" >/dev/null' EXIT
until docker exec "$pg" pg_isready -U devbox_test -d devbox_test >/dev/null; do sleep 1; done
port=$(docker port "$pg" 5432/tcp | cut -d: -f2)
export TEST_DATABASE_URL="postgresql+psycopg2://devbox_test:devbox_test_only@127.0.0.1:${port}/devbox_test"
uv sync --locked
uv run --locked alembic upgrade head
uv run --locked alembic check
uv run --locked python -m pytest -q
uv run --locked python -m src.openapi --check
docker stop "$pg"
trap - EXIT
```
