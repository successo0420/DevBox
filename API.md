# DevBox API v1

The generated OpenAPI contract is available at `/openapi.json`; interactive
documentation is at `/docs`. All timestamps are ISO-8601. Lists use
`limit` (default 50, maximum 100) and `cursor`; applicable filters are
`status`, `server`, `app`, and `since`.
Responses include server-derived `severity` and per-resource `actions`.
`status_since` is populated from persisted state transitions.

## Authentication

Send a named token as an HTTP bearer credential. `act` and `deploy` scopes
include read access. Tokens are created/revoked with the server CLI and are
never accepted in query parameters.

```sh
export DEVBOX_URL=http://127.0.0.1:8085
export DEVBOX_TOKEN='paste-token-once-from-cli'
curl -H "Authorization: Bearer $DEVBOX_TOKEN" "$DEVBOX_URL/api/v1/servers?limit=20"
```

## Listing and pagination

```sh
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/applications?status=running&server=node-1&limit=20"
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/applications/email-budget-tracker"
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/servers?limit=20&cursor=node-1"
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/servers/node-1/containers?status=running&limit=20"
```

Paginated resources return `items`, `limit`, and `next_cursor`. Pass the
returned cursor unchanged to fetch the following page.

## Overview and events

```sh
curl -H "Authorization: Bearer $DEVBOX_TOKEN" "$DEVBOX_URL/api/v1/overview"
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/events?after=0&limit=50"
```

The overview includes counts, unhealthy servers/applications, active jobs and
the latest ten events. Status changes are persisted and can be caught up using
the numeric `after` event id. A periodic probe runs every 60 seconds by default;
set `DEVBOX_PROBE_INTERVAL_SECONDS` to tune it.

Browser `EventSource` cannot send bearer headers. Obtain a 60-second, single-use
ticket and use it only in the stream query:

```sh
ticket=$(curl -sS -X POST "$DEVBOX_URL/api/v1/stream-tickets" \
  -H "Authorization: Bearer $DEVBOX_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"stream_type":"events"}' | jq -r .ticket)
curl -N "$DEVBOX_URL/api/v1/events/stream?ticket=$ticket"
```

The event stream accepts `Last-Event-ID` to resume. Issue another ticket when
reconnecting; tickets are single-use and expire quickly.

Audit history is also cursor-paginated and can be filtered by result, server,
app, and timestamp:

```sh
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/audit?server=node-1&status=completed&limit=20"
```

## Restart

Restart requires an `act`-scoped token. Protected containers and read-only
Docker connectors are rejected before a job is created. Accepted requests
return a durable job (`202`), and the worker rechecks protection at execution:

```sh
curl -X POST "$DEVBOX_URL/api/v1/servers/node-1/containers/restart" \
  -H "Authorization: Bearer $DEVBOX_TOKEN" \
  -H 'Idempotency-Key: 4a5d6e5f-9f4f-4d86-b4a1-b12b40e36b17' \
  -H 'Content-Type: application/json' \
  -d '{"container_id":"my-app","reason":"Apply maintenance"}'
```

`GET /api/v1/jobs?status=queued&server=node-1&limit=20` lists jobs;
`GET /api/v1/jobs/{id}` includes ordered progress events. Reuse an
`Idempotency-Key` with the same request to receive the original job. The
worker claims jobs transactionally with PostgreSQL
`SELECT ... FOR UPDATE SKIP LOCKED`, records attempts/progress, and retries
transient failures up to three times. Restart is revalidated in the worker
against the current server and protected-container registry.

## Deployments and CI

Manual deployment requires a `deploy`-scoped token, a configured full-deploy
application, an allowed target host, and an available node agent. It returns a
durable job with HTTP 202. Reuse an `Idempotency-Key` to receive the same job.
Use the full commit hash; `dry_run` skips host execution.

```sh
curl -X POST "$DEVBOX_URL/api/v1/deployments" \
  -H "Authorization: Bearer $DEVBOX_TOKEN" \
  -H 'Idempotency-Key: 2bdad4d7-8fd1-4fdc-a9e1-9ae8201fa331' \
  -H 'Content-Type: application/json' \
  -d '{"app_id":"my-app","target_host":"node-1","commit_sha":"0123456789abcdef0123456789abcdef01234567","dry_run":true}'
curl -H "Authorization: Bearer $DEVBOX_TOKEN" \
  "$DEVBOX_URL/api/v1/deployments?app=my-app&limit=20"
```

The CI webhook is authenticated by HMAC and accepts only preconfigured
`source: ci` applications. Its request manifest, repository, branch, and host
must exactly match the registry configuration. Sign the exact serialized body:

```sh
body=$(cat <<'JSON'
{"manifest":{"app_id":"my-app","display_name":"My app","target_host":"node-1","compose_file":"compose.yaml","routing":{"hostname":"app.example.test","upstream_port":8080},"health_check":{"path":"/health","port":8443}},"repository":"https://git.example.test/org/my-app","branch":"main","commit_sha":"0123456789abcdef0123456789abcdef01234567","dry_run":true}
JSON
)
timestamp=$(date +%s)
key='ci-build-1234'
signature=$(printf '%s.%s.%s' "$timestamp" "$key" "$body" |
  openssl dgst -sha256 -hmac "$DEVBOX_CI_WEBHOOK_SECRET" -hex |
  awk '{print $NF}')
curl -X POST "$DEVBOX_URL/api/v1/webhooks/ci-deploy" \
  -H "X-DevBox-Timestamp: $timestamp" \
  -H "X-DevBox-Signature: $signature" \
  -H "Idempotency-Key: $key" \
  -H 'Content-Type: application/json' \
  --data-binary "$body"
```

Replace the example manifest fields with values matching the provisioned
`source: ci` application exactly. The manifest contains `app_id`,
`display_name`, `target_host`, `compose_file`, `routing`, and `health_check`,
plus the configured `repository`, `branch`, full `commit_sha`, and optional
`dry_run`. `health_check.port` is optional and carries the explicit HTTPS port
from the configured health-check URL; when omitted, HTTPS port 443 is used.
See the README for per-node agent deployment and network
requirements. Deploy history is listed
at `GET /api/v1/deployments`; successful deployments can be rolled back through
`POST /api/v1/deployments/{id}/rollback`.

## Errors

All API errors use one shape and stable codes:

```json
{"error":{"code":"protected_container","message":"Container is protected","details":{"container":"postgres_db"}}}
```

Log streaming requires a separate
`{"stream_type":"logs","server_id":"...","container_id":"..."}` ticket. All
stream responses redact log secrets and close Docker streams when clients
disconnect or stream limits are reached.

Set `DEVBOX_DEMO=1` for the offline fake API. Its fixed credentials are
`devbox-demo-read`, `devbox-demo-act`, and `devbox-demo-deploy`; these are only
accepted in demo mode and do not authenticate against a real database.
