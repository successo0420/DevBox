import logging
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timezone
from urllib.parse import urlsplit

from src.config import HEALTH_REQUEST_TIMEOUT_SECONDS
from src.database.database import SessionLocal
from src.database.models.entities import Application, Server, SystemEvent

log = logging.getLogger(__name__)
HEALTH_MAX_WORKERS = 8
HEALTH_CHECK_TOTAL_SECONDS = 10


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _validate_target(url: str, app: Application, servers: dict[str, Server]) -> None:
    parsed = urlsplit(url)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.fragment
    ):
        raise ValueError("Invalid health-check URL")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Invalid health-check port") from exc
    if port is not None and not 1 <= port <= 65535:
        raise ValueError("Invalid health-check port")

    hostname = parsed.hostname.lower().rstrip(".")
    allowed = {
        server.address.lower().rstrip(".")
        for server_id in (app.allowed_hosts or [])
        if (server := servers.get(server_id)) is not None
    }
    if app.hostname_route:
        allowed.add(app.hostname_route.lower().rstrip("."))
    if hostname not in allowed:
        raise ValueError("Health-check host is not an allowed application host")


def _request_health(url: str, app: Application, servers: dict[str, Server]):
    try:
        _validate_target(url, app, servers)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirect(),
        )
        request = urllib.request.Request(
            url,
            headers={"Accept": "text/plain, application/json"},
            method="GET",
        )
        try:
            response = opener.open(request, timeout=HEALTH_REQUEST_TIMEOUT_SECONDS)
        except urllib.error.HTTPError as error:
            return ("healthy" if 200 <= error.code < 300 else "unhealthy"), error.code
        with response:
            code = int(response.status)
            return ("healthy" if 200 <= code < 300 else "unhealthy"), code
    except (OSError, ValueError, urllib.error.URLError):
        return "unhealthy", None


def probe_health_checks() -> dict[str, str]:
    with SessionLocal() as db:
        applications = (
            db.query(Application)
            .filter(Application.health_check_url.is_not(None))
            .order_by(Application.id)
            .all()
        )
        servers = {server.id: server for server in db.query(Server).all()}
        if not applications:
            return {}

        pool = ThreadPoolExecutor(
            max_workers=min(HEALTH_MAX_WORKERS, len(applications)),
            thread_name_prefix="health-check",
        )
        futures = {
            pool.submit(_request_health, app.health_check_url, app, servers): app.id
            for app in applications
        }
        done, pending = wait(futures, timeout=HEALTH_CHECK_TOTAL_SECONDS)
        results = {
            futures[future]: future.result()
            for future in done
        }
        for future in pending:
            future.cancel()
            results[futures[future]] = ("unhealthy", None)
        pool.shutdown(wait=False, cancel_futures=True)

        now = datetime.now(timezone.utc)
        for app in applications:
            next_status, status_code = results[app.id]
            previous_status = app.health_status
            if previous_status != next_status:
                app.health_status_since = now
                db.add(
                    SystemEvent(
                        event_type="health_changed",
                        target_type="application",
                        target_id=app.id,
                        data={
                            "previous_status": previous_status,
                            "status": next_status,
                            "status_code": status_code,
                            "server_ids": app.allowed_hosts or [],
                        },
                    )
                )
            app.health_status = next_status
            app.health_status_code = status_code
            app.health_checked_at = now
        db.commit()
        return {app.id: app.health_status for app in applications}
