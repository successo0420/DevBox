from ipaddress import ip_address
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from src.config import get_settings

router = APIRouter(include_in_schema=False)
ASSET_DIR = Path(__file__).parent / "static"


def _require_local_explorer(request: Request) -> None:
    if not get_settings().enable_api_explorer:
        raise HTTPException(status_code=404, detail="Not found")

    host = request.headers.get("host", "")
    peer = request.client.host if request.client else ""
    try:
        hostname = urlsplit(f"//{host}").hostname
        is_local_host = hostname == "localhost" or (
            hostname is not None and ip_address(hostname).is_loopback
        )
        is_local_peer = ip_address(peer).is_loopback
    except ValueError:
        is_local_host = False
        is_local_peer = False
    if not is_local_host or not is_local_peer:
        raise HTTPException(status_code=404, detail="Not found")


def _asset(name: str) -> FileResponse:
    return FileResponse(
        ASSET_DIR / name,
        headers={
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "Content-Security-Policy": (
                "default-src 'none'; script-src 'self'; style-src 'self'; "
                "connect-src 'self'; img-src 'self' data:; base-uri 'none'; "
                "form-action 'none'; frame-ancestors 'none'"
            ),
        },
    )


@router.get("/__dev", include_in_schema=False)
def api_explorer(request: Request):
    _require_local_explorer(request)
    return _asset("index.html")


@router.get("/__dev/{asset_name}", include_in_schema=False)
def api_explorer_asset(asset_name: str, request: Request):
    _require_local_explorer(request)
    if asset_name not in {"app.js", "style.css"}:
        raise HTTPException(status_code=404, detail="Not found")
    return _asset(asset_name)
