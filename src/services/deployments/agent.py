import hashlib
import hmac
import ipaddress
import json
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit

from pydantic import ValidationError

from src.agent.schemas import AgentDeploymentRequest, AgentDeploymentResponse
from src.config import get_settings


class DeploymentAgentError(Exception):
    pass


class DeploymentAgentConfigurationError(DeploymentAgentError):
    pass


class DeploymentAgentUnavailable(DeploymentAgentError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _is_loopback_host(hostname: str | None) -> bool:
    if hostname is None:
        return False
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return hostname == "localhost"


def _validate_agent_endpoint(endpoint: str) -> None:
    parsed = urlsplit(endpoint)
    if (
        not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise DeploymentAgentConfigurationError(
            "Deployment agent endpoint must use HTTPS"
        )
    if parsed.scheme == "https":
        return
    if parsed.scheme == "http" and _is_loopback_host(parsed.hostname):
        return
    raise DeploymentAgentConfigurationError(
        "Deployment agent endpoint must use HTTPS"
    )


def _configured_endpoint(server_id: str) -> str:
    value = get_settings().agent_endpoints
    try:
        endpoints = json.loads(value)
    except json.JSONDecodeError:
        raise DeploymentAgentConfigurationError("Deployment agent configuration is invalid") from None
    endpoint = endpoints.get(server_id) if isinstance(endpoints, dict) else None
    if not isinstance(endpoint, str):
        raise DeploymentAgentConfigurationError("No deployment agent is configured for the target server")
    _validate_agent_endpoint(endpoint)
    return endpoint.rstrip("/")


def _configured_secret(server_id: str) -> str:
    value = get_settings().agent_secrets
    try:
        secrets = json.loads(value)
    except json.JSONDecodeError:
        raise DeploymentAgentConfigurationError("Deployment agent secrets are invalid") from None
    secret = secrets.get(server_id) if isinstance(secrets, dict) else None
    if not isinstance(secret, str) or len(secret.encode()) < 32:
        raise DeploymentAgentConfigurationError("No valid deployment agent secret is configured for the target server")
    return secret


def agent_is_configured(server_id: str) -> bool:
    try:
        _configured_endpoint(server_id)
        _configured_secret(server_id)
    except DeploymentAgentConfigurationError:
        return False
    return True


def _read_response(response) -> AgentDeploymentResponse:
    try:
        data = response.read(16_384)
        return AgentDeploymentResponse.model_validate_json(data)
    except (OSError, ValidationError, ValueError):
        raise DeploymentAgentError("Deployment agent returned an invalid response") from None


def deploy_to_agent(
    server_id: str, payload: AgentDeploymentRequest
) -> AgentDeploymentResponse:
    endpoint = _configured_endpoint(server_id)
    secret = _configured_secret(server_id)
    body = json.dumps(
        payload.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    timestamp = str(int(time.time()))
    message = timestamp.encode() + b"." + body
    signature = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
    request = urllib.request.Request(
        f"{endpoint}/v1/deployments",
        data=body,
        headers={
            "Content-Type": "application/json",
            "X-DevBox-Timestamp": timestamp,
            "X-DevBox-Signature": signature,
        },
        method="POST",
    )
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _NoRedirect(),
    )
    try:
        with opener.open(request, timeout=900) as response:
            return _read_response(response)
    except urllib.error.HTTPError:
        raise DeploymentAgentError("Deployment agent rejected the deployment request") from None
    except (urllib.error.URLError, TimeoutError, OSError):
        raise DeploymentAgentUnavailable("Deployment agent is unreachable") from None
