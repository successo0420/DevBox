import ipaddress

import uvicorn

from src.config import get_settings

TAILSCALE_IPV4 = ipaddress.ip_network("100.64.0.0/10")
TAILSCALE_IPV6 = ipaddress.ip_network("fd7a:115c:a1e0::/48")


def _bind_address() -> str:
    value = get_settings().agent_bind_host
    try:
        address = ipaddress.ip_address(value)
    except ValueError:
        raise SystemExit("DEVBOX_AGENT_BIND_HOST must be an IP address") from None
    if not (
        address.is_loopback
        or address in TAILSCALE_IPV4
        or address in TAILSCALE_IPV6
    ):
        raise SystemExit("Node agent must bind to loopback or a Tailscale address")
    return str(address)


def main() -> None:
    port = get_settings().agent_port
    uvicorn.run(
        "src.agent.api:app",
        host=_bind_address(),
        port=port,
        access_log=False,
    )


if __name__ == "__main__":
    main()
