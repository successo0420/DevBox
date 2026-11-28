import pytest

from src.services.deployments.agent import (
    DeploymentAgentConfigurationError,
    _validate_agent_endpoint,
)


@pytest.mark.parametrize(
    "endpoint",
    ["https://agent.example.test", "http://127.0.0.1:8090", "http://localhost:8090"],
)
def test_agent_endpoint_allows_https_and_loopback_http(endpoint):
    _validate_agent_endpoint(endpoint)


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://agent.example.test:8090",
        "https://user:password@agent.example.test",
        "https://agent.example.test/deploy",
        "https://agent.example.test?token=secret",
    ],
)
def test_agent_endpoint_rejects_unsafe_urls(endpoint):
    with pytest.raises(DeploymentAgentConfigurationError):
        _validate_agent_endpoint(endpoint)
