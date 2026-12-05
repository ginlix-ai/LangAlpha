"""EDGAR_IDENTITY in a sandbox's env: the deployment's sandbox contact, or its
own when it has none, only when usable, only on a machine it trusts."""

from unittest.mock import patch

import pytest

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    MCPServerConfig,
    SandboxConfig,
    SecurityConfig,
)
from tests.unit.core.sandbox.fake_provider import fake_provider

pytestmark = pytest.mark.pack("finance")

OWN = "Jane Doe jane@doe-research.dev"
SANDBOX = "Doe Research agents@doe-research.dev"


def _sandbox(server_env=None, *, transport="http", trusted=True):
    from harness.core.sandbox.sandbox import Sandbox

    server = (
        MCPServerConfig(
            name="fundamentals", source="builtin", transport="stdio", env=server_env
        )
        if transport == "stdio"
        else MCPServerConfig(
            name="fundamentals",
            source="builtin",
            transport="http",
            url="https://data.example.test/mcp",
        )
    )
    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(servers=[server]),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=fake_provider("ssh", trusted_host=trusted),
    ):
        return Sandbox(config=config)


def _set(monkeypatch, name, value):
    if value is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, value)


@pytest.fixture(autouse=True)
def _oss(monkeypatch):
    monkeypatch.setattr("src.config.env.HOST_MODE", "oss")
    monkeypatch.delenv("EDGAR_SANDBOX_IDENTITY", raising=False)


@pytest.mark.parametrize("transport", ["http", "stdio"])
def test_the_sandbox_identity_is_sent_in_place_of_the_deployments_own(
    monkeypatch, transport
):
    monkeypatch.setenv("EDGAR_IDENTITY", OWN)
    monkeypatch.setenv("EDGAR_SANDBOX_IDENTITY", f"  {SANDBOX} ")
    # Config load has already expanded ${EDGAR_IDENTITY}, so a stdio server's
    # env carries the host's value as a literal.
    sandbox = _sandbox({"EDGAR_IDENTITY": OWN}, transport=transport)

    env = sandbox._build_sandbox_env_vars({})

    assert env["EDGAR_IDENTITY"] == SANDBOX
    assert OWN not in env.values()
    assert "EDGAR_SANDBOX_IDENTITY" not in env


@pytest.mark.parametrize("sandbox_identity", [None, "", "   "])
@pytest.mark.parametrize("transport", ["http", "stdio"])
def test_without_a_sandbox_identity_the_deployments_own_is_sent(
    monkeypatch, transport, sandbox_identity
):
    monkeypatch.setenv("EDGAR_IDENTITY", f"  {OWN} ")
    _set(monkeypatch, "EDGAR_SANDBOX_IDENTITY", sandbox_identity)
    sandbox = _sandbox({"EDGAR_IDENTITY": "${EDGAR_IDENTITY}"}, transport=transport)

    env = sandbox._build_sandbox_env_vars({})

    assert env["EDGAR_IDENTITY"] == OWN


@pytest.mark.parametrize("transport", ["http", "stdio"])
@pytest.mark.parametrize(
    "identity", [None, "", "LangAlpha research@example.com", "Jane jane@corp.test"]
)
def test_an_unset_or_placeholder_identity_is_never_injected(
    monkeypatch, transport, identity
):
    _set(monkeypatch, "EDGAR_IDENTITY", identity)
    sandbox = _sandbox({"EDGAR_IDENTITY": identity or ""}, transport=transport)

    env = sandbox._build_sandbox_env_vars({})

    assert "EDGAR_IDENTITY" not in env


@pytest.mark.parametrize("transport", ["http", "stdio"])
def test_a_placeholder_sandbox_identity_never_falls_back_to_the_deployments_own(
    monkeypatch, transport
):
    monkeypatch.setenv("EDGAR_IDENTITY", OWN)
    monkeypatch.setenv("EDGAR_SANDBOX_IDENTITY", "Agents agents@example.com")
    sandbox = _sandbox({"EDGAR_IDENTITY": OWN}, transport=transport)

    env = sandbox._build_sandbox_env_vars({})

    assert "EDGAR_IDENTITY" not in env
    assert OWN not in env.values()


def test_an_untrusted_machine_gets_no_identity(monkeypatch):
    monkeypatch.setenv("EDGAR_IDENTITY", OWN)
    monkeypatch.setenv("EDGAR_SANDBOX_IDENTITY", SANDBOX)
    sandbox = _sandbox({"EDGAR_IDENTITY": OWN}, transport="stdio", trusted=False)

    env = sandbox._build_sandbox_env_vars({})

    assert "EDGAR_IDENTITY" not in env
    assert not {OWN, SANDBOX} & set(env.values())
