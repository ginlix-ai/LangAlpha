"""A part settles names of a trusted computer's env: its value is the one
sent, and a name it leaves unset is not sent from a server's own env either."""

from unittest.mock import patch

import pytest

from harness.agent.parts import AgentPart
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


def _env(*, trusted=True):
    from harness.core.sandbox.sandbox import Sandbox

    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(
            servers=[
                MCPServerConfig(
                    name="probe",
                    source="builtin",
                    transport="stdio",
                    env={"CONTACT": "from the server", "REGION": "eu"},
                )
            ]
        ),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=fake_provider("ssh", trusted_host=trusted),
    ):
        return Sandbox(config=config)._build_sandbox_env_vars({})


@pytest.fixture(autouse=True)
def _oss(monkeypatch):
    monkeypatch.setattr("src.config.env.HOST_MODE", "oss")


def _part(name="probe", **settled):
    return AgentPart(name=name, sandbox_env=lambda: settled)


def test_a_parts_value_is_sent_in_place_of_a_servers_own(installing):
    installing((_part(CONTACT="from the part"),))

    env = _env()

    assert env["CONTACT"] == "from the part"
    assert env["REGION"] == "eu"


def test_a_name_a_part_leaves_unset_is_not_sent_from_a_servers_env(installing):
    installing((_part(CONTACT=None),))

    env = _env()

    assert "CONTACT" not in env
    assert env["REGION"] == "eu"


def test_with_no_part_a_servers_entry_is_sent_as_it_is(installing):
    installing(())

    assert _env()["CONTACT"] == "from the server"


def test_an_untrusted_machine_gets_nothing_a_part_settles(installing):
    installing((_part(CONTACT="from the part"),))

    env = _env(trusted=False)

    assert "CONTACT" not in env
    assert "from the part" not in env.values()


def test_a_name_two_parts_settle_is_refused_at_install(installing):
    with pytest.raises(ValueError, match="sandbox env name 'CONTACT'"):
        installing((_part(CONTACT="one"), _part("other", CONTACT=None)))
