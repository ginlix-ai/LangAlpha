"""A reported address the pairing will not dial, by a rule the change to the
address check added, is a ``[guard:ssh.address]`` line."""

from __future__ import annotations

import logging

import pytest

from harness.config.core import SSHConfig
from src.server.models.computer import ComputerSSHPairingReport
from src.server.services.ssh_pairing import dial
from tests.unit.server.services.ssh_pairing_fakes import _KEY


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _lines(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING
        and r.getMessage().startswith("[guard:ssh.address]")
    ]


def _candidates(addresses: str, settings: SSHConfig) -> list[dial.Candidate]:
    machine = dial.parse_report(
        ComputerSSHPairingReport(user="dev", host_keys=_KEY, addresses=addresses),
        [],
    )
    return dial.candidates(machine, settings=settings, tunnel_id=None)


@pytest.mark.parametrize(
    ("address", "settings", "says"),
    [
        ("100.100.100.200", SSHConfig(allow_private_addresses=True), "metadata"),
        ("fec0::1", SSHConfig(), "allow_private_addresses"),
    ],
    ids=["metadata", "site-local"],
)
def test_a_reported_address_refused_by_the_rule_is_logged(
    caplog, address, settings, says
):
    with caplog.at_level(logging.WARNING):
        assert _candidates(address, settings) == []

    [line] = _lines(caplog)
    assert address in line and says in line


@pytest.mark.parametrize(
    "address", ["192.168.1.5", "fe80::1", "0.0.0.0"], ids=["lan", "link-local", "any"]
)
def test_addresses_dropped_as_before_log_nothing(caplog, address):
    """A machine on a home network reports these every time."""
    with caplog.at_level(logging.WARNING):
        assert _candidates(address, SSHConfig()) == []

    assert _lines(caplog) == []
