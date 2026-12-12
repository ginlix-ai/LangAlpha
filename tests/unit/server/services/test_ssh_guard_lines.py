"""The SSH refusals an operator finds in the log by their ``[guard:`` prefix."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers.ssh_errors import SSHConnectError


def _guard_lines(caplog, name: str) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and r.getMessage().startswith(f"[guard:{name}]")
    ]


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.mark.asyncio
async def test_a_key_line_refused_by_an_older_sshd_is_logged(monkeypatch, caplog):
    import asyncssh

    from src.server.services import ssh_computers

    monkeypatch.setattr(
        ssh_computers.ssh_provider,
        "probe_ssh_target",
        AsyncMock(
            side_effect=SSHConnectError(
                "auth_failed", "refused", server_version="SSH-2.0-OpenSSH_6.6.1p1"
            )
        ),
    )
    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384", comment="langalpha")

    with caplog.at_level(logging.WARNING), pytest.raises(SSHConnectError) as caught:
        await ssh_computers.probe(
            key.export_private_key().decode(),
            settings=SSHConfig(),
            host="nas.example",
            port=22,
            username="admin",
        )

    assert caught.value.code == "key_line_refused"
    [line] = _guard_lines(caplog, "ssh.key_line_refused")
    assert "nas.example" in line.getMessage()
    assert "OpenSSH_6.6.1p1" in line.getMessage()


@pytest.mark.asyncio
async def test_a_current_sshd_refusing_the_key_writes_no_key_line_guard(monkeypatch, caplog):
    import asyncssh

    from src.server.services import ssh_computers

    monkeypatch.setattr(
        ssh_computers.ssh_provider,
        "probe_ssh_target",
        AsyncMock(
            side_effect=SSHConnectError(
                "auth_failed", "refused", server_version="SSH-2.0-OpenSSH_9.6p1"
            )
        ),
    )
    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384", comment="langalpha")

    with caplog.at_level(logging.WARNING), pytest.raises(SSHConnectError):
        await ssh_computers.probe(
            key.export_private_key().decode(),
            settings=SSHConfig(),
            host="nas.example",
            port=22,
            username="admin",
        )

    assert _guard_lines(caplog, "ssh.key_line_refused") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["auth_failed", "key_type_refused", "host_key_mismatch"])
async def test_a_tunnel_whose_machine_refuses_the_login_is_logged(monkeypatch, caplog, code):
    from src.server.services import ssh_tunnel_sweep as sweep

    monkeypatch.setattr(sweep.db, "begin_take_off", AsyncMock(return_value=True))
    monkeypatch.setattr(sweep.db, "get_tunnel", AsyncMock(return_value={"tunnel_id": "t1"}))
    monkeypatch.setattr(
        sweep, "uninstall_tunnel", AsyncMock(side_effect=SSHConnectError(code, "refused"))
    )

    with caplog.at_level(logging.WARNING):
        outcome = await sweep.take_tunnel_off(
            "t1",
            key_owner="u1",
            login=sweep.TunnelLogin(host="m", port=22, username="me", host_key="k"),
            paired_at=datetime.now(timezone.utc),
            settings=SSHConfig(),
        )

    assert outcome is sweep.TakeOff.REFUSED
    [line] = _guard_lines(caplog, "ssh.tunnel_login_refused")
    assert "t1" in line.getMessage() and code in line.getMessage()


@pytest.mark.asyncio
async def test_a_tunnel_whose_machine_is_away_writes_no_guard_line(monkeypatch, caplog):
    from src.server.services import ssh_tunnel_sweep as sweep

    monkeypatch.setattr(sweep.db, "begin_take_off", AsyncMock(return_value=True))
    monkeypatch.setattr(sweep.db, "get_tunnel", AsyncMock(return_value={"tunnel_id": "t1"}))
    monkeypatch.setattr(
        sweep,
        "uninstall_tunnel",
        AsyncMock(side_effect=SSHConnectError("unreachable", "away")),
    )

    with caplog.at_level(logging.WARNING):
        outcome = await sweep.take_tunnel_off(
            "t1",
            key_owner="u1",
            login=sweep.TunnelLogin(host="m", port=22, username="me", host_key="k"),
            paired_at=datetime.now(timezone.utc),
            settings=SSHConfig(),
        )

    assert outcome is sweep.TakeOff.AWAY
    assert _guard_lines(caplog, "ssh.tunnel_login_refused") == []
