"""A dial through the tunnel gateway whose connection to it closes under it."""

from __future__ import annotations

from types import SimpleNamespace

import asyncssh
import pytest

from harness.core.sandbox.providers import _ssh_connect
from harness.core.sandbox.providers._ssh_connect import SSHTarget
from harness.core.sandbox.providers.ssh_errors import SSHConnectError

_TARGET = SSHTarget(host="mac", port=22, username="alex", host_key=None, key_owner="u1", tunnel="t1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("closed", "dials", "code"),
    [(True, 2, "gateway_unreachable"), (False, 1, "refused")],
    ids=["the-gateway-closed", "the-machine-refused"],
)
async def test_only_a_gateway_still_connected_speaks_for_the_machine(monkeypatch, closed, dials, code):
    """asyncssh answers a channel asked of a connection that closed as it
    answers one the machine refused. A gateway that restarts can close the
    second connection too, which a caller waiting for the machine must be
    able to dial again."""
    opened: list[SimpleNamespace] = []

    async def connection():
        opened.append(SimpleNamespace(is_closed=lambda: closed))
        return opened[-1]

    async def connect(*args, **kwargs):
        raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "SSH connection closed")

    dropped: list[SimpleNamespace] = []
    monkeypatch.setattr(_ssh_connect, "_gateway", lambda: SimpleNamespace(connection=connection, drop=dropped.append))
    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    with pytest.raises(SSHConnectError) as failed:
        await _ssh_connect._through_gateway(_TARGET, {"client_keys": [None]})
    assert (failed.value.code, len(opened)) == (code, dials)
    assert dropped == (opened if closed else [])
