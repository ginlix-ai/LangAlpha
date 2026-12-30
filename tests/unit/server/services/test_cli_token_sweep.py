"""The CLI token sweep passes over a machine of the user's own it cannot
reach, by the market-data sweep's rules: one whose tunnel is not live is never
claimed, and one it failed to connect to is held off the claim for a while,
rather than dialed every pass on every worker."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import SandboxHostUnavailableError
from src.server.database import computer_cli_tokens as db
from src.server.database.ssh_tunnels import computer_tunnel_not_live_sql
from src.server.services import cli_token_sweep, data_token_sweep
from src.server.services.cli_token_sweep import CliTokenSweeper


def _row(computer_id: str) -> dict:
    return {
        "computer_id": computer_id,
        "user_id": "user-1",
        "provider_ref": "sandbox-1",
        "kind": "ssh",
        "provider_config": {"tunnel": "tun-1"},
        "root_dir": "~/langalpha",
        "is_always_on": False,
        "last_activity_at": None,
    }


def _unreachable(code: str = "not_connected") -> Exception:
    try:
        raise SSHConnectError(code, f"{code}.")
    except SSHConnectError as e:
        try:
            raise SandboxHostUnavailableError("sandbox-1", str(e)) from e
        except SandboxHostUnavailableError as wrapped:
            return wrapped


def _capture(executed: list[str]):
    cur = MagicMock(fetchall=AsyncMock(return_value=[]))
    cur.rowcount = 1
    cur.execute = AsyncMock(side_effect=lambda sql, params=None: executed.append(sql) or cur)

    @asynccontextmanager
    async def cursor(**_kwargs):
        yield cur

    @asynccontextmanager
    async def connection():
        conn = MagicMock(cursor=cursor)
        conn.execute = cur.execute
        yield conn

    return connection


@pytest.mark.asyncio
async def test_the_claim_leaves_out_a_machine_whose_tunnel_is_not_live():
    executed: list[str] = []
    with patch.object(db, "get_db_connection", _capture(executed)):
        await db.claim_due(
            refresh_below=timedelta(minutes=30),
            retry_after=timedelta(minutes=5),
            settling=timedelta(minutes=2),
            limit=5,
        )

    due = executed[0][: executed[0].index("ORDER BY")]
    assert "FROM computer_cli_tokens t" in due
    assert f"AND NOT {computer_tunnel_not_live_sql('t.computer_id::text')}" in due


@pytest.mark.asyncio
async def test_a_hold_off_stamps_the_try_ahead_so_the_claim_window_ends_then():
    executed: list[str] = []
    with patch.object(db, "get_db_connection", _capture(executed)):
        await db.hold_off("c-1", due_in=timedelta(minutes=30), retry_after=timedelta(minutes=5))

    # Only a lapsed token: one still valid may have failed once, and a hold
    # past the refresh window would let it run out under a live command.
    assert executed == [
        "UPDATE computer_cli_tokens SET attempted_at = NOW() + %s - %s"
        " WHERE computer_id = %s AND expires_at <= NOW()"
    ]


@pytest.mark.asyncio
async def test_a_machine_the_pass_could_not_connect_to_is_held_off(caplog):
    sweeper = CliTokenSweeper()
    sweep_one = AsyncMock(side_effect=[_unreachable(), RuntimeError("x"), True])
    hold_off = AsyncMock()

    with (
        patch.object(
            db, "claim_due", AsyncMock(return_value=[_row("dark"), _row("failing"), _row("ok")])
        ),
        patch.object(db, "hold_off", hold_off),
        patch.object(sweeper, "_prune_calls", AsyncMock()),
        patch.object(sweeper, "_sweep_one", sweep_one),
        caplog.at_level("WARNING"),
    ):
        assert await sweeper.sweep_once() == 1

    hold_off.assert_awaited_once_with(
        "dark",
        due_in=data_token_sweep.UNREACHABLE_RETRY_AFTER,
        retry_after=cli_token_sweep.RETRY_AFTER,
    )
    assert "computer dark not swept (SandboxHostUnavailableError); its machine" in caplog.text
    assert "computer failing not swept (RuntimeError);" not in caplog.text


@pytest.mark.asyncio
async def test_the_tunnel_gateways_own_outage_is_not_held_off():
    """It recovers as the service does, and every machine behind it with it."""
    sweeper = CliTokenSweeper()
    hold_off = AsyncMock()

    with (
        patch.object(db, "claim_due", AsyncMock(return_value=[_row("c-1")])),
        patch.object(db, "hold_off", hold_off),
        patch.object(sweeper, "_prune_calls", AsyncMock()),
        patch.object(
            sweeper, "_sweep_one", AsyncMock(side_effect=_unreachable("gateway_unreachable"))
        ),
    ):
        assert await sweeper.sweep_once() == 0

    hold_off.assert_not_awaited()
