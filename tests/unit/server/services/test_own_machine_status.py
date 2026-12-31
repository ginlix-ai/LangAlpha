"""Which failures take a machine of the user's own down or hold it there, and
what a read of a stopped one gets without dialing it."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.contracts.refusals import Refusal
from src.server.services import own_machine_status as own


@pytest.mark.parametrize(
    ("code", "kind", "tunneled", "stops"),
    [
        ("auth_failed", "ssh", True, True),
        ("paired_elsewhere", "ssh", False, True),
        ("refused", "ssh", True, False),
        ("unreachable", "ssh", False, True),
        ("timeout", "ssh", False, True),
        ("not_connected", "ssh", True, False),
        ("gateway_unreachable", "ssh", True, False),
        ("unreachable", "daytona", False, False),
    ],
)
def test_which_failed_dial_takes_a_running_machine_down(code, kind, tunneled, stops):
    """A refusal its owner repairs holds it stopped; a machine dialed directly
    that did not answer is away; a tunneled one is left to its connection,
    and its SSH server off or the gateway down is not the machine gone."""
    failure = own.away_failure(SSHConnectError(code, "m"), kind=kind, tunneled=tunneled)

    assert (failure is not None) == stops
    if stops:
        assert failure["code"] == code


@pytest.mark.parametrize(
    ("code", "started"),
    [
        ("not_connected", True),
        ("gateway_unreachable", True),
        ("unreachable", True),
        ("timeout", True),
        ("start_failed", True),
        ("install_failed", True),
        ("runtime_unavailable", False),
        ("auth_failed", False),
        ("host_key_mismatch", False),
        ("paired_elsewhere", False),
        ("refused", False),
        ("key_line_refused", False),
        ("folder_marked", False),
        (own.USE_REFUSED, False),
    ],
)
def test_which_failed_start_is_retried_while_connected(code, started):
    """A start its connection explains, or one that failed for a reason no
    check named, is tried again while the tunnel is live, once its backoff
    has passed; one that needs its owner would only fail again, so it waits
    for them."""
    assert (code in own.RETRIED_WHILE_CONNECTED) == started


def test_a_failure_that_is_not_the_machines_leaves_it_up():
    assert own.away_failure(RuntimeError("boom"), kind="ssh", tunneled=False) is None


def _computer(tunnel: str | None = "tun-1") -> dict:
    return {
        "computer_id": "comp-1",
        "kind": "ssh",
        "provider_config": {"tunnel": tunnel} if tunnel else {"host": "h"},
    }


def _row(code: str | None) -> dict:
    return {
        "computer_id": "comp-1",
        "kind": "ssh",
        "user_id": "u",
        "status": "stopped",
        "start_failure": {"code": code, "message": "Pair it again."} if code else None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("tunnel", ["tun-1", None], ids=["tunneled", "dialed"])
async def test_a_held_refusal_is_what_a_dial_gets_again(tunnel):
    with (
        patch.object(own, "tunnel_not_connected", AsyncMock(return_value=None)),
        patch.object(own, "get_computer", AsyncMock(return_value=_row("auth_failed"))),
    ):
        away = await own.away_error(_computer(tunnel))

    assert isinstance(away, HTTPException)
    assert (away.status_code, away.detail) == (422, "Pair it again.")


@pytest.mark.asyncio
async def test_a_tunneled_machine_not_held_and_not_down_is_dialed():
    with (
        patch.object(own, "tunnel_not_connected", AsyncMock(return_value=None)),
        patch.object(own, "get_computer", AsyncMock(return_value=_row("not_connected"))),
    ):
        assert await own.away_error(_computer()) is None


@pytest.mark.asyncio
async def test_a_use_still_refused_is_its_refusal_and_a_lifted_one_dials():
    refusal = Refusal(status_code=403, detail={"message": "No own machines."})
    refuse = AsyncMock(side_effect=refusal)
    with (
        patch.object(own, "tunnel_not_connected", AsyncMock(return_value=None)),
        patch.object(own, "get_computer", AsyncMock(return_value=_row(own.USE_REFUSED))),
        patch("src.server.services.account.refuse_machine_use", refuse),
    ):
        assert await own.away_error(_computer()) is refusal
        refuse.side_effect = None
        assert await own.away_error(_computer()) is None


def test_a_machine_stopped_for_going_away_keeps_its_commands_the_full_limit():
    """Its owner no longer stops it, so a stopped machine dialed directly
    that went away waits out the away limit, not the day a stop gets."""
    from datetime import UTC, datetime, timedelta

    from src.server.services.commands import watcher

    now = datetime.now(UTC)
    rows = [{"away_since": now - timedelta(days=2)}]
    went_away = {"status": "stopped", "start_failure": {"code": "timeout"}}
    stopped = {"status": "stopped", "start_failure": None}

    assert own.stopped_away(went_away) and not own.stopped_away(stopped)
    assert not watcher._away_too_long(rows, went_away, now, dialed=True)
    assert watcher._away_too_long(rows, stopped, now, dialed=True)
