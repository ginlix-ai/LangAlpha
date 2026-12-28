"""How a dial through the tunnel gateway that failed reads to the machine's owner.

The gateway gives the reason; the worker turns it into a connect code and a
sentence. A tunnel a newer pairing superseded is a machine that moved, which
waiting will not bring back, so it reads as answered, unlike one that is away.
"""

from datetime import datetime, timedelta, timezone

import asyncssh
import pytest

from harness.core.sandbox.providers._ssh_connect import (
    SSHTarget,
    _tunnel_error,
    not_connected_error,
)
from harness.core.sandbox.providers.ssh_errors import (
    GATEWAY_NOT_CONNECTED,
    GATEWAY_PAIRED_ELSEWHERE,
    GATEWAY_STARTING,
    TunnelAway,
    TunnelAwayReason,
    not_connected_reason,
)

_TARGET = SSHTarget(host="mac", port=22, username="alex", host_key=None, key_owner="u1")


@pytest.mark.parametrize(
    ("reason", "code", "answered", "says"),
    [
        (
            GATEWAY_PAIRED_ELSEWHERE,
            "paired_elsewhere",
            True,
            "mac is now connected to another LangAlpha account or server. "
            "Reconnect it to use it here.",
        ),
        (
            GATEWAY_NOT_CONNECTED,
            "not_connected",
            False,
            "mac is not connected. It connects by itself whenever it is on and "
            "online, so check that it is awake and has internet.",
        ),
        (
            GATEWAY_STARTING,
            "gateway_unreachable",
            False,
            "The tunnel that machines connect through is not answering right "
            "now. Try again in a moment.",
        ),
        (
            "Connection refused",
            "refused",
            True,
            "mac is connected, but its SSH server did not take the connection "
            "(Connection refused). On a Mac, check that Remote Login is on in "
            "System Settings, General, Sharing.",
        ),
    ],
)
def test_the_gateways_reason_picks_the_code_and_the_words(reason, code, answered, says):
    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, reason)
    )

    assert exc.code == code
    assert exc.answered is answered
    assert exc.for_owner == says


def test_a_machine_whose_own_end_refused_is_not_away():
    """Its tunnel is up and it answered, so its owner fixes it: an automation
    run on it fails and strikes rather than waiting for it to wake."""
    from harness.core.sandbox.unreachable import unreachable_code

    exc = _tunnel_error(
        _TARGET,
        asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "Connection refused"),
    )

    assert not exc.machine_silent
    assert unreachable_code(exc) is None


def test_a_machine_that_answers_clears_the_silence_an_earlier_call_left():
    """A tool call whose first sandbox call found the machine silent and whose
    next found it answering and refusing ended on the earlier silence, so the
    turn stopped as though the machine were gone. Its answer clears it."""
    from harness.core.sandbox.providers.ssh_errors import SSHConnectError
    from harness.core.sandbox.unreachable import note_call, watch_unreachable

    sandbox = object()
    with watch_unreachable(sandbox) as watch:
        note_call(sandbox, SSHConnectError("not_connected", "asleep"))
        assert watch.failure is not None
        note_call(sandbox, SSHConnectError("auth_failed", "refused"))
        assert watch.failure is None
        note_call(sandbox, RuntimeError("a command failed"))
        assert watch.failure is None


_SINCE = datetime(2026, 12, 8, 14, 2, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("reason", "says"),
    [
        ("asleep", "mac has been asleep since 14:02 UTC on Dec 8. It reconnects when it wakes."),
        ("shut_down", "mac shut down at 14:02 UTC on Dec 8. It reconnects when it starts again."),
        (
            "stopped",
            "mac went offline at 14:02 UTC on Dec 8: its LangAlpha helper stopped. "
            "It reconnects when the helper starts again; a Mac that restarted "
            "starts it once someone logs in.",
        ),
        (
            "silent",
            "No word from mac since 14:02 UTC on Dec 8. It may be off or offline. If "
            "it is on, check that it has internet; it reconnects by itself.",
        ),
        (
            "blocked",
            "mac is on but cannot reach LangAlpha's connection server, so its network "
            "may block it. Run langalpha-helper doctor there.",
        ),
    ],
)
def test_a_machine_whose_gateway_said_why_it_is_away_is_told_so(reason, says):
    """Still not_connected, so the sweeps and waits read it as any machine
    away; only the sentence changes."""
    refusal = not_connected_reason(TunnelAway(reason, _SINCE))
    assert refusal == f"{GATEWAY_NOT_CONNECTED} {reason} {int(_SINCE.timestamp())}"

    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, refusal)
    )

    assert (exc.code, exc.machine_silent) == ("not_connected", True)
    assert exc.for_owner == says


@pytest.mark.parametrize(
    "refusal",
    [
        f"{GATEWAY_NOT_CONNECTED} moved_to_mars 1765202531",
        f"{GATEWAY_NOT_CONNECTED} asleep",
        f"{GATEWAY_NOT_CONNECTED} asleep 1 extra",
    ],
)
def test_a_reason_the_worker_cannot_read_keeps_the_plain_sentence(refusal):
    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, refusal)
    )

    assert exc.code == "not_connected"
    assert str(exc).startswith("mac is not connected.")


@pytest.mark.parametrize("reason", ["blocked", "failing", "silent"])
def test_a_refusal_carries_whether_a_helper_runs_there(reason):
    """A helper-backed Mac whose dial the gateway refused is still sent to
    the app's checks, not to a command its PATH does not have."""
    refusal = not_connected_reason(TunnelAway(reason, _SINCE, helper=True))
    assert refusal == f"{GATEWAY_NOT_CONNECTED} {reason} {int(_SINCE.timestamp())} helper"

    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, refusal)
    )

    assert str(exc) == str(
        not_connected_error("mac", away=TunnelAway(reason, _SINCE, helper=True))
    )
    assert "langalpha-helper doctor" not in str(exc)


def test_a_refusal_from_an_older_gateway_reads_as_no_helper():
    refusal = f"{GATEWAY_NOT_CONNECTED} blocked {int(_SINCE.timestamp())}"

    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, refusal)
    )

    assert str(exc).endswith("Run langalpha-helper doctor there.")


def test_a_reason_with_no_since_says_none():
    refusal = not_connected_reason(TunnelAway("updating"))
    assert refusal == f"{GATEWAY_NOT_CONNECTED} updating -"

    exc = _tunnel_error(
        _TARGET, asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, refusal)
    )
    assert str(exc) == "mac is updating its LangAlpha helper and reconnects in a moment."


def test_a_silent_machine_with_a_helper_is_pointed_at_it():
    exc = not_connected_error("mac", away=TunnelAway("silent", _SINCE, helper=True))

    assert str(exc).endswith(
        "If it is on, check that LangAlpha is still installed there with Remote control "
        "on, or, on Linux, reconnect it from the computer's details."
    )


@pytest.mark.parametrize("reason", ["blocked", "failing"])
def test_the_apps_helper_sends_its_owner_to_the_checks_the_app_shows(reason):
    """The helper inside the Mac app is not on the PATH, so no command is given."""
    helper = not_connected_error("mac", away=TunnelAway(reason, _SINCE, helper=True))
    script = not_connected_error("mac", away=TunnelAway(reason, _SINCE))

    assert str(helper).endswith("Its checks are in the computer's details.")
    assert str(script).endswith("Run langalpha-helper doctor there.")


@pytest.mark.parametrize(
    "reason,starts",
    [
        (TunnelAwayReason.ASLEEP, "The machine has been asleep"),
        (TunnelAwayReason.SILENT, "No word from the machine since"),
        (TunnelAwayReason.REMOVED, "LangAlpha's helper was removed from the machine at"),
    ],
)
def test_a_machine_with_no_name_reads_as_the_machine(reason, starts):
    assert str(not_connected_error(away=TunnelAway(reason, _SINCE))).startswith(starts)
    assert str(not_connected_error()).startswith("The machine is not connected.")


def test_every_reason_has_its_sentence():
    for reason in TunnelAwayReason:
        assert str(not_connected_error("mac", away=TunnelAway(reason, _SINCE)))


def test_a_since_in_another_zone_is_told_in_utc():
    """A timestamptz read in a session that is not UTC still names the UTC hour."""
    eastern = datetime(2026, 12, 8, 9, 2, tzinfo=timezone(timedelta(hours=-5)))

    exc = not_connected_error("mac", away=TunnelAway("asleep", eastern))

    assert str(exc) == (
        "mac has been asleep since 14:02 UTC on Dec 8. It reconnects when it wakes."
    )
