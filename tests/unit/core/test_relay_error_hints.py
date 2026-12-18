"""The relay's error vocabulary is duplicated across the sandbox boundary.

``RelayError`` is the source of truth, but the sandbox runtime that renders a
failed relay call cannot import server code, so it keeps its own hint table.
This is the only thing holding the two halves together: a new relay error that
reaches a sandbox with no hint for it degrades into a bare code, which is
exactly the case where the user most needs the sentence telling them what to do.
"""

from __future__ import annotations

from harness.core.sandbox.mcp_client_runtime import (
    _RELAY_ERROR_HINTS,
    _RELAY_REFUSED_BEFORE_SEND,
)
from src.server.services.egress.errors import RelayError


def test_every_relay_error_has_a_sandbox_hint():
    missing = sorted(e.value for e in RelayError if e.value not in _RELAY_ERROR_HINTS)
    assert not missing, f"no sandbox hint for relay error(s): {missing}"


def test_no_hint_outlives_its_relay_error():
    """A stale hint is dead weight and, worse, evidence of a removed code."""
    known = {e.value for e in RelayError}
    orphaned = sorted(code for code in _RELAY_ERROR_HINTS if code not in known)
    assert not orphaned, f"hint(s) for unknown relay error(s): {orphaned}"


def test_only_refusals_made_before_the_send_read_as_not_run():
    """A code that can follow a send must keep "may have run": the vendor may
    have billed or acted on the call."""
    known = {e.value for e in RelayError}
    assert _RELAY_REFUSED_BEFORE_SEND <= known
    after_send = {
        RelayError.UPSTREAM_UNREACHABLE, RelayError.VENDOR_REDIRECT,
        RelayError.WALL_CLOCK, RelayError.REPLY_UNREADABLE,
    }
    assert not _RELAY_REFUSED_BEFORE_SEND & {e.value for e in after_send}
    assert known - _RELAY_REFUSED_BEFORE_SEND == {e.value for e in after_send}


def test_hints_are_actionable_sentences():
    """Guards the failure mode where a hint is added as a copy of the code."""
    for code, hint in _RELAY_ERROR_HINTS.items():
        assert hint.strip(), f"empty hint for {code}"
        assert hint != code
        assert " " in hint, f"hint for {code} is not a sentence: {hint!r}"


def test_a_refusal_shows_the_relays_detail_after_its_hint():
    """The hint alone dropped what only the relay knew: what the call would
    cost, the auth service's reason for a denial."""
    import httpx

    from harness.core.sandbox.mcp_client_runtime import _relay_error

    def refusal(code: str, body: str) -> httpx.Response:
        return httpx.Response(402, headers={"x-relay-error": code}, content=body.encode())

    message = _relay_error(
        refusal("cost_exceeds_balance", "this call would cost about 160 credits"), "fc"
    )
    assert message == (
        "MCP server fc: relay rejected the call [cost_exceeds_balance]: "
        f"{_RELAY_ERROR_HINTS['cost_exceeds_balance']} (this call would cost about 160 credits)"
    )
    # A body that only repeats the code adds nothing.
    assert _relay_error(refusal("not_found", "not_found"), "fc").endswith(
        _RELAY_ERROR_HINTS["not_found"]
    )


def test_the_sandbox_waits_as_long_as_the_relay_may_take():
    """The client's call budget is built from the relay's clocks, duplicated
    across the sandbox boundary: a relay that may take longer than the client
    waits turns its typed answer into a bare client timeout."""
    from harness.core.sandbox import mcp_client_runtime as client
    from src.server.services.egress import limits, metering, relay

    assert client._RELAY_WALL_CLOCK_S == relay.WALL_CLOCK_S
    assert client._RELAY_QUEUE_S == limits.SLOT_WAIT_S
    assert client._RELAY_SETTLE_S == metering._FINISH_BUDGET_S

