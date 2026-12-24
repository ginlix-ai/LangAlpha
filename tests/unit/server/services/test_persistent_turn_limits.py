"""A persistent turn's day holds: a restart does not hand it a fresh one (the
turn that takes it over carries the clock's start), and the sign-in token it
is built with lasts it."""

from types import SimpleNamespace

import pytest

from src.server.contracts.status import RESTART_INTERRUPTED_META
from src.server.services.report_back.handoff import carry

SINCE = 1_797_528_796.0


def _stopped(**meta):
    return {
        "status": "cancelled",
        "metadata": {
            RESTART_INTERRUPTED_META: True,
            carry.PERSISTENT_SINCE_META: SINCE,
            **meta,
        },
    }


def test_the_resume_carries_the_clock_start():
    request = SimpleNamespace(query_type="system", retry_of_run_id=None)
    assert (
        carry.carried_persistent_since(request, carry.PriorAttempt(_stopped(), None))
        == SINCE
    )


def test_a_retry_carries_it_from_the_retried_run():
    request = SimpleNamespace(query_type=None, retry_of_run_id="run-1")
    prior = carry.PriorAttempt(latest=None, retried=_stopped())
    assert carry.carried_persistent_since(request, prior) == SINCE


def test_a_users_message_starts_its_own_clock():
    request = SimpleNamespace(query_type=None, retry_of_run_id=None)
    assert (
        carry.carried_persistent_since(request, carry.PriorAttempt(_stopped(), None))
        is None
    )


def test_an_ordinary_stop_carries_nothing():
    request = SimpleNamespace(query_type="system", retry_of_run_id=None)
    stop = _stopped()
    stop["metadata"].pop(RESTART_INTERRUPTED_META)
    assert (
        carry.carried_persistent_since(request, carry.PriorAttempt(stop, None)) is None
    )


def test_a_sign_in_token_is_refreshed_ahead_of_a_turn_it_would_not_outlast():
    """A client keeps its token for the whole turn, so a persistent turn asks
    for one that lasts the day; any other turn only refreshes near expiry."""
    from datetime import datetime, timedelta, timezone

    from src.server.services.oauth_health import _refresh_due
    from src.server.services.oauth_protocol import TokenSet
    from src.server.services.oauth_providers import SUBSCRIPTIONS

    codex = SUBSCRIPTIONS["codex-oauth"]
    held = TokenSet(
        access_token="at", refresh_token="rt",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=10),
    )
    assert not _refresh_due(codex, held)
    assert _refresh_due(codex, held, timedelta(hours=24))
    assert not _refresh_due(codex, held, timedelta(hours=1))


@pytest.mark.asyncio
async def test_a_turn_waiting_on_anothers_refresh_holds_out_for_a_token_that_lasts(monkeypatch):
    """Another request is refreshing: a persistent turn takes the stored token
    only once it lasts the day, not as soon as it clears the usual buffer."""
    from datetime import datetime, timedelta, timezone

    from src.server.services import oauth_refresh_wait

    now = datetime.now(timezone.utc)
    rows = iter([
        {"expires_at": now + timedelta(hours=10)},
        {"expires_at": now + timedelta(days=10)},
    ])

    async def _read(user_id, provider):
        return next(rows)

    async def _no_sleep(_s):
        return None

    monkeypatch.setattr(oauth_refresh_wait, "get_oauth_tokens", _read)
    monkeypatch.setattr(oauth_refresh_wait.asyncio, "sleep", _no_sleep)
    got = await oauth_refresh_wait.await_refreshed_tokens("u", "codex-oauth", lasts=timedelta(hours=24))
    assert got["expires_at"] > now + timedelta(days=9)


def test_report_back_delivery_waits_out_a_persistent_turn():
    from src.llms.reasoning import PERSISTENT_TURN_S
    from src.server.services.report_back.handoff import leases

    assert leases.RB_BUSY_WAIT_CAP >= PERSISTENT_TURN_S
    assert leases.RB_TERMINAL_WAIT_CAP >= PERSISTENT_TURN_S


@pytest.mark.parametrize(
    "model, effort, kept",
    [
        ("gpt-6.3-astra", "persistent", False),  # a fallback's answer would close the mode
        ("gpt-6.3-astra-oauth", "persistent", True),  # the client mode takes a switch
        ("gpt-6.3-astra", "medium", True),
    ],
)
def test_a_call_on_hosted_persistent_takes_no_fallback(model, effort, kept):
    """Judged per call: the same middleware serves the turn's subagents, whose
    calls on other models keep their fallbacks."""
    from langchain.agents.middleware.types import ModelRequest

    from harness.agent.turn import TurnModel, build_model_resilience_middleware

    client = SimpleNamespace(metadata={"manifest_model": model, "reasoning_effort": effort})
    config = SimpleNamespace(
        fallback_llm_clients=[SimpleNamespace(metadata={"manifest_model": "other"})],
        fallback_llm_names=["other"],
        compaction=SimpleNamespace(enabled=False),
    )
    mw = build_model_resilience_middleware(config, TurnModel(client=client, name=model, guidance=""))
    assert mw.fallbacks

    def call_on(model_client):
        return ModelRequest(
            model=model_client, messages=[], system_message=None, tool_choice=None,
            tools=[], response_format=None, state={}, runtime=None,
        )

    assert (len(mw._candidates(call_on(client))) > 1) is kept
    subagent = SimpleNamespace(metadata={"manifest_model": "gpt-6.3-astra", "reasoning_effort": "medium"})
    assert len(mw._candidates(call_on(subagent))) > 1
