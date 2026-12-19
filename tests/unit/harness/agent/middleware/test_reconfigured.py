"""A deliberate change of a turn's configuration (a bot's profile or tool
switches) rebuilds a pinned thread's prompt once, at its next turn start,
whatever its size or cache; a deploy stays the digest's to tell, the same in
every turn's scope."""

from __future__ import annotations

from collections.abc import Iterator
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from harness.agent import parts
from harness.agent.middleware.compaction.rebuild import TurnStartRebuilds, forced_under_threshold
from harness.agent.middleware.runtime_context import frozen_prompt
from harness.agent.middleware.runtime_context.frozen_prompt import STATE_SYSTEM_PIN, _pin, reconfigured
from harness.agent.middleware.utils import append_to_system_message
from harness.agent.parts import AgentPart
from harness.agent.prompts import release
from harness.agent.subagents.ceiling import ToolCeiling
from tests.unit.harness.agent.prefix_stability import reply

CLAUDE = SimpleNamespace(model_name="claude-opus-5-5")
GPT = SimpleNamespace(model_name="gpt-6.2-sol", metadata={"provider_route": "openai"})
OFF = ToolCeiling.of(["web", "code"], ["connectors"])
EARLIER = "a bot's earlier profile"


@pytest.fixture
def two_parts() -> Iterator[tuple[AgentPart, AgentPart]]:
    before = parts.installed(), parts.absent()
    one, two = AgentPart(name="one"), AgentPart(name="two")
    parts.install((one, two))
    try:
        yield one, two
    finally:
        parts.install(before[0], absent=before[1])


def test_the_deploy_digest_is_the_same_in_every_turns_scope(two_parts):
    """A bot's profile is no deploy, and a reader between turns, in no scope,
    computes what the turn recorded."""
    one, _ = two_parts
    digest = release.source_digest()

    with parts.scope((one,)):
        assert release.source_digest() == digest
    with parts.scope(None, ceiling=OFF):
        assert release.source_digest() == digest


def test_every_ordinary_turn_has_one_configuration_whatever_the_deployment(two_parts):
    one, two = two_parts
    ordinary = release.configuration()

    with parts.scope(None):
        assert release.configuration() == ordinary
    with parts.scope((two, one)):
        assert release.configuration() == ordinary
    with parts.scope((one,)):
        general = release.configuration()
    with parts.scope(None, ceiling=OFF):
        switched = release.configuration()
    with parts.scope(None, ceiling=ToolCeiling.of(["code", "web"], ["connectors"])):
        assert release.configuration() == switched
    assert len({ordinary, general, switched}) == 3

    parts.install(())
    assert release.configuration() == ordinary


def _built(static: str) -> SystemMessage:
    return append_to_system_message(SystemMessage(static), "<baseline/>")


def _pinned(static: str, *, model: str = "claude-opus-5-5", **extra) -> dict:
    sources = {"source_digest": release.source_digest(), "prompt_version": release.prompt_version()}
    return {"model": model, "content": _built(static).content, **sources, **extra}


def _request(pin: dict, *, model=CLAUDE, messages=()):
    return SimpleNamespace(
        model=model,
        system_message=_built("Prompt B."),
        state={STATE_SYSTEM_PIN: pin, "_last_model_response_at": 1_000.0},
        messages=list(messages),
    )


BOUND = [HumanMessage("Get a."), reply(1, text="a"), HumanMessage("Get b.")]


def _plan(request, *, tokens: int = 1_000, now: float = 1_010.0):
    """A small context (under the floor) on a warm cache."""
    return TurnStartRebuilds(5_000).plan(request, BOUND, tokens, 10_000, now, first_call=True)


def test_a_changed_configuration_is_forced_at_the_turn_start_small_and_warm():
    plan = _plan(_request(_pinned("Prompt A.", configuration=EARLIER)))

    assert (plan.due, plan.forced, plan.reason) == (True, True, "reconfigured")


def test_a_pin_that_recorded_no_configuration_was_built_unscoped():
    """Every thread pinned before pins recorded one ran with every installed
    part and no ceiling: an ordinary thread reads as unchanged, so a deploy
    forces none of them, while a bot whose profile or switches were set
    before its first turn since is rebuilt once, as any change is."""
    legacy = _pinned("Prompt A.")

    assert not reconfigured({STATE_SYSTEM_PIN: legacy})
    assert _plan(_request(legacy)).waits == "inputs_only"
    assert _plan(_request(_pinned("Prompt A.", configuration=release.configuration()))).waits == "inputs_only"
    assert not reconfigured({})
    with parts.scope(None, ceiling=OFF):
        assert reconfigured({STATE_SYSTEM_PIN: legacy})
        plan = _plan(_request(legacy))
        assert (plan.due, plan.forced, plan.reason) == (True, True, "reconfigured")


def test_a_claude_code_pin_that_recorded_no_configuration_was_built_unscoped():
    from harness.agent.claude_code.compaction import CompactionRules

    rules = CompactionRules(enabled=True, threshold=100_000, floor_tokens=0)
    legacy = {"pinned": {"system_prompt": "A", "tools": [], "prompt_version": release.prompt_version(),
                         "source_digest": release.source_digest()}}

    assert rules._move(legacy, 1_000, expired=False) == (False, "inputs_only")
    with parts.scope(None, ceiling=OFF):
        assert rules._move(legacy, 1_000, expired=False) == (True, "reconfigured")


def test_the_rebuild_records_the_configuration_so_it_forces_once():
    """The call after the summary, with no bound thinking in view, takes the
    build's message and the turn's configuration; the next turn start is
    not forced again."""
    pinned = _pinned("Prompt A.", configuration=EARLIER)

    _, update, change = _pin(_request(pinned, messages=[HumanMessage("Summary."), HumanMessage("Get b.")]))

    assert change == "no_bound_thinking" and update["configuration"] == release.configuration()
    assert not reconfigured({STATE_SYSTEM_PIN: update})
    assert forced_under_threshold({STATE_SYSTEM_PIN: update}, 1_000, 5_000, claude=True, cold=False) == (
        False,
        "inputs_only",
    )


def test_a_pin_recorded_in_a_bots_scope_reads_unchanged_there_alone():
    with parts.scope(None, ceiling=OFF):
        pin = _pin(_request(_pinned("Prompt A."), messages=[HumanMessage("Hi.")]))[1]
        assert not reconfigured({STATE_SYSTEM_PIN: pin})
    assert reconfigured({STATE_SYSTEM_PIN: pin})


def _gpt_answer(n: int) -> AIMessage:
    return AIMessage(
        content=[{"type": "reasoning", "id": f"rs_{n}", "summary": []}, {"type": "text", "text": "ok"}],
        id=f"resp_{n}",
        response_metadata={"model_name": "gpt-6.2-sol", "reasoning_origin": "openai"},
    )


def test_a_binding_model_other_than_claude_takes_a_changed_configuration_at_once():
    """As it takes a deploy, but the build is not one the pin replaced: a
    later deploy is still taken, and this build's message is not refused."""
    bound = [HumanMessage("Hi."), _gpt_answer(1)]
    pinned = _pinned("Prompt A.", model="gpt-6.2-sol", configuration=EARLIER)

    kept, update, change = _pin(_request(pinned, model=GPT, messages=bound))

    assert kept is None and change == "reconfigured"
    assert update["configuration"] == release.configuration() and "replaced" not in update
    assert not frozen_prompt._superseded({STATE_SYSTEM_PIN: update})

    legacy = _pinned("Prompt A.", model="gpt-6.2-sol")
    kept, _, change = _pin(_request(legacy, model=GPT, messages=bound))
    assert kept is not None and change == "stale"


def test_the_deploy_digest_is_the_same_whichever_turn_computes_it_first():
    """The feature catalog it hashes follows the scope it is read in, and the
    digest is cached: a General bot's turn first must not set another value
    for the worker than a Finance turn first would."""
    kept = parts.installed()[:1]
    release._source_digest.cache_clear()
    try:
        with parts.scope(kept):
            first_in_scope = release.source_digest()
        release._source_digest.cache_clear()
        assert release.source_digest() == first_in_scope
    finally:
        release._source_digest.cache_clear()


def _static_pin(**extra) -> dict:
    """A pin on the very message the build composes."""
    return _pinned("Prompt B.", **extra)


def test_a_changed_configuration_is_due_with_the_static_prompt_unchanged():
    """A ceiling that switches connectors off leaves the static prompt as it
    was, but the blocks the baseline froze still list the servers."""
    plan = _plan(_request(_static_pin(configuration=EARLIER)))

    assert (plan.due, plan.forced, plan.reason) == (True, True, "reconfigured")
    assert not _plan(_request(_static_pin())).due


def test_a_pin_on_the_builds_message_still_takes_the_turns_configuration():
    """Otherwise the change would read as due on every turn."""
    _, update, _ = _pin(_request(_static_pin(configuration=EARLIER), messages=BOUND))

    assert update["configuration"] == release.configuration()
    assert not _plan(_request(update)).due


def test_a_resumed_subagent_rebuilds_a_changed_configuration_at_its_start():
    """Its pin is otherwise only rebuilt once stale and at its threshold, so
    a resumed run would send the old prompt for its whole run."""
    from harness.agent.middleware.compaction.rebuild import StalePinRebuilds

    plan = StalePinRebuilds().plan(
        _request(_pinned("Prompt A.", configuration=EARLIER)), BOUND, 1_000, 10_000, 1_010.0, first_call=True
    )
    assert (plan.due, plan.forced, plan.reason) == (True, True, "reconfigured")
    assert not StalePinRebuilds().plan(
        _request(_pinned("Prompt A.")), BOUND, 1_000, 10_000, 1_010.0, first_call=True
    ).due


def _epoch_turn(epoch, configuration, *, mcp: str = "yf_price\nmacro", bound: bool = False):
    from datetime import UTC, datetime

    from harness.agent.middleware.runtime_context.changes import SourceRead
    from harness.agent.middleware.runtime_context.epoch import Observations, advance_epoch

    read = SourceRead(kind="mcp_servers", update_kind="mcp_servers_changed", path="<mcp-servers>", text=mcp)
    obs = Observations(
        now=datetime(2026, 12, 19, tzinfo=UTC), reads=(read,), configuration=configuration, thinking_bound=bound
    )
    return advance_epoch(epoch, obs, lambda e: {k: v.text for k, v in e.blocks.items()})


def test_the_baseline_rebuilds_its_blocks_when_the_configuration_changes():
    """Where nothing binds the block, as a flip of the wakeup switch does;
    the rebuilt epoch records the new value, so it rebuilds once. An epoch
    stored before it recorded one reads as unchanged and takes the turn's."""
    from harness.agent.middleware.runtime_context.epoch import BaselineEpoch

    finance, _ = _epoch_turn(BaselineEpoch(), "finance")
    assert finance.configuration == "finance"
    assert BaselineEpoch.from_state(finance.to_state()).configuration == "finance"

    general, rows = _epoch_turn(finance, "general", mcp="")
    assert general.reason == "reconfigured" and general.blocks["mcp_servers"].text == ""
    assert general.configuration == "general" and _epoch_turn(general, "general", mcp="")[0] is None

    # An epoch stored before it recorded one was frozen unscoped: an ordinary
    # turn takes the value with no rebuild, a bot's changed one rebuilds.
    legacy = BaselineEpoch.from_state({k: v for k, v in finance.to_state().items() if k != "configuration"})
    adopted, rows = _epoch_turn(legacy, release.UNSCOPED)
    assert adopted.reason == "first_turn" and adopted.configuration == release.UNSCOPED and rows == []
    rebuilt, _ = _epoch_turn(legacy, "general", mcp="")
    assert rebuilt.reason == "reconfigured" and rebuilt.configuration == "general"
    waits, rows = _epoch_turn(legacy, "general", mcp="", bound=True)
    assert waits.configuration is None and rows

    held, rows = _epoch_turn(finance, "general", mcp="", bound=True)
    assert held.configuration == "finance" and rows


SONNET = SimpleNamespace(model_name="claude-sonnet-5-5")


def test_a_fallback_answering_from_the_rebuild_records_it_for_the_primary():
    """A changed Opus pin is summarized at the turn start; a Sonnet fallback
    answers the call after it, with thinking of its own. It writes the pin
    the primary would, so the next Opus turn start is not forced again, and
    every other fallback call still leaves the primary's pin alone."""
    from harness.agent.middleware.model_resilience import _answering
    from harness.agent.middleware.runtime_context.state import answering_from_rebuild

    pinned = _pinned("Prompt A.", configuration=EARLIER)
    assert _plan(_request(pinned)).reason == "reconfigured"
    after = [HumanMessage("Summary."), HumanMessage("Get b.")]

    def fallback(messages, *, history):
        request = _request(pinned, model=SONNET, messages=messages)
        request.state["messages"] = list(history)
        return _pin(request)

    with _answering(1, CLAUDE):
        # Opus's reasoning is still bound in the thread: sent with it, or
        # stripped of it for this call alone on a refusal.
        assert fallback(BOUND, history=BOUND)[1] is None
        assert fallback(after, history=BOUND) == (None, None, None)
        with answering_from_rebuild({"_summarization_event": {"cutoff_index": 2}}):
            assert fallback(BOUND, history=BOUND)[1] is None
            kept, update, change = fallback(after, history=BOUND)
        # A rebuild between turns (idle) leaves none in the thread's view.
        assert fallback(after, history=after)[1] == update

    assert kept is None and change == "no_bound_thinking"
    assert update["model"] == "claude-opus-5-5" and update["configuration"] == release.configuration()
    assert update["content"] == _built("Prompt B.").content
    view = [*after, reply(3, text="b", model_name="claude-sonnet-5-5"), HumanMessage("Get c.")]
    plan = TurnStartRebuilds(5_000).plan(_request(update), view, 1_000, 10_000, 1_010.0, first_call=True)
    assert not plan.due and not plan.forced
    # Left untouched, the pin would be forced again after every such fallback.
    again = TurnStartRebuilds(5_000).plan(_request(pinned), view, 1_000, 10_000, 1_010.0, first_call=True)
    assert (again.forced, again.reason) == (True, "reconfigured")


def test_a_fallback_records_the_pin_for_the_primary_it_answers_for():
    """The pin names the model that will read it next: the thread's primary
    now, though the pin it replaces names the model the thread was on. A
    primary that binds nothing to the prefix takes no pin."""
    from harness.agent.middleware.model_resilience import _answering
    from harness.agent.middleware.runtime_context.state import answering_from_rebuild

    pinned = _pinned("Prompt A.", configuration=EARLIER)
    after = [HumanMessage("Summary."), HumanMessage("Get b.")]
    request = _request(pinned, model=SONNET, messages=after)
    request.state["messages"] = list(after)
    with answering_from_rebuild({"_summarization_event": {"cutoff_index": 2}}):
        with _answering(1, SimpleNamespace(model_name="claude-fable-5-2")):
            assert _pin(request)[1]["model"] == "claude-fable-5-2"
        with _answering(1, SimpleNamespace(model_name="deepseek-v4-flash")):
            assert _pin(request) == (None, None, None)
