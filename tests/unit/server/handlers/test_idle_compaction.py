"""Firing a claimed idle compaction (``handlers.idle_compaction``): a claim
past its deadline makes no call, a user who comes back takes the thread from
the summary, and the install lands only on the checkpoint it summarized.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.handlers import idle_compaction as handler
from src.server.handlers.idle_compaction import (
    _install,
    _precheck,
    _Skip,
    _summary_agent,
    _unless_returned,
    fire,
)
from harness.config.agent import CompactionConfig, IdleCompactConfig
from src.server.services.agent_profiles import EVERY_PART
from src.server.services.idle_policy import use_now
from src.server.utils.checkpoint_helpers import INTERRUPT_CHANNEL

ROW = {
    "thread_id": "t-1",
    "kind": "I1",
    "base_checkpoint_id": "cp-1",
    "armed_by_run_id": "run-1",
    "user_id": "u-1",
    "deadline": datetime.now(UTC) + timedelta(days=1),
}

#: What ``_precheck`` passes on for a thread whose computer runs.
ON_RUNNING = SimpleNamespace(computer={"status": "running"}, runs_in="ws-1", scope=EVERY_PART)


#: The next turn's config on an API model.
API_CONFIG = SimpleNamespace(llm_client=None, claude_code_admitted=None, compaction=CompactionConfig())


@pytest.fixture(autouse=True)
def resolved(monkeypatch) -> None:
    """The thread's next turn resolves to an API model, and its agent is
    built wherever it runs (``_summary_agent``)."""
    monkeypatch.setattr(handler, "_turn_config", AsyncMock(return_value=API_CONFIG))

    @asynccontextmanager
    async def built(row, thread, config):
        yield SimpleNamespace(thread_id=row["thread_id"])

    monkeypatch.setattr(handler, "_summary_agent", built)


@pytest.fixture(autouse=True)
def opted_in(monkeypatch) -> AsyncMock:
    """The row's user has the idle_compaction feature on."""
    flag = AsyncMock(return_value=True)
    monkeypatch.setattr(handler, "user_feature_enabled", flag)
    return flag


@pytest.mark.asyncio
async def test_a_user_who_turned_the_feature_off_since_the_arm_is_not_summarized(opted_in):
    opted_in.return_value = False
    with patch("src.server.database.conversation.threads_read.get_thread_branch_read") as pointer:
        with pytest.raises(_Skip) as skip:
            await _precheck(ROW)

    assert (skip.value.event, skip.value.reason) == ("skip", "feature_off")
    opted_in.assert_awaited_once_with("u-1", "idle_compaction")
    pointer.assert_not_called()


@pytest.mark.asyncio
async def test_a_claim_past_its_deadline_is_dropped_before_anything_is_read(monkeypatch, caplog):
    caplog.set_level("INFO")
    precheck = AsyncMock()
    monkeypatch.setattr(handler, "_precheck", precheck)

    await fire({**ROW, "deadline": datetime.now(UTC) - timedelta(seconds=1)})

    precheck.assert_not_awaited()
    assert "idle=discard reason=past_deadline kind=I1 thread_id=t-1" in caplog.text


@pytest.mark.asyncio
async def test_a_summary_reaching_its_deadline_while_the_computer_started_asks_nothing():
    """Starting a stopped computer can take a part of the cache window."""
    agent = SimpleNamespace(ask=AsyncMock())

    with pytest.raises(_Skip) as skip:
        await handler._agent_summary(agent, {**ROW, "deadline": datetime.now(UTC) - timedelta(seconds=1)})

    assert (skip.value.event, skip.value.reason) == ("discard", "past_deadline")
    agent.ask.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_kind_logged_installed_is_the_one_that_ran(monkeypatch, caplog):
    """A deploy since the arm makes a summary keeping the tail a rebuild."""
    caplog.set_level("INFO")
    monkeypatch.setattr(handler, "_precheck", AsyncMock(return_value=ON_RUNNING))
    monkeypatch.setattr(handler, "_summarize_and_install", AsyncMock(return_value="I1"))

    await fire({**ROW, "kind": "I2"})

    assert "idle=installed reason=summarized kind=I1 thread_id=t-1" in caplog.text


@pytest.mark.asyncio
async def test_a_summary_past_the_compaction_timeout_is_discarded_as_such(monkeypatch, caplog):
    caplog.set_level("INFO")
    monkeypatch.setattr(handler, "_precheck", AsyncMock(return_value=ON_RUNNING))
    monkeypatch.setattr(handler, "_summarize_and_install", AsyncMock(side_effect=TimeoutError()))

    await fire(ROW)

    assert "idle=discard reason=timeout kind=I1 thread_id=t-1" in caplog.text


@pytest.mark.asyncio
async def test_a_run_since_the_arm_drops_the_claim_before_anything_is_built():
    """A run that ended before it wrote anything leaves the pointer where it
    was, and armed nothing of its own."""
    with (
        patch(
            "src.server.database.conversation.threads_read.get_thread_branch_read",
            AsyncMock(return_value=SimpleNamespace(checkpoint_id="cp-1")),
        ),
        patch("src.server.database.runs.lifecycle.get_latest_run_id", AsyncMock(return_value="run-2")),
        patch("src.server.utils.checkpoint_helpers.get_checkpointer") as saver,
    ):
        with pytest.raises(_Skip) as skip:
            await _precheck(ROW)

    assert (skip.value.event, skip.value.reason) == ("skip", "superseded")
    saver.assert_not_called()


@pytest.mark.asyncio
async def test_an_archived_thread_is_left_as_it_is():
    """Nobody reopens it, and its summary would spend the user's plan."""
    with (
        patch(
            "src.server.database.conversation.threads_read.get_thread_branch_read",
            AsyncMock(return_value=SimpleNamespace(checkpoint_id="cp-1")),
        ),
        patch("src.server.database.runs.lifecycle.get_latest_run_id", AsyncMock(return_value="run-1")),
        patch(
            "src.server.database.conversation.get_thread_by_id",
            AsyncMock(return_value={"archived_at": datetime.now(UTC)}),
        ),
        patch("src.server.utils.checkpoint_helpers.get_checkpointer") as saver,
    ):
        with pytest.raises(_Skip) as skip:
            await _precheck(ROW)

    assert skip.value.reason == "archived"
    saver.assert_not_called()


@pytest.mark.asyncio
async def test_a_firing_cancelled_by_a_stopping_worker_is_logged_as_such(monkeypatch, caplog):
    caplog.set_level("INFO")
    monkeypatch.setattr(handler, "_precheck", AsyncMock(return_value=ON_RUNNING))
    monkeypatch.setattr(handler, "_summarize_and_install", AsyncMock(side_effect=asyncio.CancelledError()))

    with pytest.raises(asyncio.CancelledError):
        await fire(ROW)

    assert "idle=discard reason=shutdown kind=I1 thread_id=t-1" in caplog.text


@pytest.fixture
def ledger(monkeypatch):
    """The thread's latest run, as the summary polls it."""
    monkeypatch.setattr(handler, "POLL_S", 0.01)
    latest = AsyncMock(return_value="run-1")
    with (
        patch("src.server.database.runs.lifecycle.get_latest_run_id", latest),
        patch("src.config.settings.get_compaction_timeout", return_value=5),
    ):
        yield latest


@pytest.mark.asyncio
async def test_a_run_started_on_the_thread_cancels_the_summary(ledger):
    cancelled = asyncio.Event()

    async def summary():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    ledger.side_effect = ["run-1", "run-2"]

    with pytest.raises(_Skip) as skip:
        await _unless_returned(summary, "t-1", "run-1")

    assert (skip.value.event, skip.value.reason) == ("discard", "user_returned")
    assert cancelled.is_set()


@pytest.mark.asyncio
async def test_with_no_run_started_the_summary_runs_to_its_answer(ledger):
    async def summary():
        await asyncio.sleep(0.05)
        return "compaction"

    assert await _unless_returned(summary, "t-1", "run-1") == "compaction"


@pytest.mark.asyncio
async def test_a_run_started_while_the_agent_was_built_skips_the_call(ledger):
    """The call's first step would export the transcript the summary reads,
    labelled with the thread's newest checkpoint, over that run's."""
    ledger.return_value = "run-2"
    summary = AsyncMock()

    with pytest.raises(_Skip) as skip:
        await _unless_returned(summary, "t-1", "run-1")

    assert (skip.value.event, skip.value.reason) == ("skip", "user_returned")
    summary.assert_not_called()


# -- the install ----------------------------------------------------------------


@pytest.fixture
def fence():
    """The install's reads under a fence that grants; ``pointer`` is where
    the thread points by then, ``pending`` what is set to report back."""
    state = SimpleNamespace(pointer="cp-1", latest="run-1", pending=None, refused=None, pending_writes=[])
    state.saver = SimpleNamespace(
        aget_tuple=AsyncMock(side_effect=lambda config: SimpleNamespace(pending_writes=state.pending_writes))
    )

    @asynccontextmanager
    async def hold(thread_id, verb):
        if state.refused is not None:
            raise state.refused
        yield SimpleNamespace(saver=state.saver)

    with (
        patch("src.server.handlers.thread_maintenance._hold_thread_mutation", hold),
        patch(
            "src.server.database.conversation.threads_read.get_thread_branch_read",
            AsyncMock(side_effect=lambda thread_id: SimpleNamespace(checkpoint_id=state.pointer)),
        ),
        patch("src.tools.thread_status.tool.pending_work", AsyncMock(side_effect=lambda *a, **k: state.pending)),
        patch(
            "src.server.database.runs.lifecycle.get_latest_run_id",
            AsyncMock(side_effect=lambda thread_id: state.latest),
        ),
    ):
        yield state


THREAD = SimpleNamespace(meta={}, route=SimpleNamespace(role="analyst"))


def _agent(written: bool = True) -> SimpleNamespace:
    return SimpleNamespace(write=AsyncMock(return_value=written))


@pytest.mark.asyncio
async def test_the_install_writes_through_the_fence_on_the_checkpoint_it_summarized(fence):
    agent = _agent()

    await _install(agent, {"messages": []}, ROW, THREAD)

    agent.write.assert_awaited_once_with({"messages": []}, "idle_compact", saver=fence.saver)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"pointer": "cp-2"}, "moved"),
        ({"latest": "run-2"}, "superseded"),
        ({"pending": "wakeup"}, "pending_wakeup"),
        ({"pending_writes": [("task", INTERRUPT_CHANNEL, SimpleNamespace(id="i-1", value={}))]}, "waiting_on_user"),
        ({"refused": HTTPException(status_code=409)}, "fence_refused"),
        ({"refused": HTTPException(status_code=504)}, "write_failed"),
    ],
    ids=["moved", "superseded", "pending", "waiting", "refused", "write_failed"],
)
@pytest.mark.asyncio
async def test_a_thread_that_changed_under_the_summary_keeps_its_context(fence, change, reason):
    for name, value in change.items():
        setattr(fence, name, value)
    agent = _agent()

    with pytest.raises(_Skip) as skip:
        await _install(agent, {"messages": []}, ROW, THREAD)

    assert (skip.value.event, skip.value.reason) == ("discard", reason)
    agent.write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_write_whose_pointer_did_not_advance_is_discarded(fence):
    """Left beside the pointer, it would still be read by the next turn."""
    with pytest.raises(_Skip) as skip:
        await _install(_agent(written=False), {"messages": []}, ROW, THREAD)

    assert skip.value.reason == "moved"


@pytest.mark.asyncio
@pytest.mark.parametrize("org", [None, "org-1"])
async def test_an_installed_summary_reaches_the_tabs_that_show_the_thread(monkeypatch, org):
    """The owner's tabs, or in a shared workspace every member's, through
    the organization's channel."""
    from src.server.handlers.thread_maintenance import SummaryWrite

    publish = AsyncMock()
    monkeypatch.setattr("src.server.services.idle_compaction.publish_thread_compacted", publish)
    monkeypatch.setattr("src.server.services.shared_workspaces.access.shared_org_of", AsyncMock(return_value=org))
    write = SummaryWrite({}, {"original_message_count": 214}, "the summary")

    owner = "shared-1" if org else "u-1"
    thread = SimpleNamespace(meta={"workspace_id": "ws-1"}, route=SimpleNamespace(owner_id=owner))
    await handler._announce(ROW, thread, write)

    publish.assert_awaited_once_with(
        user_id="u-1", thread_id="t-1", workspace_id="ws-1",
        original_message_count=214, summary_text="the summary", shared_org=org,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("read", [{"side_effect": RuntimeError}, {"return_value": None}], ids=["failed", "none"])
@pytest.mark.parametrize(("owner", "told"), [("shared-1", 0), ("u-1", 1)])
async def test_a_shared_thread_is_announced_to_nobody_while_its_organization_is_unread(
    monkeypatch, read, owner, told
):
    """Never to the person the row names, who may have left since; one's own
    thread is still announced to them."""
    from src.server.handlers.thread_maintenance import SummaryWrite

    publish = AsyncMock()
    monkeypatch.setattr("src.server.services.idle_compaction.publish_thread_compacted", publish)
    monkeypatch.setattr("src.server.services.shared_workspaces.access.shared_org_of", AsyncMock(**read))
    thread = SimpleNamespace(meta={"workspace_id": "ws-1"}, route=SimpleNamespace(owner_id=owner))

    await handler._announce(ROW, thread, SummaryWrite({}, {"original_message_count": 2}, "s"))

    assert publish.await_count == told


# -- the workspace's computer a summary uses -------------------------------------


ON_STOPPED = SimpleNamespace(
    computer={"status": "stopped", "kind": "e2b", "computer_id": "c-1"}, runs_in="ws-1", scope=EVERY_PART
)
ON_SWEPT = SimpleNamespace(computer={"status": "running", "kind": "e2b", "computer_id": "c-1"}, runs_in="ws-1")


@pytest.fixture
def manager(monkeypatch) -> SimpleNamespace:
    """The computer's acquire, as a turn's, and its reach, in reach."""
    stub = SimpleNamespace(get_session_for_workspace=AsyncMock())
    monkeypatch.setattr("src.server.services.workspace_manager.WorkspaceManager.get_instance", lambda: stub)
    monkeypatch.setattr("src.server.services.ssh_tunnel_reach.computer_unreachable", AsyncMock(return_value=False))
    return stub


@pytest.mark.asyncio
async def test_a_stopped_computer_the_sweep_stops_is_started_and_left_to_the_sweep(manager, caplog):
    """Acquired as a turn acquires it, but nobody is there: it counts as a warm
    start, whose stay outlasts the summary, not as a person's."""
    uses = []
    manager.get_session_for_workspace.side_effect = lambda *_, **__: uses.append(use_now())
    caplog.set_level("INFO")
    await handler._hold_computer(ROW, ON_STOPPED, CompactionConfig())

    assert uses == ["warm"]
    manager.get_session_for_workspace.assert_awaited_once_with("ws-1", user_id="u-1")
    assert "idle=start reason=computer_stopped kind=I1 thread_id=t-1 agent=main computer_id=c-1" in caplog.text


@pytest.mark.asyncio
async def test_a_running_computer_the_sweep_stops_is_acquired_so_it_outlasts_the_summary(manager, caplog):
    caplog.set_level("INFO")
    await handler._hold_computer(ROW, ON_SWEPT, CompactionConfig())

    manager.get_session_for_workspace.assert_awaited_once_with("ws-1", user_id="u-1")
    assert "idle=start" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("computer", "start_computer"),
    [({"status": "running", "kind": "ssh"}, True), ({"status": "running", "kind": "e2b"}, False)],
    ids=["never-swept", "start-computer-off"],
)
async def test_any_other_computer_is_used_only_while_it_runs(manager, computer, start_computer):
    settings = CompactionConfig(idle_compact=IdleCompactConfig(start_computer=start_computer))
    await handler._hold_computer(ROW, SimpleNamespace(computer=computer, runs_in="ws-1"), settings)

    manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_start_that_fails_is_a_skip(manager):
    manager.get_session_for_workspace.side_effect = RuntimeError("no capacity")
    with pytest.raises(_Skip) as skip:
        await handler._hold_computer(ROW, ON_STOPPED, CompactionConfig())

    assert skip.value.reason == "start_failed"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("computer", "start_computer", "unreachable", "reason"),
    [
        (None, True, False, "computer_stopped"),
        ({"status": "stopped", "kind": "e2b"}, False, False, "computer_stopped"),
        ({"status": "stopped", "kind": "ssh"}, True, False, "computer_stopped"),
        ({"status": "running", "kind": "ssh"}, True, True, "computer_unreachable"),
    ],
)
async def test_a_summary_on_a_computer_it_cannot_use_is_skipped(
    manager, monkeypatch, computer, start_computer, unreachable, reason
):
    monkeypatch.setattr(
        "src.server.services.ssh_tunnel_reach.computer_unreachable", AsyncMock(return_value=unreachable)
    )
    settings = CompactionConfig(idle_compact=IdleCompactConfig(start_computer=start_computer))
    with pytest.raises(_Skip) as skip:
        await handler._hold_computer(ROW, SimpleNamespace(computer=computer, runs_in="ws-1"), settings)

    assert skip.value.reason == reason
    manager.get_session_for_workspace.assert_not_awaited()


# -- where the summary's agent is built ------------------------------------------


CC_ROW = {**ROW, "kind": "CC"}


@pytest.fixture
def builds(monkeypatch) -> SimpleNamespace:
    """The two builds ``_summary_agent`` picks between, and the workspace's
    computer around the full one; ``launcher`` is where the CLI runs off it."""
    from src.server.services.claude_code import launchers
    from src.server.services.computer_manager import attaching_only

    seams = SimpleNamespace(launcher=None, on_computer=[], attached=[], due=AsyncMock())

    async def full(*args, **kwargs):
        seams.attached.append(attaching_only())
        return "full"

    async def detached(row, thread, config, launcher):
        seams.attached.append(attaching_only())
        return ("detached", launcher)

    async def hold_computer(row, thread, settings):
        seams.on_computer.append(settings)

    monkeypatch.setattr("src.server.handlers.thread_maintenance._thread_agent", full)
    monkeypatch.setattr(handler, "_detached_agent", detached)
    monkeypatch.setattr(handler, "_hold_computer", hold_computer)
    monkeypatch.setattr(handler, "_session_due", seams.due)
    monkeypatch.setattr(launchers, "off_computer_launcher", lambda admitted, **kw: seams.launcher)
    return seams


CC_CONFIG = SimpleNamespace(llm_client=None, claude_code_admitted="admitted", compaction=CompactionConfig())


@pytest.mark.asyncio
async def test_a_cli_off_the_workspaces_computer_is_summarized_with_none_of_it(builds, caplog):
    caplog.set_level("INFO")
    builds.launcher = "the-launcher"

    async with _summary_agent(CC_ROW, ON_STOPPED, CC_CONFIG) as agent:
        assert agent == ("detached", "the-launcher")

    assert builds.on_computer == [] and builds.attached == [True]
    assert "idle=detached reason=cli_off_computer kind=CC thread_id=t-1" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "config"),
    [(CC_ROW, CC_CONFIG), (CC_ROW, API_CONFIG), (ROW, CC_CONFIG)],
    ids=["cli-on-the-computer", "not-admitted", "api-thread"],
)
async def test_anything_else_is_summarized_on_the_workspaces_computer(builds, row, config):
    async with _summary_agent(row, SimpleNamespace(route="route", **vars(ON_STOPPED)), config) as agent:
        assert agent == "full"

    assert builds.on_computer == [config.compaction] and builds.attached == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("launcher", [None, "the-launcher"], ids=["on-the-computer", "detached"])
async def test_a_claude_code_firing_not_due_touches_no_computer(builds, launcher):
    """Its checkpoint says so before either build: a start for it would keep
    the computer up a whole idle timeout for nothing."""
    builds.launcher, builds.due.side_effect = launcher, _Skip("skip", "request_changed")
    with pytest.raises(_Skip):
        async with _summary_agent(CC_ROW, ON_STOPPED, CC_CONFIG):
            pass

    assert builds.on_computer == [] and builds.attached == []


@pytest.fixture
def session_at(monkeypatch):
    """A Claude Code thread's checkpoint holding ``values``, as ``_session_due`` reads it."""
    from langgraph.checkpoint.memory import InMemorySaver

    from harness.agent.claude_code.runtime import session_graph

    saver = InMemorySaver()
    monkeypatch.setattr("src.server.utils.checkpoint_helpers.get_checkpointer", lambda: saver)

    async def write(values: dict) -> dict:
        written = await session_graph(saver).aupdate_state({"configurable": {"thread_id": "t-1"}}, values, as_node="model")
        return {**CC_ROW, "base_checkpoint_id": written["configurable"]["checkpoint_id"]}

    return write


def _cc_config(model: str = "claude-sonnet-5-6"):
    from src.llms.claude_code import ClaudeCodeTarget

    return SimpleNamespace(compaction=CompactionConfig(), llm_client=ClaudeCodeTarget(model=model))


SESSION = {"session_id": "s-1", "entries": [], "pinned": {"system_prompt": "p", "tools": []}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "due", "reason"),
    [("claude-opus-5-6", True, "request_changed"), ("claude-sonnet-5-6", False, "under_cold"), ("claude-sonnet-5-6", True, None)],
    ids=["model-changed", "not-due", "due"],
)
async def test_a_claude_code_firing_is_judged_on_its_checkpoint_and_the_users_settings(
    session_at, monkeypatch, model, due, reason
):
    from langchain_core.messages import AIMessage, HumanMessage

    from harness.agent.claude_code.compaction import CompactionRules

    monkeypatch.setattr(CompactionRules, "idle_plan", lambda self, records: (due, "under_cold" if not due else "cold"))
    row = await session_at({
        "messages": [HumanMessage("hi", id="h"), AIMessage("hello", id="a")],
        "claude_session": [SESSION],
        "_claude_code_rules": {"model": "claude-sonnet-5-6", "effort": None, "at": 1.0},
    })

    if reason is None:
        await handler._session_due(row, _cc_config(model))
        return
    with pytest.raises(_Skip) as skip:
        await handler._session_due(row, _cc_config(model))
    assert skip.value.reason == reason


@pytest.mark.asyncio
async def test_a_claude_code_firing_reads_the_sessions_pin_in_the_threads_scope(session_at):
    """As its arm and its turn start do: an unchanged bot's session is not
    due a move, one whose switches changed since is."""
    from langchain_core.messages import AIMessage, HumanMessage

    from harness.agent.prompts import release
    from harness.agent.subagents.ceiling import ToolCeiling
    from src.server.services.agent_profiles import TurnScope

    bot = TurnScope(None, ToolCeiling.of(["web"], None))
    with bot.bound():
        recorded = release.configuration()
    stamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    usage = {"input_tokens": 10, "cache_read_input_tokens": 990, "cache_creation_input_tokens": 0, "output_tokens": 0,
             "cache_creation": {"ephemeral_1h_input_tokens": 10}}
    pin = {"system_prompt": "p", "tools": [], "source_digest": release.source_digest(),
           "prompt_version": release.prompt_version(), "configuration": recorded}
    row = await session_at({
        "messages": [HumanMessage("hi", id="h"), AIMessage("hello", id="a")],
        "claude_session": [{"session_id": "s-1", "pinned": pin,
                            "entries": [{"type": "assistant", "timestamp": stamp, "message": {"usage": usage}}]}],
        "_claude_code_rules": {"model": "claude-sonnet-5-6", "effort": None, "at": 1.0},
    })

    with pytest.raises(_Skip) as skip:
        await handler._session_due(row, _cc_config(), scope=bot)
    assert skip.value.reason != "reconfigured"
    await handler._session_due(row, _cc_config())


@pytest.mark.asyncio
async def test_the_detached_agent_compacts_on_the_sessions_pin_and_writes_with_no_step_to_follow(monkeypatch):
    """Read and written through the session graph, its compaction on a spec
    that knows no build's pin, by the turn's rules, pointing at the
    transcript the workspace's computer serves."""
    from langchain_core.messages import AIMessage, HumanMessage
    from langgraph.checkpoint.memory import InMemorySaver

    from harness.agent.claude_code.runtime import session_graph
    from harness.config.agent import CompactionConfig
    from src.llms.claude_code import ClaudeCodeTarget
    from src.server.services.livefs.history_files import ComputerHistory

    saver = InMemorySaver()
    pinned = {"system_prompt": "p", "tools": [], "source_digest": "d", "prompt_version": 1}
    base = await session_graph(saver).aupdate_state(
        {"configurable": {"thread_id": "t-1"}},
        {"messages": [HumanMessage("hi", id="h"), AIMessage("hello", id="a")],
         "claude_session": [{"session_id": "s-1", "entries": [], "pinned": pinned}]},
        as_node="model",
    )
    history = ComputerHistory("c-1", [("ws-1", "ws")])
    monkeypatch.setattr("src.server.utils.checkpoint_helpers.get_checkpointer", lambda: saver)
    monkeypatch.setattr("src.server.handlers.thread_maintenance._previous_run", AsyncMock(return_value=None))
    monkeypatch.setattr("src.server.database.conversation.threads_read.get_thread_metadata", AsyncMock(return_value={}))
    monkeypatch.setattr("src.server.services.livefs.history_files.computer_history", AsyncMock(return_value=history))
    monkeypatch.setattr(
        "src.server.services.shared_workspaces.turn.TurnIdentity.of",
        AsyncMock(return_value=SimpleNamespace(sender="u-1", recorded_as="u-1")),
    )
    advance = AsyncMock(return_value=True)
    monkeypatch.setattr("src.server.database.conversation.threads_write.advance_thread_checkpoint_id", advance)
    config = SimpleNamespace(compaction=CompactionConfig(), llm_client=ClaudeCodeTarget(model="claude-sonnet-5-6"))
    thread = SimpleNamespace(
        meta={"workspace_id": "ws-0", "bot_chat_id": None, "workspace_shared_at": None},
        route=SimpleNamespace(owner_id="u-1"), computer={"computer_id": "c-1"}, runs_in="ws-1"
    )
    launcher = object()

    agent = await handler._detached_agent(
        {**CC_ROW, "base_checkpoint_id": base["configurable"]["checkpoint_id"]}, thread, config, launcher
    )

    assert [m.id for m in agent.messages] == ["h", "a"] and agent.claude_code and agent.workspace_id == "ws-0"
    rules = agent.graph.compaction
    assert rules.workspace_id == "ws-1" and rules.idle_tokens == CompactionConfig().idle_tokens
    assert rules.backend.transcripts.home is history and rules.backend.transcripts.shell is False
    turn = agent.graph.turn({"configurable": {"thread_id": "t-1"}})
    assert turn.launcher is launcher and turn.identity == "u-1" and turn.spec.builds_pin is False
    assert turn.spec.model == "claude-sonnet-5-6"

    assert await agent.write({"ui": [{"type": "ui", "id": "u-1", "name": "context_window", "props": {}}]}, "idle_compact")
    written = advance.await_args.kwargs["to_checkpoint_id"]
    after = await session_graph(saver).aget_state({"configurable": {"thread_id": "t-1", "checkpoint_id": written}})
    assert after.next == () and after.values["claude_session"]["pinned"] == pinned
