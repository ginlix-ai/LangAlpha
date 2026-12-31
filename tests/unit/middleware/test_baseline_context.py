"""Settled contracts of the per-thread runtime-context baseline.

Four things here are load-bearing enough to pin.

The block must be byte-identical across the calls of one turn, because that is
the whole reason a cache breakpoint can sit on it; a mid-turn agent.md write
must not move it. The epoch must rebuild on compaction and only on compaction,
because compaction is the one event that can drop the block out of the model's
retained history. A cross-writer change must reach the model as a durable row
with a diff, written into history since the block itself never gets edited. And
the wire must carry exactly four Anthropic breakpoints, which is the whole
budget, with the fourth on the last row in history rather than on anything
this call will drop.

The fifth is a regression: the ``<user_profile>`` component carries steering
(the locale language rule, the HTML output routing, the profile file table),
not just identity, and it has to keep rendering now that the middleware that
used to own it is gone.

The sixth is the same four contracts reached from a different kind of source.
The MCP roster and the skills manifest are harness-authored text rather than
files, and they were appended to the system message per call until they moved
in here, so they are pinned to freeze and to file rows the way a file does.
"""

from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from langchain.agents.middleware.types import ModelRequest, ModelResponse
from langchain_anthropic.chat_models import ChatAnthropic
from langchain_anthropic.middleware import AnthropicPromptCachingMiddleware
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.tools import tool

from harness.agent.tools.context_file_policy import MAX_AGENT_MD_SIZE
from harness.agent.middleware.runtime_context import (
    ENVELOPE_OPEN,
    HARNESS_BLOCKS,
    RUNTIME_UPDATE_KEY,
    BaselineContextMiddleware,
    BaselineEpoch,
    BaselineSources,
    FrozenPromptMiddleware,
    MemoryTierSource,
    Observations,
    RowCarrierMiddleware,
    TurnContextMiddleware,
    advance_epoch,
    is_runtime_update_message,
    runtime_update_from_message,
)
from harness.agent.middleware.runtime_context.baseline import _workspace_block
from harness.agent.middleware.runtime_context.changes import render_diff, sha256_text
from harness.agent.middleware.runtime_context.durable import (
    DurableUpdate,
    build_update_message,
)
from harness.agent.middleware.runtime_context.epoch import (
    ANALYST_MACHINE,
    HOME_MACHINE,
    HOSTED,
    MAC_TOOLS,
    MemoRef,
    MACHINE_PHRASES,
    MOVED,
    GROWING_MEMORY,
    OTHER_COMPUTERS,
    Workspace,
)
from harness.agent.middleware.runtime_context.harness_blocks import (
    harness_update_kind,
)
from harness.agent.middleware.runtime_context.profile import ProfileSnapshot, ProfileSwitches
from harness.core.paths import (
    MEMORY_INDEX_FILENAME,
    MEMORY_USER_DIR,
    WorkspaceLayout,
)

STATE_BASELINE = "runtime_baseline"

NOW = datetime(2026, 4, 5, 19, 42, tzinfo=UTC)

#: Holdings, watchlists, the investment profile, the preferred market and the
#: trading rules are finance's profile lines.
finance = pytest.mark.pack("finance")


def _unrendered(epoch: BaselineEpoch) -> dict[str, str]:
    """A block renderer for an epoch no thinking is bound to, which never states a section."""
    return {}


def _rows(update: dict) -> list:
    """The durable rows a turn-boundary read wrote into history."""
    return [m for m in update.get("messages") or [] if is_runtime_update_message(m)]


async def _turn_row() -> list:
    """The turn's anchor, written by the middleware that runs before this one."""
    written = await TurnContextMiddleware(
        now=datetime(2026, 4, 5, 19, 42, tzinfo=UTC), preferred_market="US"
    ).abefore_agent({})
    return _rows(written or {})


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _session(agent_md: str | None = "# Notes\nalpha", writer: dict | None = None):
    """A session whose sandbox answers one agent.md read; no cache in between."""
    session = MagicMock()
    _set_agent_md(session, agent_md)
    session.take_agent_md_writer = MagicMock(side_effect=[writer, None, None, None])
    session.conversation_id = "ws-test"
    return session


def _set_agent_md(session, agent_md, *, error: Exception | None = None) -> None:
    session.sandbox.normalize_path = MagicMock(side_effect=lambda p: f"/home/workspace/{p}")
    if error is not None:
        session.sandbox.aread_file_text = AsyncMock(side_effect=error)
    else:
        session.sandbox.aread_file_text = AsyncMock(return_value=agent_md)


def _middleware(session=None, **kwargs) -> BaselineContextMiddleware:
    kwargs.setdefault("guidance", "lean")
    return BaselineContextMiddleware(session=session, **kwargs)


_MEMORY_DISPLAY = {
    "user": f"{MEMORY_USER_DIR}/{MEMORY_INDEX_FILENAME}",
    "workspace": f"{WorkspaceLayout.MEMORY_DIR}/{MEMORY_INDEX_FILENAME}",
}


def _sources(store, *, memory: dict | None = None) -> BaselineSources:
    """The store-backed tiers, wired the way the agent build wires them."""
    return BaselineSources(
        store=store,
        memory={
            tier: MemoryTierSource(
                namespace_factory=(lambda ns=ns: ns),
                display_path=_MEMORY_DISPLAY[tier],
            )
            for tier, ns in (memory or {}).items()
        },
    )


def _request(state: dict, model=None, tools=None, rows=None) -> ModelRequest:
    return ModelRequest(
        model=model if model is not None else MagicMock(spec=ChatAnthropic),
        messages=[HumanMessage(content="What moved today?"), *(rows or [])],
        system_prompt="Static system prompt.",
        state=state,
        tools=tools or [],
    )


async def _render(mw: BaselineContextMiddleware, state: dict) -> SystemMessage:
    captured: dict = {}

    async def handler(request: ModelRequest) -> ModelResponse:
        captured["request"] = request
        return MagicMock()

    await mw.awrap_model_call(_request(state), handler)
    return captured["request"].system_message


def _text(system_message: SystemMessage) -> str:
    """The system message's blocks as one string, not as a repr of the list."""
    return "\n".join(b["text"] for b in system_message.content)


def _compaction_event(anchor: str, cutoff: int = 12) -> dict:
    summary = HumanMessage(content="[Context Summary] ...", id=f"sum-{anchor}")
    return {
        "cutoff_index": cutoff,
        "anchor_message_id": anchor,
        "summary_message": summary,
        "file_path": None,
    }


# ---------------------------------------------------------------------------
# The block is frozen for the turn
# ---------------------------------------------------------------------------


class TestTheBlockIsFrozenForTheTurn:
    @pytest.mark.asyncio
    async def test_byte_identical_across_calls_when_agent_md_changes_mid_turn(self):
        """A write between two calls of one turn must not move the block.

        This is the contract the cache breakpoint rests on. The old middleware
        re-read agent.md per call, so a write mid-turn re-wrote the whole
        message history behind it.
        """
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)

        first = await _render(mw, state)

        # The agent writes agent.md between the two model calls of this turn.
        _set_agent_md(session, "# Notes\nalpha\nbeta\ngamma")
        second = await _render(mw, state)

        assert first.content == second.content
        assert "beta" not in _text(first)

    @pytest.mark.asyncio
    async def test_the_frozen_block_carries_every_tier_in_a_fixed_order(self):
        store = _store(
            {("u", "memory"): "user index", ("u", "ws", "memory"): "ws index"}
        )
        mw = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Q3 Semis"),
            sources=_sources(
                store,
                memory={
                    "user": ("u", "memory"),
                    "workspace": ("u", "ws", "memory"),
                },
            ),
        )
        state = await mw.abefore_agent({}, None)
        text = _text(await _render(mw, state))

        order = [
            text.index("<workspace"),
            text.index("<user_identity"),
            text.index("<agentmd"),
            text.index("user index"),
            text.index("ws index"),
        ]
        assert order == sorted(order)


def _store(values: dict[tuple[str, ...], str]):
    store = MagicMock()

    async def aget(namespace, key):
        content = values.get(tuple(namespace))
        if content is None:
            return None
        item = MagicMock()
        item.value = {"content": content, "modified_at": "2026-04-05T00:00:00+00:00"}
        return item

    store.aget = AsyncMock(side_effect=aget)
    return store


# ---------------------------------------------------------------------------
# The epoch
# ---------------------------------------------------------------------------


class TestTheEpoch:
    @pytest.mark.asyncio
    async def test_a_compaction_event_rebuilds_exactly_once(self):
        """The epoch follows compaction, and does not fire again on the same event."""
        mw = _middleware(_session("# Notes"))
        first = await mw.abefore_agent({}, None)
        assert first[STATE_BASELINE]["epoch"] == 1

        event = _compaction_event("msg-42")
        second = await mw.abefore_agent({**first, "_summarization_event": event}, None)
        assert second[STATE_BASELINE]["epoch"] == 2
        assert second[STATE_BASELINE]["reason"] == "compaction"

        third = await mw.abefore_agent({**second, "_summarization_event": event}, None)
        assert third is None, "the same compaction event must not rebuild again"

        fourth = await mw.abefore_agent(
            {**second, "_summarization_event": _compaction_event("msg-99")}, None
        )
        assert fourth[STATE_BASELINE]["epoch"] == 3

    @pytest.mark.asyncio
    async def test_accumulated_drift_folds_back_into_the_block(self):
        """The safety valve: a thread that never compacts still folds eventually."""
        mw = _middleware(_session("# Notes"), rebuild_after_updates=2)
        state = await mw.abefore_agent({}, None)
        baseline = {**state[STATE_BASELINE], "drift_updates": 2}

        rebuilt = await mw.abefore_agent({STATE_BASELINE: baseline}, None)

        assert rebuilt[STATE_BASELINE]["epoch"] == 2
        assert rebuilt[STATE_BASELINE]["reason"] == "drift"
        assert rebuilt[STATE_BASELINE]["drift_updates"] == 0

    @pytest.mark.asyncio
    async def test_a_failed_read_keeps_the_previous_text_and_retries_next_turn(self):
        """ "The sandbox did not answer" must never render as "you have no notes"."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        first = await mw.abefore_agent({}, None)

        _set_agent_md(session, None, error=RuntimeError("sandbox down"))
        second = await mw.abefore_agent(
            {**first, "_summarization_event": _compaction_event("msg-1")}, None
        )

        baseline = second[STATE_BASELINE]
        assert baseline["agent_md"]["text"] == "# Notes\nalpha"
        assert baseline["incomplete"] is True

        # The hole forces one more rebuild rather than being frozen in.
        _set_agent_md(session, "# Notes\nrecovered")
        third = await mw.abefore_agent({STATE_BASELINE: baseline}, None)
        assert third[STATE_BASELINE]["agent_md"]["text"] == "# Notes\nrecovered"
        assert third[STATE_BASELINE]["incomplete"] is False

    @pytest.mark.asyncio
    async def test_a_build_that_no_longer_reads_a_source_rebuilds_without_it(self):
        """A thread continued on a build without agent.md must not keep rendering it."""
        with_sandbox = _middleware(_session("# Notes\nalpha"))
        state = await with_sandbox.abefore_agent({}, None)
        assert state[STATE_BASELINE]["agent_md"]["text"] == "# Notes\nalpha"

        without = _middleware(None)
        second = await without.abefore_agent(state, None)
        assert second[STATE_BASELINE]["reason"] == "source_removed"
        assert "agent_md" not in second[STATE_BASELINE]
        assert "<agentmd>" not in _text(await _render(without, {**state, **second}))

        # Settled: the next turn without the source neither rebuilds nor files.
        assert await without.abefore_agent({**state, **second}, None) is None

    @pytest.mark.asyncio
    async def test_the_first_model_call_opens_the_turn_when_the_entry_hook_did_not_run(self):
        """A resumed interrupt skips the entry node; the boundary read runs on the first model hook instead."""
        mw = _middleware(_session("# Notes"))
        written = await mw.abefore_model({}, None)
        assert written[STATE_BASELINE]["reason"] == "first_turn"
        assert await mw.abefore_model(written, None) is None

        opened = _middleware(_session("# Notes"))
        await opened.abefore_agent({}, None)
        assert await opened.abefore_model({}, None) is None

    @pytest.mark.asyncio
    async def test_a_rebuild_blind_to_the_profile_still_retires_rows_about_other_sources(self):
        """Only a row about the carried source is still right after the rebuild."""
        session = _session("# Notes\nalpha")
        profile = {"name": "Ada", "timezone": "UTC", "locale": "en-US"}
        counts = {"portfolio_count": 2}
        first = _middleware(session, user_profile=profile, user_data_counts=counts)
        state = await first.abefore_agent({}, None)
        _set_agent_md(session, "# Notes\nalpha\nbeta")
        second = await first.abefore_agent(state, None)
        assert [runtime_update_from_message(m).kind for m in _rows(second)] == ["agent_md_changed"]

        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        blind = _middleware(session, user_profile=None, user_data_counts=None)
        third = await blind.abefore_agent({**state, **second, "_summarization_event": event}, None)
        assert third[STATE_BASELINE]["incomplete"] is False
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert "still_in_force" not in rows[0].provenance
        assert "The exception" not in _rows(third)[0].content

    @pytest.mark.asyncio
    async def test_a_blind_rebuild_retires_the_other_rows_and_names_the_exception(self):
        """An agent.md row and a profile row in view; only the profile read failed."""
        session = _session("# Notes\nalpha")
        profile = {"name": "Ada", "timezone": "Asia/Hong_Kong", "locale": "en-US"}
        first = _middleware(session, user_profile=profile, user_data_counts={"portfolio_count": 2})
        state = await first.abefore_agent({}, None)
        _set_agent_md(session, "# Notes\nalpha\nbeta")
        moved = _middleware(
            session, user_profile={**profile, "locale": "en-GB"}, user_data_counts={"portfolio_count": 2}
        )
        second = await moved.abefore_agent(state, None)
        assert sorted(runtime_update_from_message(m).kind for m in _rows(second)) == [
            "agent_md_changed", "profile_changed",
        ]

        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        blind = _middleware(session, user_profile=None, user_data_counts=None)
        third = await blind.abefore_agent({**state, **second, "_summarization_event": event}, None)
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert "1 earlier change row(s) folded in" in rows[0].text
        assert rows[0].provenance["still_in_force"] == ["<user_profile> and <user_identity>"]
        assert "The exception is a row about <user_profile>" in _rows(third)[0].content
        # The identity block rides the same read, so it is carried too.
        assert third[STATE_BASELINE]["identity"]["timezone"] == "Asia/Hong_Kong"

    @pytest.mark.asyncio
    async def test_an_incomplete_rebuild_still_retires_rows_about_the_sources_it_read(self):
        """agent.md is down but the profile was read: the profile row is folded in now,
        and waiting for the retry would keep it in force for as long as agent.md stays down."""
        session = _session("# Notes\nalpha")
        profile = {"name": "Ada", "timezone": "UTC", "locale": "en-US"}
        first = _middleware(session, user_profile=profile, user_data_counts={"portfolio_count": 2})
        state = await first.abefore_agent({}, None)
        moved = _middleware(
            session, user_profile={**profile, "locale": "en-GB"}, user_data_counts={"portfolio_count": 2}
        )
        second = await moved.abefore_agent(state, None)
        assert [runtime_update_from_message(m).kind for m in _rows(second)] == ["profile_changed"]

        _set_agent_md(session, None, error=RuntimeError("sandbox down"))
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        third = await moved.abefore_agent({**state, **second, "_summarization_event": event}, None)
        assert third[STATE_BASELINE]["incomplete"] is True
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert "still_in_force" not in rows[0].provenance

    @pytest.mark.asyncio
    async def test_an_incomplete_rebuild_leaves_the_retained_rows_in_force(self):
        """The old copy was carried forward, so the row describing the file is still right."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        first = await mw.abefore_agent({}, None)
        _set_agent_md(session, "# Notes\nalpha\nbeta")
        second = await mw.abefore_agent(first, None)
        assert len(_rows(second)) == 1

        _set_agent_md(session, None, error=RuntimeError("sandbox down"))
        event = {**_compaction_event("msg-1"), "cutoff_index": 0, "anchor_message_id": None}
        third = await mw.abefore_agent({**first, **second, "_summarization_event": event}, None)
        assert third[STATE_BASELINE]["incomplete"] is True
        assert _rows(third) == []

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        fourth = await mw.abefore_agent(
            {**first, **second, "_summarization_event": event, STATE_BASELINE: third[STATE_BASELINE]},
            None,
        )
        assert fourth[STATE_BASELINE]["incomplete"] is False
        assert [runtime_update_from_message(m).kind for m in _rows(fourth)] == ["baseline_rebuilt"]


# ---------------------------------------------------------------------------
# Cross-writer change detection
# ---------------------------------------------------------------------------


class TestCrossWriterChanges:
    @pytest.mark.asyncio
    async def test_a_changed_agent_md_writes_one_row_into_history(self):
        """The row is a message, so it keeps the place in time it was observed."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        session.take_agent_md_writer = MagicMock(
            side_effect=[{"writer": "subagent:research", "at": "2026-04-05"}, None]
        )
        second = await mw.abefore_agent(state, None)

        rows = _rows(second)
        assert len(rows) == 1
        message = rows[0]
        assert "+beta" in message.content

        stamped = message.additional_kwargs[RUNTIME_UPDATE_KEY]
        assert stamped["kind"] == "agent_md_changed"
        assert stamped["schema_version"] == 1
        assert stamped["provenance"]["source"] == "sandbox"
        assert stamped["provenance"]["path"] == "/agent.md"
        assert stamped["provenance"]["writer"] == "subagent:research"
        datetime.fromisoformat(stamped["created_at"])

        # And it reads back as the row it was written from.
        row = runtime_update_from_message(message)
        assert row.kind == "agent_md_changed"
        assert "+beta" in row.text

        # The frozen block is untouched; only history grew.
        assert second[STATE_BASELINE]["agent_md"]["text"] == "# Notes\nalpha"
        assert second[STATE_BASELINE]["epoch"] == 1
        assert second[STATE_BASELINE]["drift_updates"] == 1

    @pytest.mark.asyncio
    async def test_agent_md_is_named_by_the_absolute_path_the_file_tools_print(self):
        """``/agent.md`` reads from the filesystem root in Bash and code, so
        the block and its rows name the file where it sits, as Write and Glob
        print it."""
        session = _session("# Notes\nalpha")
        session.sandbox.normalize_path = MagicMock(
            side_effect=lambda p: f"/home/workspace/research/./{p}"
        )
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)
        assert '<agentmd path="/home/workspace/research/agent.md">' in _text(
            await _render(mw, state)
        )

        session.sandbox.aread_file_text = AsyncMock(return_value="# Notes\nalpha\nbeta")
        row = _rows(await mw.abefore_agent(state, None))[0]
        assert "/home/workspace/research/agent.md (frozen copy)" in row.content
        assert " /agent.md" not in row.content
        # Provenance keeps the file's identity, not where it sits.
        assert row.additional_kwargs[RUNTIME_UPDATE_KEY]["provenance"]["path"] == "/agent.md"

    @pytest.mark.asyncio
    async def test_an_epoch_frozen_with_the_virtual_path_keeps_it_until_rebuilt(self):
        """The block is byte-stable for its epoch, so one frozen before agent.md
        was named absolute renders as it did; rows file against it as usual."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)
        baseline = state[STATE_BASELINE]
        state = {
            **state,
            STATE_BASELINE: {**baseline, "agent_md": {**baseline["agent_md"], "path": "/agent.md"}},
        }
        assert '<agentmd path="/agent.md">' in _text(await _render(mw, state))

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        second = await mw.abefore_agent(state, None)
        assert second[STATE_BASELINE]["epoch"] == baseline["epoch"]
        assert "/home/workspace/agent.md (this row)" in _rows(second)[0].content

    @pytest.mark.asyncio
    async def test_an_unchanged_source_emits_nothing_on_the_next_turn(self):
        mw = _middleware(_session("# Notes\nalpha"))
        state = await mw.abefore_agent({}, None)
        assert await mw.abefore_agent(state, None) is None

    @pytest.mark.asyncio
    async def test_the_same_change_is_not_re_emitted_every_turn(self):
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        second = await mw.abefore_agent(state, None)
        assert len(_rows(second)) == 1

        third = await mw.abefore_agent({**state, **second}, None)
        assert third is None

    @pytest.mark.asyncio
    async def test_a_memory_tier_change_names_its_tier_and_the_store(self):
        values = {("u", "memory"): "index v1"}
        store = _store(values)
        mw = _middleware(
            None,
            sources=_sources(store, memory={"user": ("u", "memory")}),
        )
        state = await mw.abefore_agent({}, None)

        values[("u", "memory")] = "index v2"
        second = await mw.abefore_agent(state, None)

        row = runtime_update_from_message(_rows(second)[0])
        assert row.kind == "memory_changed:user"
        assert row.provenance == {
            "source": "store",
            "tier": "user",
            "modified_at": "2026-04-05T00:00:00+00:00",
        }

    @pytest.mark.asyncio
    async def test_a_rebuild_that_folds_one_memory_tier_names_the_other_as_the_exception(self):
        """Both tiers share one tag; the row that keeps the failed tier's update
        in force has to say which tier, or the folded one reads as still open."""
        values = {("u", "memory"): "user v1", ("w", "memory"): "workspace v1"}
        down: set = set()
        store = MagicMock()

        async def aget(namespace, key):
            if tuple(namespace) in down:
                raise RuntimeError("store down")
            item = MagicMock()
            item.value = {"content": values[tuple(namespace)], "modified_at": "2026-04-05T00:00:00+00:00"}
            return item

        store.aget = AsyncMock(side_effect=aget)
        mw = _middleware(
            None,
            sources=_sources(store, memory={"user": ("u", "memory"), "workspace": ("w", "memory")}),
        )
        state = await mw.abefore_agent({}, None)
        values[("u", "memory")] = "user v2"
        values[("w", "memory")] = "workspace v2"
        second = await mw.abefore_agent(state, None)
        assert sorted(runtime_update_from_message(m).kind for m in _rows(second)) == [
            "memory_changed:user",
            "memory_changed:workspace",
        ]

        down.add(("w", "memory"))
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        third = await mw.abefore_agent({**state, **second, "_summarization_event": event}, None)
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert rows[0].provenance["still_in_force"] == ["<memory> for the workspace tier"]

    @pytest.mark.asyncio
    async def test_a_carried_exception_outlives_the_compaction_that_took_its_row(self):
        """A compaction that keeps the rebuilt row but takes the change row it
        kept in force leaves that row as the only word on the unread tier; the
        next rebuild that still cannot read it has to carry the exception on."""
        values = {("u", "memory"): "user v1", ("w", "memory"): "workspace v1"}
        down: set = set()
        store = MagicMock()

        async def aget(namespace, key):
            if tuple(namespace) in down:
                raise RuntimeError("store down")
            item = MagicMock()
            item.value = {"content": values[tuple(namespace)], "modified_at": "2026-04-05T00:00:00+00:00"}
            return item

        store.aget = AsyncMock(side_effect=aget)
        mw = _middleware(
            None,
            sources=_sources(store, memory={"user": ("u", "memory"), "workspace": ("w", "memory")}),
        )
        state = await mw.abefore_agent({}, None)
        values[("u", "memory")] = "user v2"
        values[("w", "memory")] = "workspace v2"
        second = await mw.abefore_agent(state, None)
        assert sorted(runtime_update_from_message(m).kind for m in _rows(second)) == [
            "memory_changed:user",
            "memory_changed:workspace",
        ]

        down.add(("w", "memory"))
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        third = await mw.abefore_agent({**state, **second, "_summarization_event": event}, None)
        rebuilt = [runtime_update_from_message(m) for m in _rows(third)]
        assert rebuilt[0].provenance["carried"] == ["memory_changed:workspace"]

        # The next compaction takes both change rows and keeps the rebuilt row.
        event = {**_compaction_event("a2"), "cutoff_index": 2, "anchor_message_id": None}
        history = {"messages": [*_rows(second), *_rows(third)], "_summarization_event": event}
        fourth = await mw.abefore_agent({**state, **third, **history}, None)
        rows = [runtime_update_from_message(m) for m in _rows(fourth)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert rows[0].provenance["still_in_force"] == ["<memory> for the workspace tier"]

        # Once the tier reads again the exception is folded and the row says so.
        down.clear()
        event = {**_compaction_event("a3"), "cutoff_index": 2, "anchor_message_id": None}
        history = {"messages": [*_rows(second), *_rows(fourth)], "_summarization_event": event}
        fifth = await mw.abefore_agent({**state, **fourth, **history}, None)
        rows = [runtime_update_from_message(m) for m in _rows(fifth)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert "still_in_force" not in rows[0].provenance

    @pytest.mark.asyncio
    async def test_the_writer_stamp_labels_one_change_only(self):
        """A local stamp left in place would label a later foreign write too."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        session.take_agent_md_writer = MagicMock(side_effect=[{"writer": "user"}, None])
        first = await mw.abefore_agent(state, None)
        assert runtime_update_from_message(_rows(first)[0]).provenance["writer"] == "user"

        _set_agent_md(session, "# Notes\nalpha\nbeta\ngamma")
        second = await mw.abefore_agent({**state, **first}, None)
        assert "writer" not in runtime_update_from_message(_rows(second)[0]).provenance

    def test_a_wholesale_rewrite_says_so_instead_of_shipping_a_second_copy(self):
        old = "\n".join(f"old line {i}" for i in range(200))
        new = "\n".join(f"new line {i}" for i in range(200))
        assert "rewritten" in render_diff(old, new, "/agent.md")

    def test_a_wide_diff_falls_back_to_the_rewrite_notice(self):
        """A one-line file diffs as three lines that carry the whole file twice."""
        old = "x" * 3000
        new = "x" * 2999 + "y"
        text = render_diff(old, new, "/agent.md")
        assert "rewritten" in text
        assert len(text) < 200

    def test_a_long_diff_is_capped_with_a_note(self):
        old = "\n".join(f"line {i}" for i in range(60))
        new = "\n".join(f"line {i}" + (" edited" if i % 2 else "") for i in range(60))
        text = render_diff(old, new, "/agent.md")
        assert "more diff lines" in text
        assert len(text.splitlines()) <= 61

    def test_returning_to_the_baseline_value_still_files_a_row(self):
        """Otherwise a now-wrong "changed" notice stands for the rest of the epoch."""
        from harness.agent.middleware.runtime_context.changes import SourceRead

        epoch = BaselineEpoch.from_state(
            {
                "agent_md": {"text": "original", "sha256": sha256_text("original")},
                "observed": {"agent_md": sha256_text("edited")},
            }
        )
        read = SourceRead(
            kind="agent_md",
            update_kind="agent_md_changed",
            path="/agent.md",
            text="original",
        )
        advanced, updates = advance_epoch(
            epoch, Observations(now=NOW, reads=(read,)), _unrendered
        )

        assert len(updates) == 1
        assert "matches its frozen copy again" in updates[0].text
        assert advanced is not None
        assert advanced.cursor.observed["agent_md"] == sha256_text("original")

    def test_a_change_past_the_cut_does_not_show_the_hidden_part(self):
        """The row is diffed against the file as cut, so what the cut hides
        never arrives through the side door of a change row."""
        from harness.agent.middleware.runtime_context.changes import SourceRead
        from harness.agent.tools.context_file_policy import AGENT_MD, visible

        shown = "kept line\n" * (MAX_AGENT_MD_SIZE // 10)
        before = shown + "hidden before\n" * 50
        after = shown + "hidden after\n" * 50
        epoch = BaselineEpoch.from_state(
            {"agent_md": {"text": visible(AGENT_MD, before), "sha256": sha256_text(before)}}
        )
        read = SourceRead(
            kind="agent_md",
            update_kind="agent_md_changed",
            path="/agent.md",
            text=after,
            cap=AGENT_MD,
        )
        _advanced, updates = advance_epoch(
            epoch, Observations(now=NOW, reads=(read,)), _unrendered
        )

        assert len(updates) == 1
        assert "changed past the part shown in its frozen copy" in updates[0].text
        assert "hidden" not in updates[0].text


# ---------------------------------------------------------------------------
# Supersession is chronology
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Mover:
    """One profile field moving between turns: where it is kept, its value
    before and after, how the block shows each, and the line a row states."""

    where: str
    key: str
    before: Any
    after: Any
    frozen: str
    moved: str
    line: str

    def apply(self, profile: dict, counts: dict) -> tuple[dict, dict]:
        if self.where == "user_profile":
            return {**profile, self.key: self.after}, counts
        return profile, {**counts, self.key: self.after}

    def stored(self, state: dict) -> Any:
        return state[STATE_BASELINE]["profile"][self.where][self.key]


#: A base field, and a finance line, so the rule is pinned in either session.
MOVERS = [
    pytest.param(
        _Mover(
            "user_profile", "timezone", "Europe/Paris", "America/New_York",
            "**Timezone**: Europe/Paris", "**Timezone**: America/New_York",
            "Timezone: America/New_York (the frozen block says Europe/Paris)",
        ),
        id="timezone",
    ),
    pytest.param(
        _Mover(
            "user_data_counts", "portfolio_count", 2, 7,
            "Portfolio: 2 holding(s)", "Portfolio: 7 holding(s)",
            "Portfolio holdings: 7 (the frozen block says 2)",
        ),
        id="holdings",
        marks=finance,
    ),
]


class TestProfileFollowsTheGoldenRule:
    """The profile is frozen into the epoch; a change is a row, never a re-render.

    Holdings, watchlists and preferences move underneath a thread from the
    platform side. If the block re-rendered them per turn, every change would
    rewrite the cached prefix. So the block keeps the epoch's snapshot and a
    `profile_changed` row carries the delta until compaction catches the block
    up.
    """

    PROFILE = {
        "name": "Ada",
        "timezone": "Europe/Paris",
        "locale": "fr-FR",
        "agent_preference": {"output_format": ["visual"]},
    }
    COUNTS = {"portfolio_count": 2, "watchlist_summary": "1:5", "prefs_set": True}

    def _turn(self, profile: dict, counts: dict) -> BaselineContextMiddleware:
        # A new instance per turn, as the server builds one per request with
        # that request's snapshot of the profile.
        return _middleware(
            _session("# Notes"),
            user_profile=profile,
            user_data_counts=counts,
        )

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_the_block_keeps_the_frozen_profile_when_the_next_turn_differs(self, mover):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        assert mover.stored(state) == mover.before

        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        merged = {**state, **second}
        text = _text(await _render(later, merged))

        assert mover.frozen in text
        assert mover.moved not in text
        assert second[STATE_BASELINE]["epoch"] == 1

    @pytest.mark.asyncio
    async def test_a_moved_profile_writes_one_row_with_the_delta(self):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)

        later = self._turn(
            {**self.PROFILE, "timezone": "America/New_York", "locale": "en-GB"}, self.COUNTS
        )
        second = await later.abefore_agent(state, None)

        rows = _rows(second)
        assert len(rows) == 1
        row = runtime_update_from_message(rows[0])
        assert row.kind == "profile_changed"
        assert row.provenance == {"source": "platform", "tier": "profile"}
        assert "Timezone: America/New_York (the frozen block says Europe/Paris)" in row.text
        assert "Locale: en-GB (the frozen block says fr-FR)" in row.text
        assert "Name:" not in row.text
        assert (
            "The user's profile changed after the copies in <user_profile> and <user_identity> were frozen"
            in rows[0].content
        )

        # Reported once: the same profile on the following turn is silent.
        merged = {**state, **second}
        assert await later.abefore_agent(merged, None) is None

    @finance
    @pytest.mark.asyncio
    async def test_moved_holdings_and_watchlists_are_lines_of_the_one_row(self):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)

        later = self._turn(
            {**self.PROFILE, "timezone": "America/New_York"},
            {**self.COUNTS, "portfolio_count": 7, "watchlist_summary": "2:9"},
        )
        second = await later.abefore_agent(state, None)

        rows = _rows(second)
        assert len(rows) == 1
        row = runtime_update_from_message(rows[0])
        assert row.kind == "profile_changed"
        assert row.provenance == {"source": "platform", "tier": "profile"}
        assert "Timezone: America/New_York (the frozen block says Europe/Paris)" in row.text
        assert "Portfolio holdings: 7 (the frozen block says 2)" in row.text
        assert "Watchlists: 2 list(s) with 9 symbol(s) (the frozen block says 1 list(s) with 5 symbol(s))" in row.text
        assert "Name:" not in row.text
        assert (
            "The user's profile changed after the copies in <user_profile> and <user_identity> were frozen"
            in rows[0].content
        )

        # Reported once: the same profile on the following turn is silent.
        merged = {**state, **second}
        assert await later.abefore_agent(merged, None) is None

    @pytest.mark.asyncio
    async def test_a_preference_change_names_only_that_key(self):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(
            {**self.PROFILE, "agent_preference": {"output_format": ["text", "visual"], "tone": "terse"}},
            self.COUNTS,
        )
        row = runtime_update_from_message(_rows(await later.abefore_agent(state, None))[0])
        assert "Preference output_format: text, visual (the frozen block says visual)" in row.text
        assert "Preference tone: terse (not in the frozen block)" in row.text
        assert "Timezone" not in row.text

    @pytest.mark.asyncio
    async def test_a_list_preference_reads_as_a_list_in_words(self):
        state = await self._turn(
            {**self.PROFILE, "agent_preference": {"avoid": ["jargon"]}}, self.COUNTS
        ).abefore_agent({}, None)
        later = self._turn(
            {**self.PROFILE, "agent_preference": {"avoid": ["jargon", "emoji"], "tone": ""}},
            self.COUNTS,
        )
        row = runtime_update_from_message(_rows(await later.abefore_agent(state, None))[0])
        assert "Preference avoid: jargon, emoji (the frozen block says jargon)" in row.text
        # A key holding nothing has no line in the block, so no row either.
        assert "Preference tone" not in row.text

    @pytest.mark.asyncio
    async def test_the_depth_guidance_is_worded_for_the_role(self):
        """Home's research is often a hand-off, so its block says so."""
        profile = {**self.PROFILE, "agent_preference": {"research_depth": "light"}}
        texts = {}
        for role in ("analyst", "chief_of_staff"):
            mw = _middleware(
                _session("# Notes"), user_profile=profile, user_data_counts=self.COUNTS, role=role
            )
            texts[role] = _text(await _render(mw, await mw.abefore_agent({}, None)))
        assert "offer the full research rather than starting it unasked" in texts["analyst"]
        assert "offer the hand-off to an analyst" in texts["chief_of_staff"]

    def test_a_preference_field_is_its_line_in_the_block(self):
        fields = ProfileSnapshot(
            {"agent_preference": {"avoid": ["jargon", "emoji"], "flag": False, "none": [], "blank": ""}}
        ).fields()
        assert {k: v for k, v in fields.items() if k.startswith("Preference")} == {
            "Preference avoid": "jargon, emoji",
            "Preference flag": "False",
        }

    INVESTMENT = {
        "investor_type": "individual",
        "risk_level": "moderate",
        "markets": ["us", "hk"],
        "sectors": ["technology"],
    }

    @finance
    @pytest.mark.asyncio
    async def test_an_investment_profile_change_names_only_that_key(self):
        state = await self._turn(
            {**self.PROFILE, "investment_profile": self.INVESTMENT}, self.COUNTS
        ).abefore_agent({}, None)
        moved = {**self.INVESTMENT, "markets": ["us"], "horizon": "years"}
        del moved["investor_type"]
        later = self._turn({**self.PROFILE, "investment_profile": moved}, self.COUNTS)

        rows = _rows(await later.abefore_agent(state, None))

        assert len(rows) == 1
        row = runtime_update_from_message(rows[0])
        assert row.kind == "profile_changed"
        changed = [
            "Holding horizon: years (not in the frozen block)",
            "Investor type: no longer set (the frozen block says individual)",
            "Markets: us (the frozen block says us, hk)",
        ]
        assert [line for line in row.text.splitlines() if line in changed] == changed
        for unchanged in ("Risk level", "Sectors", "Timezone", "Preference"):
            assert unchanged not in row.text

    @finance
    @pytest.mark.asyncio
    async def test_what_the_user_wants_help_with_leads_the_suggestions(self):
        profile = {**self.PROFILE, "investment_profile": {"help_with": ["ideas", "portfolio"]}}
        mw = self._turn(profile, self.COUNTS)
        text = _text(await _render(mw, await mw.abefore_agent({}, None)))
        block = text[text.index("## Investment Profile") : text.index("## Financial Context")]
        assert "- **Wants help with**: ideas, portfolio" in block
        assert "start from what they want help with, in the order listed." in block

    @finance
    @pytest.mark.parametrize(
        "investment, guided",
        [
            ({"investor_type": "student"}, True),
            ({"experience": "under_1y", "markets": ["us"]}, True),
            ({"risk_level": "moderate", "approaches": ["technical"]}, False),
        ],
    )
    @pytest.mark.asyncio
    async def test_who_the_user_is_sets_how_deep_to_go(self, investment, guided):
        """The depth guidance follows the investor type or experience, and
        only those: without either there is nothing to pitch the depth to."""
        mw = self._turn({**self.PROFILE, "investment_profile": investment}, self.COUNTS)
        text = _text(await _render(mw, await mw.abefore_agent({}, None)))
        start = text.index("## Investment Profile")
        block = text[start : text.index("## Financial Context")]
        assert ("Match the depth to who they are." in block) is guided

    @finance
    @pytest.mark.asyncio
    async def test_an_empty_investment_profile_renders_no_section(self):
        mw = self._turn({**self.PROFILE, "investment_profile": {}}, self.COUNTS)
        text = _text(await _render(mw, await mw.abefore_agent({}, None)))
        assert "## Investment Profile" not in text

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_compaction_catches_the_block_up(self, mover):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        merged = {**state, **second, "_summarization_event": _compaction_event("a1")}

        third = await later.abefore_agent(merged, None)
        assert third[STATE_BASELINE]["epoch"] == 2
        assert mover.stored(third) == mover.after
        assert _rows(third) == []
        text = _text(await _render(later, {**merged, **third}))
        assert mover.moved in text

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_a_rebuild_with_a_row_still_in_view_files_the_row_that_retires_it(self, mover):
        """The old row says to trust it over the block; after the rebuild only a later row can say the block is current."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        assert len(_rows(second)) == 1
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        merged = {**state, **second, "_summarization_event": event}

        third = await later.abefore_agent(merged, None)
        assert third[STATE_BASELINE]["reason"] == "compaction"
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert "1 earlier change row(s) folded in" in rows[0].text
        assert "folded into the blocks now" in _rows(third)[0].content

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_a_rebuild_with_no_row_in_view_files_nothing(self, mover):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        event = {**_compaction_event("a1"), "cutoff_index": 1, "anchor_message_id": None}
        merged = {**state, **second, "_summarization_event": event}

        third = await later.abefore_agent(merged, None)
        assert third[STATE_BASELINE]["reason"] == "compaction"
        assert _rows(third) == []


    @pytest.mark.asyncio
    async def test_a_profile_read_that_did_not_answer_files_no_row(self):
        """Both platform helpers answer None on failure; that is not a cleared profile."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        blind = _middleware(_session("# Notes"), user_profile=None, user_data_counts=None)

        assert await blind.abefore_agent(state, None) is None

        rebuilt = await blind.abefore_agent(
            {**state, "_summarization_event": _compaction_event("a1")}, None
        )
        assert rebuilt[STATE_BASELINE]["profile"]["user_profile"] == self.PROFILE

        # The read that answers again against the kept copy files nothing.
        again = self._turn(self.PROFILE, self.COUNTS)
        assert await again.abefore_agent({**state, **rebuilt}, None) is None

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_a_rebuild_blind_to_the_profile_leaves_the_profile_row_in_force(self, mover):
        """The rebuilt block carries the old profile, so the row that says otherwise stays the last word."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        assert len(_rows(second)) == 1
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        merged = {**state, **second, "_summarization_event": event}

        blind = _middleware(
            _session("# Notes"), user_profile=None, user_data_counts=None
        )
        third = await blind.abefore_agent(merged, None)
        assert third[STATE_BASELINE]["reason"] == "compaction"
        assert third[STATE_BASELINE]["incomplete"] is False
        assert mover.stored(third) == mover.before
        assert _rows(third) == []

        # The read that answers again measures against the row still in
        # force, which already states the move, so there is nothing new to state.
        fourth = await later.abefore_agent({**merged, **third}, None)
        assert fourth is None or _rows(fourth) == []

        # A return to the frozen values during the outage is the one change
        # the surviving row cannot describe, so it files the row that takes
        # that row back.
        back = self._turn(self.PROFILE, self.COUNTS)
        fifth = await back.abefore_agent({**merged, **third}, None)
        row = runtime_update_from_message(_rows(fifth)[0])
        assert row.kind == "profile_changed"
        assert row.text.endswith("Every field is back to the value in <user_profile>.")

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_a_blind_rebuild_whose_row_was_compacted_away_measures_from_the_block(self, mover):
        """The cutoff took the row, so the model reads the frozen copy alone."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await later.abefore_agent(state, None)
        rows = _rows(second)
        event = {**_compaction_event("a1"), "cutoff_index": len(rows), "anchor_message_id": None}
        merged = {**state, **second, "_summarization_event": event}

        blind = _middleware(
            _session("# Notes"), user_profile=None, user_data_counts=None
        )
        third = await blind.abefore_agent(merged, None)
        fourth = await later.abefore_agent({**merged, **third}, None)
        row = runtime_update_from_message(_rows(fourth)[0])
        assert row.kind == "profile_changed"
        assert mover.line in row.text

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_a_profile_that_returns_to_the_frozen_values_still_files_a_row(self, mover):
        """A to B to A: the B row is now wrong, and only a newer row can say so."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)

        moved = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        second = await moved.abefore_agent(state, None)
        assert mover.line in runtime_update_from_message(_rows(second)[0]).text

        back = self._turn(self.PROFILE, self.COUNTS)
        third = await back.abefore_agent({**state, **second}, None)
        row = runtime_update_from_message(_rows(third)[0])
        assert row.kind == "profile_changed"
        assert row.text.endswith("Every field is back to the value in <user_profile>.")

        # And it is quiet from there.
        assert await self._turn(self.PROFILE, self.COUNTS).abefore_agent(
            {**state, **second, **third}, None
        ) is None

    @finance
    @pytest.mark.asyncio
    async def test_a_moved_preferred_market_is_a_row(self):
        """The market <user_identity> states is derived from inputs that move
        (an explicit choice, the watchlist); the block stays, the row says."""
        first = _middleware(
            _session("# Notes"), user_profile=self.PROFILE, user_data_counts=self.COUNTS,
            preferred_market="US",
        )
        state = await first.abefore_agent({}, None)
        later = _middleware(
            _session("# Notes"), user_profile=self.PROFILE, user_data_counts=self.COUNTS,
            preferred_market="CN",
        )
        second = await later.abefore_agent(state, None)

        rows = [runtime_update_from_message(m) for m in _rows(second)]
        assert [r.kind for r in rows] == ["profile_changed"]
        assert "Preferred market: CN (the frozen block says US)" in rows[0].text
        assert "Preferred market: US" in _text(await _render(later, {**state, **second}))

    @pytest.mark.asyncio
    async def test_a_field_the_block_never_shows_cannot_move_it(self):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        later = self._turn({**self.PROFILE, "email": "ada@example.com"}, self.COUNTS)
        assert await later.abefore_agent(state, None) is None

    @pytest.mark.parametrize("mover", MOVERS)
    @pytest.mark.asyncio
    async def test_an_epoch_frozen_before_profiles_falls_back_to_this_turn(self, mover):
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        state[STATE_BASELINE].pop("profile")
        state[STATE_BASELINE]["observed"].pop("profile", None)

        later = self._turn(*mover.apply(self.PROFILE, self.COUNTS))
        assert await later.abefore_agent(state, None) is None
        assert mover.moved in _text(await _render(later, state))

    @finance
    @pytest.mark.asyncio
    async def test_an_epoch_stored_before_the_cursor_kept_the_profile_takes_it_from_a_quiet_read(
        self,
    ):
        """A turn whose profile read does not answer measures the trading rule
        against the profile as last seen, which such an epoch names by hash alone."""
        state = await self._turn(self.PROFILE, self.COUNTS).abefore_agent({}, None)
        moved = {**self.PROFILE, "timezone": "America/New_York"}
        second = await self._turn(moved, self.COUNTS).abefore_agent(state, None)
        assert [runtime_update_from_message(m).kind for m in _rows(second)] == [
            "profile_changed"
        ]
        legacy = {**state, **second}
        legacy[STATE_BASELINE] = {
            k: v for k, v in second[STATE_BASELINE].items() if k != "profile_seen"
        }

        quiet = await self._turn(moved, self.COUNTS).abefore_agent(legacy, None)
        assert quiet is not None
        assert _rows(quiet) == []
        assert quiet[STATE_BASELINE]["profile_seen"]["user_profile"] == moved

        blind = _middleware(
            _session("# Notes"),
            user_profile={
                "trading_permission": "autonomous",
                "trading_settings_url": "https://example.com/settings",
            },
            user_data_counts=None,
        )
        third = await blind.abefore_agent({**legacy, **quiet}, None)
        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["profile_changed"]
        assert "Trading permission: **Full autonomy.**" in rows[0].text
        # A later profile row supersedes the earlier one whole, so it restates
        # the change that row carried.
        assert "Timezone: America/New_York (the frozen block says Europe/Paris)" in rows[0].text

    def test_a_quiet_read_of_an_epoch_that_names_its_profile_writes_nothing(self):
        frozen = ProfileSnapshot(self.PROFILE, self.COUNTS)
        epoch = BaselineEpoch.from_state(
            {"profile": frozen.to_state(), "observed": {"profile": frozen.sha()}}
        )
        assert advance_epoch(
            epoch, Observations(now=NOW, profile=frozen), _unrendered
        ) == (None, [])


class TestSupersession:
    @pytest.mark.asyncio
    async def test_a_second_change_of_a_kind_is_a_second_row_further_down(self):
        """No stub, no collapse: the newer row simply sits later in history.

        The older row is what the model was told at the time, and where it sits
        is the evidence for how long that was true. Rewriting it into "1 earlier
        update was superseded" threw that away and cost a re-render besides.
        """
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)

        _set_agent_md(session, "# Notes\nalpha\nbeta")
        first = await mw.abefore_agent(state, None)
        _set_agent_md(session, "# Notes\nalpha\nbeta\ngamma")
        second = await mw.abefore_agent({**state, **first}, None)

        history = [*_rows(first), *_rows(second)]
        assert len(history) == 2
        kinds = [runtime_update_from_message(m).kind for m in history]
        assert kinds == ["agent_md_changed", "agent_md_changed"]

        # Both survive in full, oldest first, and nothing says "superseded".
        assert "+beta" in history[0].content
        assert "+gamma" in history[1].content
        assert "superseded" not in "".join(m.content for m in history)

        stamps = [
            datetime.fromisoformat(
                m.additional_kwargs[RUNTIME_UPDATE_KEY]["created_at"]
            )
            for m in history
        ]
        assert stamps[0] <= stamps[1]


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------


class TestRendering:
    @pytest.mark.asyncio
    async def test_the_user_profile_steering_renders_for_a_sandbox_agent(self):
        """The regression: the profile component carries steering, not just identity."""
        mw = _middleware(
            _session("# Notes"),
            user_profile={
                "name": "Ada",
                "locale": "fr-FR",
                "agent_preference": {"output_format": ["visual"], "tone": "terse"},
            },
            user_data_counts={"portfolio_count": 2, "watchlist_summary": "1:5"},
        )
        state = await mw.abefore_agent({}, None)
        text = _text(await _render(mw, state))

        assert "Fit how you hand back an answer to the work behind it." in text
        assert "Default to the user's locale (fr-FR)" in text
        assert "**tone**: terse" in text

    @finance
    @pytest.mark.asyncio
    async def test_the_financial_context_renders_for_a_sandbox_agent(self):
        mw = _middleware(
            _session("# Notes"),
            user_profile={"name": "Ada", "locale": "fr-FR"},
            user_data_counts={"portfolio_count": 2, "watchlist_summary": "1:5"},
        )
        state = await mw.abefore_agent({}, None)
        text = _text(await _render(mw, state))

        assert ".agents/user/profile/portfolio.json" in text
        assert "Portfolio: 2 holding(s)" in text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("locale", ["en-US", None])
    async def test_the_language_rule_holds_for_every_locale(self, locale):
        """Only the locale default is conditional; the rule to answer in the
        user's own language is not, since most users never set a locale."""
        mw = _middleware(_session("# Notes"), user_profile={"name": "Ada", "locale": locale})
        state = await mw.abefore_agent({}, None)
        text = _text(await _render(mw, state))

        assert "Answer in the language the user wrote in." in text
        assert "Default to the user's locale" not in text
        assert "**Locale**: en-US" in text

    @pytest.mark.asyncio
    async def test_a_non_english_locale_is_the_default_for_a_message_nobody_wrote(self):
        """An automation's instruction or a parent agent's brief is often in
        English by accident; the person who reads the result is the user."""
        mw = _middleware(_session("# Notes"), user_profile={"name": "Ada", "locale": "zh-CN"})
        state = await mw.abefore_agent({}, None)
        text = _text(await _render(mw, state))

        assert "Default to the user's locale (zh-CN) when the message gives no signal." in text
        assert "automation or another agent" in text
        assert "the user's locale is the safe choice" in text

    @pytest.mark.asyncio
    async def test_a_missing_agent_md_keeps_the_create_it_placeholder(self):
        mw = _middleware(_session(None))
        state = await mw.abefore_agent({}, None)
        assert "No agent.md exists yet" in _text(await _render(mw, state))

    @pytest.mark.asyncio
    async def test_a_large_agent_md_is_truncated(self):
        mw = _middleware(_session("x" * (MAX_AGENT_MD_SIZE + 1000)))
        state = await mw.abefore_agent({}, None)
        assert "[... truncated: agent.md is past its size limit" in _text(await _render(mw, state))

    @pytest.mark.asyncio
    async def test_a_renamed_workspace_is_a_row_and_the_block_stays(self):
        """The static prompt calls <workspace> the one authoritative place for
        the name, so a rename has to reach the model without a rebuild."""
        first = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Old Name", description="old desc"),
        )
        state = await first.abefore_agent({}, None)
        later = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="New Name", description="old desc"),
        )
        second = await later.abefore_agent(state, None)

        rows = [runtime_update_from_message(m) for m in _rows(second)]
        assert [r.kind for r in rows] == ["workspace_changed"]
        assert rows[0].text.endswith("Name: New Name (the frozen block says Old Name)")
        assert second[STATE_BASELINE]["epoch"] == state[STATE_BASELINE]["epoch"]
        assert "Old Name" in _text(await _render(later, {**state, **second}))

        # Seen once: the same name on the next turn is not a second row.
        merged = {**state, **second}
        assert await later.abefore_agent(merged, None) is None

        # Back to the frozen name: one row that supersedes the notice.
        back = await first.abefore_agent(merged, None)
        assert runtime_update_from_message(_rows(back)[0]).text.endswith(
            "The workspace is back to what <workspace> says."
        )

    @pytest.mark.asyncio
    async def test_a_workspace_read_that_did_not_answer_files_no_row(self):
        """A DB blip is not a workspace that lost its name."""
        first = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Old Name", description="old desc"),
        )
        state = await first.abefore_agent({}, None)
        blind = _middleware(_session("# Notes"))

        assert await blind.abefore_agent(state, None) is None

        # A rebuild while blind keeps the frozen pair.
        rebuilt = await blind.abefore_agent(
            {**state, "_summarization_event": _compaction_event("a1")}, None
        )
        assert rebuilt[STATE_BASELINE]["workspace"]["name"] == "Old Name"
        assert "Old Name" in _text(await _render(blind, {**state, **rebuilt}))

    @pytest.mark.asyncio
    async def test_a_rebuild_blind_to_the_workspace_leaves_the_rename_row_in_force(self):
        first = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Old Name", description="old desc"),
        )
        state = await first.abefore_agent({}, None)
        later = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="New Name", description="old desc"),
        )
        second = await later.abefore_agent(state, None)
        assert len(_rows(second)) == 1
        event = {**_compaction_event("a1"), "cutoff_index": 0, "anchor_message_id": None}
        merged = {**state, **second, "_summarization_event": event}

        blind = _middleware(_session("# Notes"))
        third = await blind.abefore_agent(merged, None)
        assert third[STATE_BASELINE]["workspace"]["name"] == "Old Name"
        assert _rows(third) == []

        # The rename row survived the cutoff and still says New Name.
        fourth = await later.abefore_agent({**merged, **third}, None)
        assert fourth is None or _rows(fourth) == []

        renamed_back = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Old Name", description="old desc"),
        )
        fifth = await renamed_back.abefore_agent({**merged, **third}, None)
        row = runtime_update_from_message(_rows(fifth)[0])
        assert row.kind == "workspace_changed"
        assert row.text.endswith("The workspace is back to what <workspace> says.")

    @pytest.mark.asyncio
    async def test_an_epoch_frozen_with_a_memo_pointer_keeps_it_until_its_next_rebuild(self):
        """A thread from before memos stopped being announced: its stored epoch
        has the pointer, and a ``memo_changed`` row sits in its history. The
        block stays as its cache and reasoning have it, no row says the line
        went, and the next rebuild drops it."""
        mw = _middleware(_session("# Notes"))
        fresh = await mw.abefore_agent({}, None)
        stored = dict(fresh[STATE_BASELINE])
        stored["memo"] = {"count": 3, "display": "3", "path": ".agents/user/memo/"}
        stored["observed"] = {**stored["observed"], "memo": "4"}
        row = build_update_message(
            DurableUpdate(
                kind="memo_changed",
                schema_version=1,
                text="4 memo(s) now under .agents/user/memo/ (the index in your baseline block says 3).",
                provenance={"source": "store", "tier": "memo"},
            )
        )
        old = {STATE_BASELINE: stored, "messages": [row]}
        line = '<memo-index count="3" path=".agents/user/memo/"/>'

        epoch = BaselineEpoch.from_state(stored)
        assert epoch.memo is not None and epoch.to_state()["memo"] == stored["memo"]
        before = _text(await _render(mw, old))
        assert before.endswith(line)

        # The next turn: nothing moved, no row, the same block.
        assert await mw.abefore_agent(old, None) is None
        assert _text(await _render(mw, old)) == before

        # The next rebuild: the line is gone, and no row names it.
        compacted = {**old, "_summarization_event": _compaction_event("a1", cutoff=0)}
        rebuilt = await mw.abefore_agent(compacted, None)
        assert rebuilt[STATE_BASELINE]["reason"] == "compaction"
        assert "memo" not in rebuilt[STATE_BASELINE]
        assert "<memo-index" not in _text(await _render(mw, {**compacted, **rebuilt}))
        assert all("memo" not in m.content for m in _rows(rebuilt))

    def test_a_restatement_after_a_summary_never_names_the_memo_pointer_gone(self):
        """Where the block stands for the reasoning bound to it, the pointer it
        holds is neither restated nor named gone: nothing says it moved."""
        mw = _middleware(None)
        epoch = BaselineEpoch(
            stored=True,
            profile=ProfileSnapshot(),
            memo=MemoRef(count=3, display="3", path=".agents/user/memo/"),
        )
        obs = Observations(
            now=datetime(2026, 11, 23, tzinfo=UTC),
            compaction="1:a:s",
            thinking_bound=True,
            workspace_configured=False,
        )
        kept, rows = advance_epoch(epoch, obs, mw._render_sections)
        assert kept.memo == epoch.memo
        assert all("gone" not in r.provenance and "memo" not in r.text for r in rows)

    def test_the_workspace_name_is_escaped_as_element_text(self):
        block = _workspace_block(
            Workspace(name="A & B <lab>", description="O'Brien")
        )
        assert "A &amp; B &lt;lab&gt;" in block
        assert "O'Brien" in block

    def test_a_workspace_with_no_name_leaves_no_empty_tag(self):
        assert _workspace_block(Workspace(description="x")) == ""

    def test_a_user_with_one_computer_freezes_what_they_froze_before(self):
        """No computer stays out of the state and the hash, so an epoch frozen
        before computers were named files no row on the next turn."""
        before = Workspace(name="Semis", description="Chips")
        assert before.to_state() == {"name": "Semis", "description": "Chips"}
        assert Workspace.from_state(before.to_state()).sha() == before.sha()
        assert "Computer" not in _workspace_block(before)

    def test_the_computer_is_named_and_only_the_analyst_is_told_its_reach(self):
        """The Chief of Staff's own prompt says what another computer means
        for it, so its block names the computer and nothing more."""
        workspace = Workspace(name="Semis", computer="Big <box>")
        analyst = _workspace_block(workspace, "analyst").splitlines()
        chief = _workspace_block(workspace, "chief_of_staff").splitlines()
        assert "Computer: Big &lt;box&gt;" in analyst
        assert chief == ["<workspace>", "Name: Semis", "Computer: Big &lt;box&gt;", "</workspace>"]
        assert len(analyst) == len(chief) + 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
    async def test_a_second_computer_is_a_row_and_the_block_stays(self, role):
        """A block frozen with one computer never said what another computer
        means, so the analyst's row says it; the Chief of Staff's prompt does."""
        first = _middleware(
            _session("# Notes"), workspace=Workspace(name="Semis"), role=role
        )
        state = await first.abefore_agent({}, None)
        later = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Semis", computer="Big box"),
            role=role,
        )
        second = await later.abefore_agent(state, None)
        rows = [runtime_update_from_message(m) for m in _rows(second)]
        assert [r.kind for r in rows] == ["workspace_changed"]
        expected = ["Computer: Big box (not in the frozen block)"]
        if role == "analyst":
            expected.append(OTHER_COMPUTERS)
        assert rows[0].text.splitlines()[-len(expected):] == expected
        assert second[STATE_BASELINE]["epoch"] == state[STATE_BASELINE]["epoch"]

    @pytest.mark.asyncio
    async def test_a_renamed_computer_is_a_row_without_the_reach_sentence(self):
        first = _middleware(
            _session("# Notes"), workspace=Workspace(name="Semis", computer="Big box")
        )
        state = await first.abefore_agent({}, None)
        later = _middleware(
            _session("# Notes"), workspace=Workspace(name="Semis", computer="Lab")
        )
        rows = [
            runtime_update_from_message(m)
            for m in _rows(await later.abefore_agent(state, None))
        ]
        assert rows[0].text.splitlines()[-1] == "Computer: Lab (the frozen block says Big box)"
        assert OTHER_COMPUTERS not in rows[0].text

    @pytest.mark.parametrize("computer", ["", "Big box"])
    def test_a_hosted_computer_freezes_the_hash_it_froze_before(self, computer):
        """No machine stays out of the state and the hash, so an epoch frozen
        before machines were told files no row on the next turn."""
        before = Workspace(name="Semis", description="Chips", computer=computer)
        legacy = f"Semis\nChips\n{computer}" if computer else "Semis\nChips"
        assert before.sha() == sha256_text(legacy)
        assert "machine" not in before.to_state()
        mac = Workspace(
            name="Semis",
            description="Chips",
            computer=computer,
            machine="own",
            root="/home/dev/langalpha",
        )
        assert Workspace.from_state(mac.to_state()) == mac
        assert mac.sha() != before.sha()
        assert "memory" not in before.to_state()
        large = replace(before, memory="16 GB")
        assert Workspace.from_state(large.to_state()) == large
        assert large.sha() != before.sha()

    @pytest.mark.asyncio
    async def test_a_resize_says_the_new_memory_and_only_a_first_one_explains_it(self):
        async def row(was, now):
            state = await _middleware(
                _session("# Notes"), workspace=Workspace(name="Semis", memory=was)
            ).abefore_agent({}, None)
            later = _middleware(_session("# Notes"), workspace=Workspace(name="Semis", memory=now))
            [message] = _rows(await later.abefore_agent(state, None))
            return runtime_update_from_message(message).text.split("\n\n", 2)[2].splitlines()

        assert await row("", "16 GB") == ["Memory: 16 GB (not in the frozen block)", GROWING_MEMORY]
        assert await row("4 GB", "16 GB") == ["Memory: 16 GB (the frozen block says 4 GB)"]
        block = _workspace_block(Workspace(name="Semis", memory="16 GB"))
        assert f"Memory: 16 GB. {GROWING_MEMORY}" in block

    @pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
    @pytest.mark.parametrize("machine", ["personal_mac", "personal", "own_mac", "own"])
    def test_the_users_own_machine_is_said_last_and_a_macs_tools_after_it(
        self, role, machine
    ):
        workspace = Workspace(
            name="Semis",
            computer="Studio Mac",
            machine=machine,
            root="/Users/me/a<b",
        )
        template = HOME_MACHINE if role == "chief_of_staff" else ANALYST_MACHINE
        expected = [
            template.format(
                phrase=MACHINE_PHRASES[machine],
                root="/Users/me/a&lt;b",
                product="LangAlpha",
            )
        ]
        if machine.endswith("_mac"):
            expected.append(MAC_TOOLS)
        lines = _workspace_block(workspace, role).splitlines()
        assert lines[-len(expected) - 1 :] == [*expected, "</workspace>"]
        assert lines[2] == "Computer: Studio Mac"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("frozen", "now", "expected"),
        [
            # An epoch frozen before machines were told: no move to name.
            (
                ("", ""),
                ("personal_mac", "/Users/me/langalpha"),
                [
                    ANALYST_MACHINE.format(
                        phrase=MACHINE_PHRASES["personal_mac"],
                        root="/Users/me/langalpha",
                        product="LangAlpha",
                    ),
                    MAC_TOOLS,
                ],
            ),
            (
                ("own_mac", "/Users/me/langalpha"),
                ("", ""),
                [
                    MOVED.format(
                        subject="This workspace",
                        old=MACHINE_PHRASES["own_mac"],
                        new=HOSTED.format(product="LangAlpha"),
                    )
                ],
            ),
            # Off a Mac onto another machine of theirs: the Mac's tools go.
            (
                ("own_mac", "/Users/me/langalpha"),
                ("own", "/home/me/langalpha"),
                [
                    MOVED.format(
                        subject="This workspace",
                        old=MACHINE_PHRASES["own_mac"],
                        new="another computer",
                    ),
                    ANALYST_MACHINE.format(
                        phrase=MACHINE_PHRASES["own"],
                        root="/home/me/langalpha",
                        product="LangAlpha",
                    ),
                ],
            ),
        ],
    )
    async def test_a_machine_change_is_a_row_in_the_blocks_words(
        self, frozen, now, expected
    ):
        machine, root = frozen
        first = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Semis", machine=machine, root=root),
        )
        state = await first.abefore_agent({}, None)
        machine, root = now
        later = _middleware(
            _session("# Notes"),
            workspace=Workspace(name="Semis", machine=machine, root=root),
        )
        rows = [
            runtime_update_from_message(m)
            for m in _rows(await later.abefore_agent(state, None))
        ]
        assert [r.kind for r in rows] == ["workspace_changed"]
        # The row's own lines, after its heading and what it says of them.
        assert rows[0].text.split("\n\n", 2)[2].splitlines() == expected


# ---------------------------------------------------------------------------
# The harness-authored blocks
# ---------------------------------------------------------------------------


class TestTheHarnessBlocks:
    """The MCP roster and the skills manifest obey the same rule as agent.md.

    Both used to be appended to the system message per call, which put text in
    front of the history that moved whenever a server or a skill was
    discovered. They freeze into the epoch instead, and a change arrives as a
    row.
    """

    ROSTER = "- yfinance: quotes and fundamentals"
    MANIFEST = "## Available Skills\n\n- **pdf**: read and write PDFs"

    def _middleware(self, texts: dict):
        """A middleware whose two block sources read a dict the test can move."""
        return _middleware(
            _session("# Notes"),
            blocks={
                "mcp_servers": lambda _state: texts["mcp_servers"],
                "skills": lambda _state: texts["skills"],
            },
        )

    @pytest.mark.asyncio
    async def test_both_sources_freeze_into_the_epoch_and_render_in_the_block(self):
        texts = {"mcp_servers": self.ROSTER, "skills": self.MANIFEST}
        mw = self._middleware(texts)
        state = await mw.abefore_agent({}, None)

        frozen = state[STATE_BASELINE]["blocks"]
        assert frozen["mcp_servers"]["text"] == self.ROSTER
        assert frozen["skills"]["sha256"] == sha256_text(self.MANIFEST)

        text = _text(await _render(mw, state))
        assert self.ROSTER in text
        assert f"<skills>\n{self.MANIFEST}\n</skills>" in text
        order = [
            text.index("<user_identity"),
            text.index("<mcp-servers>"),
            text.index("<skills>"),
            text.index("<agentmd"),
        ]
        assert order == sorted(order)

        # Frozen for the turn, like every other source: a roster that grows
        # between two calls of one turn must not move the block.
        texts["mcp_servers"] = f"{self.ROSTER}\n- polygon: market data"
        assert _text(await _render(mw, state)) == text

    @pytest.mark.asyncio
    async def test_a_source_that_is_not_configured_leaves_no_block(self):
        """A build with no MCP roster has none to state, and no hole to rebuild for."""
        mw = _middleware(
            _session("# Notes"), blocks={"skills": lambda _state: self.MANIFEST}
        )
        state = await mw.abefore_agent({}, None)

        assert set(state[STATE_BASELINE]["blocks"]) == {"skills"}
        assert state[STATE_BASELINE]["incomplete"] is False
        assert "<mcp-servers>" not in _text(await _render(mw, state))

    @pytest.mark.asyncio
    async def test_a_changed_roster_writes_one_row_and_leaves_the_block_frozen(self):
        texts = {"mcp_servers": self.ROSTER, "skills": self.MANIFEST}
        mw = self._middleware(texts)
        state = await mw.abefore_agent({}, None)

        texts["mcp_servers"] = f"{self.ROSTER}\n- polygon: market data"
        second = await mw.abefore_agent(state, None)

        rows = _rows(second)
        assert len(rows) == 1
        row = runtime_update_from_message(rows[0])
        assert row.kind == "mcp_servers_changed"
        assert "+- polygon: market data" in row.text
        assert "<mcp-servers> (frozen copy)" in row.text
        assert row.provenance == {"source": "harness"}

        # The epoch did not rebuild; only history grew.
        assert second[STATE_BASELINE]["epoch"] == 1
        assert second[STATE_BASELINE]["blocks"]["mcp_servers"]["text"] == self.ROSTER
        assert second[STATE_BASELINE]["drift_updates"] == 1

        # And the same change is not re-emitted on the turn after.
        assert await mw.abefore_agent({**state, **second}, None) is None

    @pytest.mark.asyncio
    async def test_a_changed_manifest_writes_one_skills_row(self):
        texts = {"mcp_servers": self.ROSTER, "skills": self.MANIFEST}
        mw = self._middleware(texts)
        state = await mw.abefore_agent({}, None)

        texts["skills"] = f"{self.MANIFEST}\n- **xlsx**: read and write workbooks"
        second = await mw.abefore_agent(state, None)

        rows = _rows(second)
        assert len(rows) == 1
        row = runtime_update_from_message(rows[0])
        assert row.kind == "skills_changed"
        assert "+- **xlsx**: read and write workbooks" in row.text
        assert row.provenance == {"source": "harness"}

    @pytest.mark.asyncio
    async def test_a_block_changed_too_much_to_diff_rides_whole_in_its_row(self):
        """A file row too large to diff points the model at the file; a block
        has no file, so that notice left it nothing to read. A new day's
        automation runs replacing the last day's in `<activity>` was the case.
        """
        def runs(day: int) -> str:
            return "\n".join(
                f"- 09:{i:02d} brief {i}, failed on day {day}: "
                + " ".join(["provider timed out"] * 12)
                for i in range(10)
            )

        texts = {"activity": runs(4)}
        mw = _middleware(
            _session("# Notes"), blocks={"activity": lambda _state: texts["activity"]}
        )
        state = await mw.abefore_agent({}, None)

        texts["activity"] = runs(5)
        second = await mw.abefore_agent(state, None)

        row = runtime_update_from_message(_rows(second)[0])
        assert row.kind == "activity_changed"
        assert row.text.endswith(f"so this row carries all of it:\n\n{runs(5)}")
        assert "Read it" not in row.text
        # A row, not a rebuild: the frozen block and the cache behind it stay.
        assert second[STATE_BASELINE]["epoch"] == 1
        assert second[STATE_BASELINE]["blocks"]["activity"]["text"] == runs(4)

    @pytest.mark.asyncio
    async def test_a_manifest_with_no_skills_in_it_is_an_answer_not_a_hole(self):
        """An empty manifest is a real state; only a None means "not answered"."""
        mw = self._middleware({"mcp_servers": self.ROSTER, "skills": ""})
        state = await mw.abefore_agent({}, None)

        assert state[STATE_BASELINE]["blocks"]["skills"]["text"] == ""
        assert state[STATE_BASELINE]["incomplete"] is False
        assert "<skills>" not in _text(await _render(mw, state))

    @pytest.mark.asyncio
    async def test_a_roster_that_has_not_answered_marks_the_epoch_incomplete(self):
        """Discovery that has not returned must not freeze in as "no servers"."""
        texts: dict = {"mcp_servers": None, "skills": self.MANIFEST}
        mw = self._middleware(texts)
        state = await mw.abefore_agent({}, None)

        assert "mcp_servers" not in state[STATE_BASELINE]["blocks"]
        assert state[STATE_BASELINE]["incomplete"] is True
        assert "<mcp-servers>" not in _text(await _render(mw, state))

        # The hole forces one more rebuild, and exactly one.
        texts["mcp_servers"] = self.ROSTER
        second = await mw.abefore_agent(state, None)
        assert second[STATE_BASELINE]["reason"] == "incomplete"
        assert second[STATE_BASELINE]["blocks"]["mcp_servers"]["text"] == self.ROSTER
        assert second[STATE_BASELINE]["incomplete"] is False
        assert await mw.abefore_agent({**state, **second}, None) is None

    @pytest.mark.asyncio
    async def test_a_thread_that_predates_the_blocks_rebuilds_once_to_take_them(self):
        """A stored epoch with no `blocks` is a thread from before this deploy.

        Nothing else would move it: it is stored, complete, uncompacted and
        under drift. Without a rebuild the model would see neither element
        and no row could describe them, since a row measures against a
        frozen copy.
        """
        texts = {"mcp_servers": self.ROSTER, "skills": self.MANIFEST}
        mw = self._middleware(texts)
        stored = (await mw.abefore_agent({}, None))[STATE_BASELINE]
        old = {k: v for k, v in stored.items() if k != "blocks"}
        for kind in ("mcp_servers", "skills"):
            old["observed"] = {k: v for k, v in old["observed"].items() if k != kind}

        second = await mw.abefore_agent({STATE_BASELINE: old}, None)

        assert second[STATE_BASELINE]["reason"] == "new_source"
        assert second[STATE_BASELINE]["blocks"]["mcp_servers"]["text"] == self.ROSTER
        assert second[STATE_BASELINE]["blocks"]["skills"]["text"] == self.MANIFEST
        assert _rows(second) == []
        assert "<mcp-servers>" in _text(await _render(mw, second))
        assert await mw.abefore_agent({STATE_BASELINE: second[STATE_BASELINE]}, None) is None

    @pytest.mark.asyncio
    async def test_a_source_that_raises_is_a_hole_rather_than_an_empty_block(self):
        def _boom(_state):
            raise RuntimeError("discovery blew up")

        mw = _middleware(_session("# Notes"), blocks={"mcp_servers": _boom})
        state = await mw.abefore_agent({}, None)

        assert state[STATE_BASELINE]["blocks"] == {}
        assert state[STATE_BASELINE]["incomplete"] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", list(HARNESS_BLOCKS))
    async def test_a_rebuild_blind_to_a_block_keeps_its_row_in_force(self, kind):
        """The rebuilt row names the exception by the block's own element.

        A second block moves and is read, so the rebuild has a row to fold and
        files the retiring row that carries the exception.
        """
        other = next(k for k in HARNESS_BLOCKS if k != kind)
        texts: dict = {k: f"{k} v1" for k in HARNESS_BLOCKS}
        mw = _middleware(
            _session("# Notes"),
            blocks={k: (lambda _state, k=k: texts[k]) for k in HARNESS_BLOCKS},
        )
        state = await mw.abefore_agent({}, None)
        texts[kind] = f"{kind} v2"
        texts[other] = f"{other} v2"
        second = await mw.abefore_agent(state, None)
        assert sorted(
            runtime_update_from_message(m).kind for m in _rows(second)
        ) == sorted([harness_update_kind(kind), harness_update_kind(other)])

        texts[kind] = None
        event = {
            **_compaction_event("a1"),
            "cutoff_index": 0,
            "anchor_message_id": None,
        }
        third = await mw.abefore_agent(
            {**state, **second, "_summarization_event": event}, None
        )

        rows = [runtime_update_from_message(m) for m in _rows(third)]
        assert [r.kind for r in rows] == ["baseline_rebuilt"]
        assert rows[0].provenance["still_in_force"] == [HARNESS_BLOCKS[kind].label]

    @pytest.mark.asyncio
    async def test_the_blocks_survive_the_state_round_trip(self):
        """They are checkpointed, so a reload has to hand back the same bytes."""
        mw = self._middleware({"mcp_servers": self.ROSTER, "skills": self.MANIFEST})
        stored = (await mw.abefore_agent({}, None))[STATE_BASELINE]

        epoch = BaselineEpoch.from_state(stored)
        assert epoch.blocks["mcp_servers"].text == self.ROSTER
        assert epoch.blocks["skills"].text == self.MANIFEST
        assert epoch.to_state()["blocks"] == stored["blocks"]
        assert epoch.cursor.observed["skills"] == sha256_text(self.MANIFEST)


class TestTheModelBlock:
    """The model a thread runs on is frozen like any block, and a switch
    between turns arrives as a row that states the new model whole."""

    OPUS = "Claude Opus 5.6, reasoning effort high"

    def _middleware(self, label: dict):
        return _middleware(
            _session("# Notes"), blocks={"model": lambda _state: label["model"]}
        )

    async def _switch(self, mw, state: dict, label: dict, to: str) -> list:
        label["model"] = to
        update = await mw.abefore_agent(state, None) or {}
        return [runtime_update_from_message(m) for m in _rows(update)], update

    @staticmethod
    def _states(rows: list, label: str) -> bool:
        """One model row, which states ``label`` as what the thread runs on now."""
        return [r.kind for r in rows] == ["model_changed"] and (
            f"From this turn on you run on {label}." in rows[0].text
        )

    @pytest.mark.asyncio
    async def test_the_block_states_the_model_first_among_the_harness_blocks(self):
        mw = _middleware(
            _session("# Notes"),
            blocks={
                "model": lambda _state: self.OPUS,
                "mcp_servers": lambda _state: "- yfinance: quotes",
            },
        )
        state = await mw.abefore_agent({}, None)

        text = _text(await _render(mw, state))
        assert f"<model>\nYou run on {self.OPUS}." in text
        assert text.index("<model>") < text.index("<mcp-servers>")

    @pytest.mark.asyncio
    async def test_a_switch_files_one_row_stating_the_new_model(self):
        label = {"model": self.OPUS}
        mw = self._middleware(label)
        state = await mw.abefore_agent({}, None)

        rows, second = await self._switch(mw, state, label, "GPT-6 Astra")

        assert self._states(rows, "GPT-6 Astra")
        assert "frozen copy" not in rows[0].text
        assert rows[0].provenance == {"source": "harness"}
        assert second[STATE_BASELINE]["epoch"] == 1
        assert second[STATE_BASELINE]["blocks"]["model"]["text"] == self.OPUS
        # The same model on the next turn files nothing more.
        assert await mw.abefore_agent({**state, **second}, None) is None

    @pytest.mark.asyncio
    async def test_an_effort_change_alone_is_a_switch(self):
        label = {"model": self.OPUS}
        mw = self._middleware(label)
        state = await mw.abefore_agent({}, None)

        rows, _ = await self._switch(
            mw, state, label, "Claude Opus 5.6, reasoning effort low"
        )

        assert self._states(rows, "Claude Opus 5.6, reasoning effort low")

    @pytest.mark.asyncio
    async def test_switching_back_states_the_frozen_model_rather_than_a_match(self):
        """The row says what the thread runs on; the earlier row is now wrong."""
        label = {"model": self.OPUS}
        mw = self._middleware(label)
        state = await mw.abefore_agent({}, None)
        _, second = await self._switch(mw, state, label, "GPT-6 Astra")

        rows, _ = await self._switch(
            mw, {**state, **second}, label, self.OPUS
        )

        assert self._states(rows, self.OPUS)
        assert "matches its frozen copy" not in rows[0].text

    @pytest.mark.asyncio
    async def test_the_same_model_files_no_row(self):
        label = {"model": self.OPUS}
        mw = self._middleware(label)
        state = await mw.abefore_agent({}, None)

        assert await mw.abefore_agent(state, None) is None

    @pytest.mark.asyncio
    async def test_a_compaction_rebuild_freezes_the_new_model_into_the_block(self):
        label = {"model": self.OPUS}
        mw = self._middleware(label)
        state = await mw.abefore_agent({}, None)
        _, second = await self._switch(mw, state, label, "GPT-6 Astra")

        rebuilt = await mw.abefore_agent(
            {**state, **second, "_summarization_event": _compaction_event("m1")},
            None,
        )

        assert rebuilt[STATE_BASELINE]["reason"] == "compaction"
        assert rebuilt[STATE_BASELINE]["blocks"]["model"]["text"] == "GPT-6 Astra"
        text = _text(await _render(mw, rebuilt))
        assert "You run on GPT-6 Astra." in text
        assert self.OPUS not in text


# ---------------------------------------------------------------------------
# Breakpoint budget
# ---------------------------------------------------------------------------


@tool
def _probe(query: str) -> str:
    """A stand-in tool so the tools array has something to tag."""
    return query


class TestBreakpointBudget:
    @pytest.mark.asyncio
    async def test_the_wire_carries_exactly_four_anthropic_breakpoints(self):
        """tools, static system, baseline, turn row: the whole Anthropic budget."""
        mw = _middleware(_session("# Notes"))
        state = await mw.abefore_agent({}, None)

        captured: dict = {}

        async def capture(request: ModelRequest) -> ModelResponse:
            captured["request"] = request
            return MagicMock()

        chain = _compose(
            [
                AnthropicPromptCachingMiddleware(unsupported_model_behavior="ignore"),
                mw,
                RowCarrierMiddleware(),
            ],
            capture,
        )
        await chain(_request(state, tools=[_probe], rows=await _turn_row()))

        request = captured["request"]
        tool_marks = sum(
            1
            for t in request.tools
            if "cache_control" in (getattr(t, "extras", None) or {})
        )
        system_marks = sum(
            1 for b in request.system_message.content if "cache_control" in b
        )
        message_marks = sum(
            1
            for m in request.messages
            if isinstance(m.content, list)
            for b in m.content
            if isinstance(b, dict) and "cache_control" in b
        )

        assert (tool_marks, system_marks, message_marks) == (1, 2, 1)
        assert tool_marks + system_marks + message_marks == 4

        # The message breakpoint sits on the turn row, the newest history here:
        # a boundary at the very end of the request is one the next call can
        # never read back, and the row is what it still carries.
        blocks = request.messages[-1].content
        assert blocks[-2]["text"] == "What moved today?"
        assert "cache_control" not in blocks[-2]
        assert ENVELOPE_OPEN in blocks[-1]["text"]
        assert "7:42 PM UTC, Sunday, April 5, 2026" in blocks[-1]["text"]
        assert blocks[-1]["cache_control"] == {"type": "ephemeral"}

        # The baseline is the second system breakpoint, behind the static
        # prefix, which is now the last block anything appends before it.
        blocks = request.system_message.content
        assert len(blocks) == 2
        assert blocks[0]["text"] == "Static system prompt."
        assert "agentmd" in blocks[1]["text"]
        assert blocks[1]["cache_control"] == {"type": "ephemeral"}

    @pytest.mark.asyncio
    async def test_the_last_row_of_the_turn_takes_the_message_breakpoint(self):
        """The turn writes its anchor first and the change rows after it, so
        the marker lands on the last one rather than on the anchor."""
        session = _session("# Notes\nalpha")
        mw = _middleware(session)
        state = await mw.abefore_agent({}, None)
        _set_agent_md(session, "# Notes\nalpha\nbeta")
        second = await mw.abefore_agent(state, None)

        captured: dict = {}

        async def capture(request: ModelRequest) -> ModelResponse:
            captured["request"] = request
            return MagicMock()

        tail = RowCarrierMiddleware()
        request = _request({**state, **second}, rows=await _turn_row())
        request = request.override(messages=[*request.messages, *_rows(second)])
        await tail.awrap_model_call(request, capture)

        blocks = captured["request"].messages[-1].content
        assert len(blocks) == 3
        assert blocks[0]["text"] == "What moved today?"
        assert "7:42 PM UTC, Sunday, April 5, 2026" in blocks[1]["text"]
        assert "+beta" in blocks[2]["text"]
        assert blocks[2]["cache_control"] == {"type": "ephemeral"}
        assert "cache_control" not in blocks[0]
        assert "cache_control" not in blocks[1]


def _compose(middlewares, final_handler):
    async def chain(request: ModelRequest) -> ModelResponse:
        return await final_handler(request)

    for mw in reversed(middlewares):
        outer = chain

        async def wrapper(req, *, _mw=mw, _h=outer):
            return await _mw.awrap_model_call(req, _h)

        chain = wrapper

    return chain


# ---------------------------------------------------------------------------
# The mount the static prompt states
# ---------------------------------------------------------------------------


class TestTheMountTheStaticPromptStates:
    """Whether the file mount serves is stated in the static prompt, which is
    the cached prefix, so the epoch freezes it: a mount coming up or going
    down mid-epoch changes the prompt only at the next rebuild."""

    @pytest.mark.asyncio
    async def test_the_epoch_keeps_the_value_it_froze_until_a_compaction(self):
        first = await _middleware(_session("# Notes"), files_mounted=False).abefore_agent(
            {}, None
        )
        assert first[STATE_BASELINE]["files_mounted"] is False

        mounted = _middleware(_session("# Notes"), files_mounted=True)
        assert await mounted.abefore_agent(first, None) is None

        rebuilt = await _middleware(_session("# Notes"), files_mounted=True).abefore_agent(
            {**first, "_summarization_event": _compaction_event("msg-1")}, None
        )
        assert rebuilt[STATE_BASELINE]["files_mounted"] is True

    @pytest.mark.asyncio
    async def test_an_epoch_stored_before_the_value_takes_this_turns_without_a_row(self):
        first = await _middleware(_session("# Notes")).abefore_agent({}, None)
        assert "files_mounted" not in first[STATE_BASELINE]

        adopted = await _middleware(_session("# Notes"), files_mounted=True).abefore_agent(
            first, None
        )

        assert adopted[STATE_BASELINE]["files_mounted"] is True
        assert adopted[STATE_BASELINE]["epoch"] == first[STATE_BASELINE]["epoch"]
        assert "messages" not in adopted

    @pytest.mark.asyncio
    async def test_the_prompt_is_sent_as_the_epoch_froze_it(self):
        frozen = await _middleware(_session("# Notes"), files_mounted=False).abefore_agent(
            {}, None
        )
        renders: list[bool] = []

        def render(mounted: bool) -> str:
            renders.append(mounted)
            return f"Static system prompt, mounted={mounted}."

        sent: list[SystemMessage] = []

        async def handler(request: ModelRequest) -> ModelResponse:
            sent.append(request.system_message)
            return MagicMock()

        built_mounted = FrozenPromptMiddleware(files_mounted=True, render=render)
        await built_mounted.awrap_model_call(_request(frozen), handler)
        await built_mounted.awrap_model_call(_request(frozen), handler)
        assert [m.content for m in sent] == ["Static system prompt, mounted=False."] * 2
        assert renders == [False]

        built_unmounted = FrozenPromptMiddleware(files_mounted=False, render=render)
        await built_unmounted.awrap_model_call(_request(frozen), handler)
        await built_unmounted.awrap_model_call(_request({}), handler)
        assert [m.content for m in sent[2:]] == ["Static system prompt."] * 2
        assert renders == [False]


class TestTheChannelsParagraph:
    """The `<user_profile>` component names the chat-app settings folder when
    the build has it. The block is cached per thread, so the epoch freezes
    the value as it freezes ``files_mounted``."""

    PROFILE = {"name": "Ada", "timezone": "Europe/Paris"}
    HEADING = "## Channels"

    def _turn(self, channels: bool | None) -> BaselineContextMiddleware:
        return _middleware(
            _session("# Notes"),
            user_profile=self.PROFILE,
            user_data_counts={"portfolio_count": 2},
            switches=ProfileSwitches(channels=channels),
        )

    async def _block(self, mw, state: dict) -> tuple[dict, str]:
        update = await mw.abefore_agent(state, None) or {}
        merged = {**state, **update}
        return merged, _text(await _render(mw, merged))

    @pytest.mark.asyncio
    async def test_it_renders_with_the_folder(self):
        _, text = await self._block(self._turn(True), {})

        assert self.HEADING in text
        assert "`.agents/user/channels/`" in text
        assert "Read the README there before you edit them." in text
        assert "Use Read, Edit and Write only; Bash and code can't reach" in text

    @pytest.mark.parametrize("channels", [False, None])
    @pytest.mark.asyncio
    async def test_it_is_absent_without(self, channels):
        _, text = await self._block(self._turn(channels), {})

        assert self.HEADING not in text
        assert ".agents/user/channels" not in text

    @pytest.mark.asyncio
    async def test_the_epoch_keeps_the_value_it_froze_until_a_compaction(self):
        state, first = await self._block(self._turn(False), {})
        assert state[STATE_BASELINE]["channels_enabled"] is False

        state, second = await self._block(self._turn(True), state)
        assert second == first

        compacted = {**state, "_summarization_event": _compaction_event("msg-1")}
        state, rebuilt = await self._block(self._turn(True), compacted)
        assert state[STATE_BASELINE]["channels_enabled"] is True
        assert self.HEADING in rebuilt

    @pytest.mark.asyncio
    async def test_an_epoch_stored_before_the_value_takes_this_turns(self):
        first = await self._turn(None).abefore_agent({}, None)
        assert "channels_enabled" not in first[STATE_BASELINE]

        adopted = await self._turn(True).abefore_agent(first, None)

        assert adopted[STATE_BASELINE]["channels_enabled"] is True
        assert adopted[STATE_BASELINE]["epoch"] == first[STATE_BASELINE]["epoch"]
        assert "messages" not in adopted

    def test_the_value_round_trips_through_the_checkpoint(self):
        epoch = BaselineEpoch(channels_enabled=True, stored=True)

        assert BaselineEpoch.from_state(epoch.to_state()).channels_enabled is True
        assert "channels_enabled" not in BaselineEpoch().to_state()


def test_a_summary_written_before_the_block_went_alone_restates_nothing():
    """Its text already rides with the block, so restating it after the kept
    turns would send it twice."""
    from harness.agent.middleware.runtime_context.baseline import _compaction_note
    from src.llms.provider_compaction import SIDECAR_KEY

    def event(**marker):
        carried = {"block": {"type": "compaction", "content": "x"}, "origin": "anthropic"}
        carried |= {"text": "pointers", **marker}
        summary = HumanMessage("[Context Summary] s", additional_kwargs={SIDECAR_KEY: carried})
        return {"summary_message": summary}

    assert _compaction_note(event(alone=True)) == "pointers"
    assert _compaction_note(event()) is None


@pytest.mark.asyncio
async def test_a_rebuild_after_a_summary_whose_note_the_call_carries_sends_it_once():
    """Compaction adds a native summary's note row to the call that answers
    from a summary keeping no turn, ahead of the history the state holds; the
    rebuild that call answers reads it there and restates no second note."""
    from harness.agent.middleware.runtime_context.durable import written_row
    from harness.agent.middleware.runtime_context.restate import summary_note_row
    from harness.agent.middleware.runtime_context.state import answering_from_rebuild
    from src.llms.provider_compaction import SIDECAR_KEY

    carried = {
        "block": {"type": "compaction", "content": "x"},
        "origin": "anthropic",
        "text": "pointers",
        "alone": True,
    }
    summary = HumanMessage(
        "[Context Summary] s", id="sum-1", additional_kwargs={SIDECAR_KEY: carried}
    )
    event = {"cutoff_index": 1, "anchor_message_id": "new", "summary_message": summary}
    new = HumanMessage("Get b.", id="new")
    note = written_row(summary_note_row("pointers", "sum-1", datetime(2026, 12, 19, tzinfo=UTC)))
    # Built in a bot's scope the turn has since left, so a rebuild is due.
    epoch = BaselineEpoch(stored=True, configuration="general").to_state()
    mw = _middleware()

    def call(sending):
        return ModelRequest(
            model=MagicMock(spec=ChatAnthropic),
            messages=sending,
            system_prompt="Static system prompt.",
            state={"messages": [HumanMessage("Get a.", id="old"), new], STATE_BASELINE: epoch},
            tools=[],
        )

    with answering_from_rebuild({"_summarization_event": event}):
        alone = await mw._rebuilt_after_summary(call([summary, new]))
        beside = await mw._rebuilt_after_summary(call([summary, new, note]))

    def stated(rows):
        return [
            update.provenance.get("note")
            for row in rows
            if (update := runtime_update_from_message(row)) is not None
        ]

    assert alone is not None and stated(alone[1]) == ["pointers"]
    assert beside is not None and stated(beside[1]) == []
