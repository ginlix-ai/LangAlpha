"""Firing an idle compaction the sweeper claimed (``services.idle_compaction``).

The summary runs outside the thread mutation fence, on the checkpoint the
completed turn left, so a user who comes back while it runs is never held,
stopped or refused: the firing reads the run ledger every second and
gives itself up once a run starts on the thread, whose turn then reads the
cache warm. Only the install is fenced, and only while the thread still
points at that checkpoint, so it lands on exactly the state it summarized.

Nothing is fired on a thread with a step waiting on the user, whose answer a
write would leave nothing to resume, or with anything set to report back to
it, whose wake turn should find the context as the agent left it. The
computer is used only while it runs and is never kept up by the firing,
except one the idle sweep stops, which has mostly stopped by any firing: with
``idle_compact.start_computer`` on, the firing acquires it as a turn does,
starting it where it is stopped, and the sweep stops it after
(``_hold_computer``).

A Claude Code thread's firing (``CC``) has the CLI compact the session, as a
manual /compact does, on the turn's own credential and the computer its CLI
runs on, which is not started for it either. Where that is not the
workspace's computer (another of the user's own, or this server's worker),
the firing uses none of the workspace's: it compacts on the session's own
prompt and tools, which are all a compaction sends, with the agent detached
from that computer (``_detached_agent``).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from harness.agent.middleware.compaction import IdleCompact, IdleSkipped
from harness.agent.middleware.compaction.compact import NoOwnSummary
from harness.agent.middleware.compaction.idle import FEATURE, IDLE_DEADLINE_MARGIN_S
from harness.agent.middleware.compaction.measure import measured_tokens
from harness.agent.middleware.compaction.rebuild import LAST_ANSWER_KEY, forced_under_threshold
from harness.agent.middleware.runtime_context.state import as_dict
from harness.core.sandbox.attach_only import SandboxNotRunning
from src.llms.claude_code import SLOTS_FULL, ClaudeCodeTarget, ClaudeTurnFailed
from src.server.services.computer_manager import attach_only
from src.server.services.features import user_feature_enabled
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.agent_profiles import EVERY_PART, TurnScope
from src.server.services.idle_compaction import Kind, can_use_computer, log_idle, starts_computer

if TYPE_CHECKING:
    from harness.agent.claude_code.launcher import Launcher
    from harness.agent.transcript.pointer import ReachOnly
    from harness.config.agent import CompactionConfig
    from src.server.handlers.thread_maintenance import SummaryWrite, ThreadAgent

logger = logging.getLogger(__name__)

#: How often, in seconds, the summary looks for a run started on its thread:
#: one indexed read, at most two firings a worker.
POLL_S = 1.0


@dataclass(frozen=True)
class _Thread:
    meta: dict[str, Any]
    route: Any
    #: The workspace's computer, as read before the firing, None where none
    #: is bound, and the workspace it is reached through (Home's stand-in
    #: for a Chief of Staff thread while it runs there).
    computer: dict[str, Any] | None
    runs_in: str
    #: The scope the thread's turns run with (a bot's profile and switches),
    #: which a check of the session's pin reads, as its turn start does.
    scope: TurnScope = EVERY_PART


class _Skip(Exception):
    def __init__(self, event: str, reason: str) -> None:
        super().__init__(reason)
        self.event = event
        self.reason = reason


async def fire(row: dict[str, Any]) -> None:
    """Fire one claimed row, logging how it ended: installed, or skipped
    before the model call, or discarded after it started."""
    thread_id, kind = row["thread_id"], row["kind"]
    try:
        _unless_before_deadline(row)
        thread = await _precheck(row)
        config = await _turn_config(row, thread)
        async with _summary_agent(row, thread, config) as agent:
            kind = await _summarize_and_install(row, thread, agent, config.llm_client)
    except _Skip as skip:
        log_idle(skip.event, thread_id, skip.reason, kind)
    except asyncio.CancelledError:
        # A worker stopping; the install, if it began, runs to its end.
        log_idle("discard", thread_id, "shutdown", kind)
        raise
    except IdleSkipped as skip:
        log_idle("skip", thread_id, skip.reason, kind)
    except SandboxNotRunning:
        log_idle("skip", thread_id, "computer_stopped", kind)
    except NoOwnSummary:
        log_idle("discard", thread_id, "native_failed", kind)
    except ClaudeTurnFailed as e:
        # Its CLI refused or failed as a turn's would: logged in, the plan,
        # the computer it runs on, or a computer too busy to start it at all.
        log_idle("skip" if e.kind in SLOTS_FULL else "discard", thread_id, f"claude_code_{e.kind}", kind)
    except TimeoutError:
        log_idle("discard", thread_id, "timeout", kind)
    except HTTPException as e:
        log_idle("skip", thread_id, "unavailable", kind, status=e.status_code)
    except Exception:
        logger.warning("[Compaction] idle firing failed thread_id=%s", thread_id, exc_info=True)
        log_idle("discard", thread_id, "error", kind)
    else:
        log_idle("installed", thread_id, "summarized", kind)


async def _precheck(row: dict[str, Any]) -> _Thread:
    """What drops a claim before anything is built: the user turned the
    feature off since the arm, the thread moved off the turn's checkpoint, a
    run started since the one that armed it, the thread archived, a step
    waits on the user, a rebuild that no deploy, urgent prompt or change of
    configuration made due (``forced_under_threshold``, on the turn's own
    ``floor_tokens``, in the thread's scope), or something set to report
    back before the entry expires."""
    from src.server.contracts.group_chat import is_outside_conversation
    from src.server.database.computer import get_computer_for_workspace
    from src.server.database.conversation import get_thread_by_id, threads_read
    from src.server.services.agent_profiles import read_turn_scope
    from src.server.services.home_placement import runs_in
    from src.server.services.thread_agent import thread_route
    from src.server.utils.checkpoint_helpers import build_checkpoint_config, get_checkpointer, interrupt_records
    from src.tools.thread_status.tool import pending_work

    thread_id, base = row["thread_id"], row["base_checkpoint_id"]
    if not await user_feature_enabled(row["user_id"], FEATURE):
        raise _Skip("skip", "feature_off")
    if (await threads_read.get_thread_branch_read(thread_id)).checkpoint_id != base:
        raise _Skip("skip", "moved")
    if await _returned(thread_id, row["armed_by_run_id"]):
        raise _Skip("skip", "superseded")
    thread = await get_thread_by_id(thread_id)
    if (thread or {}).get("archived_at"):
        raise _Skip("skip", "archived")
    if is_outside_conversation(thread):
        raise _Skip("skip", "outside_chat")
    saved = await get_checkpointer().aget_tuple(build_checkpoint_config(thread_id, base))
    if saved is None:
        raise _Skip("skip", "moved")
    if interrupt_records(saved.pending_writes):
        raise _Skip("skip", "waiting_on_user")
    values = saved.checkpoint.get("channel_values") or {}
    meta, route = await thread_route(thread_id, row["user_id"])
    scope = await read_turn_scope(meta, user_id=route.owner_id)
    if row["kind"] == "I1":
        floor = as_dict(values.get(LAST_ANSWER_KEY)).get("floor_tokens") or 0
        # In the thread's scope: its pin is compared with the configuration its turns run with.
        with scope.bound():
            forced, _ = forced_under_threshold(values, measured_tokens(values) or 0, floor, claude=True, cold=True)
        if not forced:
            raise _Skip("skip", "not_due")
    pending = await pending_work(
        thread_id, row["user_id"], analysts=route.role == "chief_of_staff", before=_expiry(row)
    )
    if pending is not None:
        raise _Skip("skip", f"pending_{pending}")
    # The computer the summary would use: for Home while its machine can't
    # be reached, the stand-in already placed (none is placed for this).
    workspace_id = await runs_in(row["user_id"], str(meta["workspace_id"]), make=False)
    return _Thread(meta, route, await get_computer_for_workspace(workspace_id), workspace_id, scope)


async def _turn_config(row: dict[str, Any], thread: _Thread) -> Any:
    """The thread's next turn's config, which the summary runs on, or a skip
    where its model moved to or off Claude Code since the arm."""
    from src.server.handlers.thread_maintenance import _resolver
    from src.server.services.llm import thread_model

    thread_id, user_id = row["thread_id"], row["user_id"]
    config = await thread_model.resolve_turn_config(
        user_id,
        thread_id,
        named=None,
        held=thread.meta.get("llm_model"),
        # On the thread's own model and credential or not at all: nobody is
        # waiting for this summary, and another model reads none of the cache.
        fall_back=False,
        resolve=await _resolver(user_id, thread_id, thread.meta, thread.route),
    )
    # Only Claude Code compacts its session, and only its session: a thread
    # whose model moved to or off it since the arm would summarize another
    # model's context.
    if isinstance(getattr(config, "llm_client", None), ClaudeCodeTarget) != (row["kind"] == "CC"):
        raise _Skip("skip", "model_changed")
    return config


@asynccontextmanager
async def _summary_agent(row: dict[str, Any], thread: _Thread, config: Any) -> AsyncIterator[ThreadAgent]:
    """The thread's agent for its summary, built as its next turn's would be,
    on the workspace's computer (``_hold_computer``), or detached from it
    where a Claude Code thread's CLI runs elsewhere (``_detached_agent``).
    Either is used only while it runs (``attach_only``) until the block ends."""
    from src.server.handlers.thread_maintenance import _thread_agent

    if row["kind"] == "CC":
        await _session_due(row, config, scope=thread.scope)
        # Only a Claude Code thread loads the SDK.
        from src.server.services.claude_code.launchers import off_computer_launcher

        admitted = getattr(config, "claude_code_admitted", None)
        launcher = (
            off_computer_launcher(admitted, user_id=row["user_id"], workspace_id=thread.runs_in)
            if admitted is not None
            else None
        )
        if launcher is not None:
            log_idle("detached", row["thread_id"], "cli_off_computer", row["kind"])
            with attach_only():
                yield await _detached_agent(row, thread, config, launcher)
            return
    await _hold_computer(row, thread, config.compaction)
    async with AsyncExitStack() as held:
        with attach_only():
            yield await _thread_agent(
                row["thread_id"],
                "idle_compact",
                config=config,
                user_id=row["user_id"],
                held=held,
                route=thread.route,
                checkpoint_id=row["base_checkpoint_id"],
            )


async def _hold_computer(row: dict[str, Any], thread: _Thread, settings: CompactionConfig) -> None:
    """Drop the claim where the workspace's computer is not there, is stopped
    and not one the firing starts (``can_use_computer``), or is out of reach.
    One the idle sweep stops is acquired as a turn acquires it, started where
    it is stopped. Nobody is there, so that counts as a warm start ahead of
    their next message: the sweep keeps it past a summary's budget
    (``compaction_timeout``) and stops it after by its own rules, which see
    every other use of it. Any other is used only while it runs."""
    from src.server.services.ssh_tunnel_reach import computer_unreachable
    from src.server.services.workspace_manager import WorkspaceManager

    computer = thread.computer
    if not can_use_computer(computer, settings):
        raise _Skip("skip", "computer_stopped")
    if await computer_unreachable(computer):
        raise _Skip("skip", "computer_unreachable")
    if not starts_computer(computer, settings):
        return
    try:
        with computer_cause("compact", client=None, detail="idle", use="warm"):
            await WorkspaceManager.get_instance().get_session_for_workspace(thread.runs_in, user_id=row["user_id"])
    except Exception as e:
        logger.warning("[Compaction] idle start failed thread_id=%s: %s", row["thread_id"], e)
        raise _Skip("skip", "start_failed") from e
    if computer.get("status") != "running":
        log_idle("start", row["thread_id"], "computer_stopped", row["kind"], computer_id=str(computer["computer_id"]))


async def _summarize_and_install(row: dict[str, Any], thread: _Thread, agent: ThreadAgent, target: Any) -> Kind:
    """Summarize the thread and install the summary; the kind installed."""
    from src.server.handlers.thread_maintenance import _recorded

    async with _recorded(agent, "idle_compact") as tracker:
        if isinstance(target, ClaudeCodeTarget):
            write, kind = await _session_summary(agent, row)
        else:
            write, kind = await _agent_summary(agent, row)
        _warn_cold_read(row, kind, tracker.get_per_call_records())
        # Shielded: a stop landing between the write and its pointer advance
        # would leave the summary beside the pointer, where the next turn reads it.
        await asyncio.shield(_install(agent, write.values, row, thread))
        await _announce(row, thread, write)
    return kind


async def _detached_agent(row: dict[str, Any], thread: _Thread, config: Any, launcher: Launcher) -> ThreadAgent:
    """The thread's Claude Code agent as far as a compaction whose CLI runs
    off the workspace's computer needs it, made without that computer. Its
    state is read and written through ``session_graph``, the turn graph's
    channels with none of its steps. It compacts on the session's own pin
    (``RuntimeSpec.detached``), by the rules the turn's build reads, and its
    summaries point at the transcript the workspace's computer serves, so the
    request sends the prefix the turn cached."""
    from harness.agent.claude_code.agent import ClaudeCodeGraph
    from harness.agent.claude_code.cli import RuntimeSpec
    from harness.agent.claude_code.compaction import CompactionRules
    from harness.agent.claude_code.runtime import BETWEEN_TURNS_NODE, ClaudeTurn, session_graph
    from src.server.handlers.thread_maintenance import ThreadAgent, _previous_run
    from src.server.services.agent_profiles import read_turn_scope
    from src.server.services.shared_workspaces.turn import TurnIdentity
    from src.server.utils.checkpoint_helpers import build_checkpoint_config, get_checkpointer

    thread_id, user_id = row["thread_id"], row["user_id"]
    graph = session_graph(get_checkpointer())
    state, transcripts, previous, identity, scope = await asyncio.gather(
        asyncio.wait_for(graph.aget_state(build_checkpoint_config(thread_id, row["base_checkpoint_id"])), timeout=10.0),
        _transcripts(thread_id, thread.computer),
        _previous_run(thread_id),
        TurnIdentity.of(user_id, thread.route.owner_id, meta=thread.meta),
        # A bot's conversation compacts with the parts its turns run with.
        read_turn_scope(thread.meta, user_id=thread.route.owner_id),
    )
    messages = (state.values or {}).get("messages") or []
    if not messages:
        raise _Skip("skip", "moved")
    rules = CompactionRules.of(config.compaction, previous, backend=transcripts, workspace_id=thread.runs_in)
    spec = RuntimeSpec.detached(config.llm_client)

    def turn(**run: str) -> ClaudeTurn:
        return ClaudeTurn(spec, launcher, identity=identity.sender, compaction=rules, **run)

    return ThreadAgent(
        thread_id=thread_id,
        graph=ClaudeCodeGraph(graph, turn, compaction=rules),
        state=state,
        messages=messages,
        workspace_id=str(thread.meta["workspace_id"]),
        backend=None,
        project=None,
        parts_scope=scope.parts,
        ceiling=scope.ceiling,
        bot_memory=scope.bot_memory,
        claude_code=True,
        recorded_as=identity.recorded_as,
        writes_as=BETWEEN_TURNS_NODE,
    )


async def _transcripts(thread_id: str, computer: dict[str, Any] | None) -> ReachOnly:
    """Where the thread's transcripts reach the tools of the workspace's
    computer (``computer``), as its turn's backend reaches them, a fork's
    naming the chats it borrows from; nowhere without a computer."""
    from harness.agent.transcript.pointer import ReachOnly
    from harness.core.sandbox.livefs_mount import TranscriptReach
    from src.server.database.conversation.threads_read import get_thread_metadata
    from src.server.services.forks.model import ForkLineage
    from src.server.services.forks.start import ThreadStart
    from src.server.services.livefs.history_files import computer_history

    if computer is None:
        return ReachOnly(None)
    lineage, history = await asyncio.gather(
        get_thread_metadata(thread_id), computer_history(str(computer["computer_id"]))
    )
    start = ThreadStart.of(ForkLineage.of(lineage))
    return ReachOnly(TranscriptReach(history, shell=False, origin=start.origin))


async def _announce(row: dict[str, Any], thread: _Thread, write: SummaryWrite) -> None:
    """Tell the user's open tabs the summary landed, as a manual /compact's
    answer tells the tab that asked. A shared workspace's thread is announced
    through its organization, which says who may read it, or to nobody while
    that cannot be read."""
    from src.server.database.shared_workspaces import is_holder
    from src.server.services.shared_workspaces.access import shared_org_of
    from src.server.services.idle_compaction import publish_thread_compacted

    workspace_id = str(thread.meta["workspace_id"]) if thread.meta.get("workspace_id") else None
    try:
        # A shared thread's other members may have it open too.
        shared_org = await shared_org_of(workspace_id)
    except Exception:
        shared_org = None
    if shared_org is None and is_holder(thread.route.owner_id):
        return
    await publish_thread_compacted(
        user_id=row["user_id"],
        thread_id=row["thread_id"],
        workspace_id=workspace_id,
        original_message_count=write.props["original_message_count"],
        summary_text=write.summary_text,
        shared_org=shared_org,
    )


async def _agent_summary(agent: Any, row: dict[str, Any]) -> tuple[SummaryWrite, Kind]:
    """The agent's own summary, and its kind: a deploy since the arm may have
    made a summary keeping the tail a rebuild, which keeps no turns. The
    deadline is read again here, since starting the computer can take a part
    of the cache window."""
    from src.server.handlers.thread_maintenance import compaction_write

    _unless_before_deadline(row)
    compaction = await _unless_returned(lambda: agent.ask(IdleCompact()), row["thread_id"], row["armed_by_run_id"])
    return await compaction_write(agent, compaction), "I2" if compaction.preserved else "I1"


async def _session_due(row: dict[str, Any], config: Any, *, scope: TurnScope = EVERY_PART) -> None:
    """Drop a Claude Code firing its checkpoint already shows not due, before
    any computer is touched: the session's records must still show it due by
    the user's settings now (``CompactionRules.idle_plan``), since a deploy
    since the arm can take the move it was due away, and a setting turned off
    since, the compaction. Whether the turn's send kept the full context is
    that send's, which no setting changes. Judged in the thread's ``scope``,
    whose configuration its pin is compared with.

    Only on the model and effort the turn ran on (``ClaudeTurn.reading``),
    which the next turn's target must still name: the cache is keyed by
    both, and a choice changed since writes no checkpoint. Not with a call
    Claude Code deferred waiting on the user, which the compaction's CLI
    would hold for its whole budget."""
    from harness.agent.claude_code.compaction import CompactionRules
    from harness.agent.claude_code.runtime import session_graph
    from harness.agent.claude_code.session import RULES_KEY, awaiting_user
    from src.server.utils.checkpoint_helpers import build_checkpoint_config, get_checkpointer

    state = await asyncio.wait_for(
        session_graph(get_checkpointer()).aget_state(build_checkpoint_config(row["thread_id"], row["base_checkpoint_id"])),
        timeout=10.0,
    )
    values, target = state.values or {}, config.llm_client
    rules = values.get(RULES_KEY) or {}
    if (rules.get("model"), rules.get("effort")) != (target.model, target.effort):
        raise _Skip("skip", "request_changed")
    if awaiting_user(values.get("claude_session"), values.get("messages") or []):
        raise _Skip("skip", "waiting_on_user")
    judged = replace(CompactionRules.of(config.compaction, None), keep_full_context=bool(rules.get("keep_full_context")))
    with scope.bound():
        due, reason = judged.idle_plan(values.get("claude_session") or {})
    if not due:
        raise _Skip("skip", reason)


async def _session_summary(agent: Any, row: dict[str, Any]) -> tuple[SummaryWrite, Kind]:
    """The CLI's compaction of the thread's Claude Code session, which
    ``_session_due`` found due, unless past the deadline, which the build and
    the CLI's start may have taken it past since the claim."""
    from claude_agent_sdk import CLIConnectionError

    from src.server.handlers.thread_maintenance import session_compaction_write

    _unless_before_deadline(row)
    try:
        session = await _unless_returned(agent.compact_claude_code, row["thread_id"], row["armed_by_run_id"])
    except CLIConnectionError as e:
        # The CLI never connected.
        raise _Skip("skip", "cli_unavailable") from e
    if session is None:
        raise _Skip("discard", "nothing_to_compact")
    return session_compaction_write(session), "CC"


def _warn_cold_read(row: dict[str, Any], kind: Kind, calls: list[dict[str, Any]]) -> None:
    """Warn of a summary that wrote more of its prompt to the cache than it
    read: every firing is timed to read a warm entry, so that is one that
    missed, and the call paid the write it was armed to spare. The counts
    are the calls' usage (``idle_compact``'s row); ``expires_in_s`` is how
    long the entry it meant to read had left by its arm's reckoning."""
    usage = [c.get("usage") or {} for c in calls]
    read = sum(u.get("cached_tokens") or 0 for u in usage)
    written = sum((u.get("cache_5m_tokens") or 0) + (u.get("cache_1h_tokens") or 0) for u in usage)
    if read >= written:
        return
    logger.warning(
        "[Compaction] idle=cold_read kind=%s thread_id=%s cache_read=%d cache_write=%d expires_in_s=%d",
        kind,
        row["thread_id"],
        read,
        written,
        (_expiry(row) - datetime.now(UTC)).total_seconds(),
    )


def _unless_before_deadline(row: dict[str, Any]) -> None:
    """Past the deadline the entry would expire under the summary, which
    would write the history at the write rate."""
    if datetime.now(UTC) > row["deadline"]:
        raise _Skip("discard", "past_deadline")


def _expiry(row: dict[str, Any]) -> datetime:
    """When the cache entry the firing reads expires: anything set to report
    back before then would find the context warm as the agent left it."""
    return row["deadline"] + timedelta(seconds=IDLE_DEADLINE_MARGIN_S)


async def _returned(thread_id: str, run_id: str) -> bool:
    """Whether a run started on the thread since ``run_id``, the one that armed
    the firing, live or not."""
    from src.server.database.runs import lifecycle as tl_db

    latest = await tl_db.get_latest_run_id(thread_id)
    return latest is not None and latest != run_id


async def _unless_returned(ask: Callable[[], Awaitable[Any]], thread_id: str, run_id: str) -> Any:
    """``ask``'s answer, within the compaction timeout, unless a run starts
    on the thread first: then the call is cancelled and nothing is kept. A
    run that started while the agent was built is caught before the call,
    whose first step exports the transcript of the checkpoint it summarizes
    under the thread's newest one."""
    from src.config.settings import get_compaction_timeout

    if await _returned(thread_id, run_id):
        raise _Skip("skip", "user_returned")
    task = asyncio.ensure_future(ask())
    try:
        async with asyncio.timeout(get_compaction_timeout()):
            while True:
                done, _ = await asyncio.wait({task}, timeout=POLL_S)
                if done:
                    return task.result()
                if await _returned(thread_id, run_id):
                    raise _Skip("discard", "user_returned")
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _install(agent: Any, values: dict[str, Any], row: dict[str, Any], thread: _Thread) -> None:
    """Install the summary's ``values`` under the mutation fence, which refuses while a
    run or a tail writer holds the thread, and only on the checkpoint it was
    written from with no run started since, nothing set to report back and
    nothing waiting on the user: a run that failed before its commit leaves
    its steps beside the pointer, where the next turn reads them, and a
    write onto the checkpoint would drop them. The write is manual
    /compact's, with its marker, and its pointer advance is a compare-and-set
    from that checkpoint."""
    from src.server.database.conversation import threads_read
    from src.server.handlers.thread_maintenance import _hold_thread_mutation
    from src.server.utils.checkpoint_helpers import build_checkpoint_config, get_checkpointer, interrupt_records
    from src.tools.thread_status.tool import pending_work

    thread_id, base = row["thread_id"], row["base_checkpoint_id"]
    try:
        # As manual /compact's: a send landing in the install's milliseconds
        # is held as compacting, which it is.
        async with _hold_thread_mutation(thread_id, "compact") as mutation:
            if (await threads_read.get_thread_branch_read(thread_id)).checkpoint_id != base:
                raise _Skip("discard", "moved")
            if await _returned(thread_id, row["armed_by_run_id"]):
                raise _Skip("discard", "superseded")
            saver = mutation.saver or get_checkpointer()
            saved = await saver.aget_tuple(build_checkpoint_config(thread_id, base))
            if saved is None or interrupt_records(saved.pending_writes):
                raise _Skip("discard", "waiting_on_user")
            pending = await pending_work(
                thread_id, row["user_id"], analysts=thread.route.role == "chief_of_staff", before=_expiry(row)
            )
            if pending is not None:
                raise _Skip("discard", f"pending_{pending}")
            if not await agent.write(values, "idle_compact", saver=mutation.saver):
                raise _Skip("discard", "moved")
    except HTTPException as e:
        # The fence refuses with 409 or 503; a write that fails raises others.
        raise _Skip("discard", "fence_refused" if e.status_code in (409, 503) else "write_failed") from e
