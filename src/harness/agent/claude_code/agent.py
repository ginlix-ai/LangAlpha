"""A Claude Code turn, built from the agent a langalpha turn would run.

The agent is built as for any turn, and Claude Code takes from it the system
prompt, the tool node with every tool-call middleware around it, and the
hooks a turn opens with, which write the turn's rows and freeze the baseline.
Claude Code runs the model loop, so nothing that wraps a model call runs on
these turns, and the turn's rows and baseline reach Claude in the turn's own
message instead (``runtime.turn_prompt``). Where the CLI runs, and on which
token, is the launcher's, which the caller picks (the server's
``turn_launcher``): on the user's own computer or in a cloud
sandbox (``SSHLauncher``), or on a self-hosted worker configured to run
it locally (``LocalLauncher``).

A call that may wait for the user (``waits_for_user``) is held until the
model-side hooks a langalpha turn runs before its calls (``_HOLDS`` and the
build's direct-tool guards: the credit gate, a hand-off or what a part's
guard puts to the user) have run, and the rows a langalpha turn writes
before a model call (``_OPENING_ROWS``) open the turn.
The plan's model-call hooks (its check-in, nudge and close-out) the runtime
asks itself where its next request starts (``agent_plan``).

The pieces are read off the compiled agent's builder by the names
``create_agent`` gives them (``tools``, ``<middleware>.before_agent``), since it
is the one place the stack is composed; ``test_agent.py`` pins that shape.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any

from langchain_core.runnables import RunnableConfig

from harness.agent.claude_code.agent_plan import AgentPlan
from harness.agent.claude_code.cli import RuntimeSpec, billing_of
from harness.agent.claude_code.cli_waits import CliWaits
from harness.agent.claude_code.compaction import NO_RULES, CompactionRules
from harness.agent.claude_code.launcher import Launcher
from harness.agent.claude_code.mid_turn import TaskSteering
from harness.agent.claude_code.runtime import TURN_KEY, Baseline, ClaudeTurn, build_claude_code_graph
from harness.agent.middleware import ask_user
from harness.agent.middleware.background_subagent.event_capture import (
    SubagentEventCaptureMiddleware,
    SubagentToolResultCaptureMiddleware,
)
from harness.agent.middleware.comment_guidance import CommentGuidanceMiddleware
from harness.agent.middleware.credit_gate import CreditGateMiddleware
from harness.agent.middleware.file_mount_notice import FileMountNoticeMiddleware
from harness.agent.middleware.preapproval import PreapprovalMiddleware
from harness.agent.middleware.steering import SteeringMiddleware
from harness.agent.middleware.turn_end import ending_round, ends_turn
from harness.agent.middleware.wakeups import WakeupCancelNoticeMiddleware
from harness.agent.parts import DirectToolGuard
from harness.core.claude_code_clis import CliQueue
from src.llms.claude_code import ClaudeCodeTarget

#: The middleware whose model hooks a held call passes before it runs, as a
#: langalpha turn's calls pass them after its model step, with the build's
#: direct-tool guards. A call they stop for has to be one ``waits_for_user``
#: holds, or the credit gate's.
_HOLDS = (CreditGateMiddleware, PreapprovalMiddleware)
#: The middleware whose model-call hooks write rows the turn opens with.
_OPENING_ROWS = (WakeupCancelNoticeMiddleware, FileMountNoticeMiddleware)


def waits_for_user(held: frozenset[str]):
    """Which calls may wait for the user: a question, or a call of a tool a
    guard or a preapproval may put to the user (``held``)."""

    def waits(name: str, args: Mapping[str, Any]) -> bool:
        return name == ask_user.TOOL_NAME or name in held

    return waits


def _abandon(
    guards: Sequence[DirectToolGuard],
) -> Callable[[Any, Sequence[Mapping[str, Any]]], Awaitable[None]] | None:
    """Each guard's drop of the calls a later run cut off, in order."""
    if not guards:
        return None
    if len(guards) == 1:
        return guards[0].abandon

    async def abandon(message: Any, calls: Sequence[Mapping[str, Any]]) -> None:
        for guard in guards:
            await guard.abandon(message, calls)

    return abandon


def _with_turn(config: RunnableConfig, turn: ClaudeTurn) -> RunnableConfig:
    return {**config, "configurable": {**(config.get("configurable") or {}), TURN_KEY: turn}}


class ClaudeCodeGraph:
    """The turn graph, used as any turn's graph is, each run on a ``ClaudeTurn`` of its own.

    One compiled graph can serve several runs, as a subagent's serves each of
    its tasks, so the turn, and the CLI it starts, belong to the run, which
    goes through ``astream`` or ``ainvoke``. Either closes the turn however
    the run ends, in the run's own task, and only after the graph's own run,
    so no step is still using the CLI when it goes; everything else is the
    compiled graph's.

    A run takes as input only the keys ``takes`` names, those the agent it
    runs takes, as ``create_agent``'s graph drops the rest: a subagent's run
    is handed its parent's whole state, private channels and Claude session
    included, which are the parent's own.
    """

    def __init__(self, graph: Any, turn: Callable[..., ClaudeTurn], takes: frozenset[str] | None = None, *,
                 compaction: CompactionRules = NO_RULES) -> None:
        self.graph = graph
        self._turn = turn
        self._takes = takes
        #: The rules its turns compact by, the user's settings as built.
        self.compaction = compaction

    def _input(self, input: Any) -> Any:
        if self._takes is None or not isinstance(input, Mapping):
            return input
        return {k: v for k, v in input.items() if k in self._takes}

    def turn(self, config: RunnableConfig) -> ClaudeTurn:
        """A turn for the run ``config`` names: its thread, and its namespace, a subagent task's for a task's run."""
        configurable = config.get("configurable") or {}
        if not (thread := configurable.get("thread_id")):
            raise RuntimeError("a Claude Code turn runs for a user, on a thread")
        return self._turn(thread_key=str(thread), checkpoint_ns=configurable.get("checkpoint_ns") or "")

    async def ainvoke(self, input: Any, config: RunnableConfig, **kwargs: Any) -> Any:
        turn = self.turn(config)
        try:
            return await self.graph.ainvoke(self._input(input), _with_turn(config, turn), **kwargs)
        finally:
            await turn.close()

    async def astream(self, input: Any, config: RunnableConfig, **kwargs: Any) -> AsyncIterator[Any]:
        turn = self.turn(config)
        stream = self.graph.astream(self._input(input), _with_turn(config, turn), **kwargs)
        try:
            async for event in stream:
                yield event
        finally:
            try:
                await stream.aclose()
            finally:
                await turn.close()

    def invoke(self, input: Any, config: RunnableConfig | None = None, **kwargs: Any) -> Any:
        raise NotImplementedError("a Claude Code run runs through astream or ainvoke")

    def __getattr__(self, name: str) -> Any:
        return getattr(self.graph, name)


def claude_code_graph(
    agent: Any, *, system_prompt: str, target: ClaudeCodeTarget, user_id: str | None,
    checkpointer: Any, launcher: Callable[[CliQueue], Launcher], entry: Sequence[Any] = (),
    compaction: CompactionRules, middleware: Sequence[Any] = (), baseline: Baseline | None = None,
    steering: SteeringMiddleware | TaskSteering | None = None, alert_senders: frozenset[str] = frozenset(),
    plan: AgentPlan | None = None, shared: bool = False,
    comment_guidance: CommentGuidanceMiddleware | None = None,
    guards: Sequence[DirectToolGuard] = (),
) -> ClaudeCodeGraph:
    """The turn graph for ``agent``, the compiled agent ``create_agent`` built.

    ``entry`` are the middleware whose turn-entry hooks run first, in order,
    then the opening rows' and the holds' hooks of ``middleware``, the agent's
    stack, in the order ``create_agent`` runs them. ``baseline`` renders the thread's frozen baseline, and ``steering`` is the
    agent's own, which the turn takes in what is sent into the thread with
    between tool calls and as each query ends, coming back for a notice of
    ``alert_senders`` as a langalpha turn does. ``plan`` is the agent's plan
    as the turn asks its check-in, nudge and close-out itself, where the
    agent keeps one. ``comment_guidance`` is the agent's own, whose
    guidance the turn sends after each message carrying comments. The user is who
    Claude Code is told the device belongs to, so a graph without one is
    refused, and each run's thread and namespace name its working
    directory (``ClaudeTurn.run_key``). ``launcher`` makes where a turn's
    CLI runs, one for each turn, since a launcher serves one run at a time,
    told of the turn's waits for one of its computer's CLIs where it shows them,
    and ``compaction`` says when Claude's session compacts and moves to this
    build's prompt and tools. ``guards`` are the build's direct-tool guards,
    also in ``middleware``: a call of a tool one of them holds waits for the
    user, their hooks run with the holds', and each drops what it recorded
    for the calls a later run cut off.
    """
    if not user_id:
        raise RuntimeError("a Claude Code turn runs for a user, on a thread")
    nodes = agent.builder.nodes
    tool_node = nodes["tools"].runnable
    held = frozenset().union(
        *(guard.held_tools for guard in guards),
        *(m.held_tools for m in middleware if isinstance(m, PreapprovalMiddleware)),
    )
    spec = RuntimeSpec(
        system_prompt=system_prompt,
        model=target.model,
        tools=list(tool_node.tools_by_name.values()),
        billing=billing_of(target),
        effort=target.effort,
        waits=waits_for_user(held),
        ends_turn=ends_turn,
        ends_round=ending_round,
        shared=shared,
        comment_guidance=comment_guidance,
    )
    def turn(**run: str) -> ClaudeTurn:
        waits = CliWaits()
        return ClaudeTurn(spec, launcher(waits), identity=user_id, baseline=baseline, compaction=compaction,
                          steering=steering, alert_senders=alert_senders, waits=waits, **run)

    def hooks(of: Sequence[Any], hook: str) -> list[tuple[str, Any]]:
        return [(name, nodes[name].runnable) for m in of if (name := f"{m.name}.{hook}") in nodes]

    holds = [m for m in middleware if isinstance(m, _HOLDS) or any(m is guard for guard in guards)]
    capture = next((m for m in middleware if isinstance(m, SubagentEventCaptureMiddleware)), None)
    results = next((m for m in middleware if isinstance(m, SubagentToolResultCaptureMiddleware)), None)
    graph = build_claude_code_graph(
        tool_node,
        entry=hooks(entry, "before_agent") + hooks([m for m in middleware if isinstance(m, _OPENING_ROWS)], "before_model"),
        pause=hooks(holds, "before_model") + hooks(holds[::-1], "after_model"),
        checkpointer=checkpointer,
        abandon=_abandon(guards),
        on_reply=capture.capture if capture else None,
        on_answer=results.capture if results else None,
        plan=plan,
    ).with_config({"recursion_limit": agent.config["recursion_limit"]})
    builder = agent.builder
    return ClaudeCodeGraph(graph, turn, frozenset(builder.schemas[builder.input_schema]), compaction=compaction)
