"""The three runtime-context middlewares, built together.

They tell the model what world it is running in, and each has a position in
the stack it has to take relative to the others (see ``ContextMiddleware``).
Built here as one unit, a change to that wiring cannot land in one of them and
miss the rest.
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from langgraph.config import get_config

from harness.agent.middleware.runtime_context import (
    BaselineContextMiddleware,
    BaselineSources,
    BlockReader,
    RowCarrierMiddleware,
    TurnContext,
    TurnContextMiddleware,
)
from harness.agent.middleware.runtime_context.clock import turn_calendar
from harness.agent.middleware.runtime_context.epoch import Workspace
from harness.agent.middleware.runtime_context.profile import (
    ProfileSwitches,
    profile_read_answered,
)
from harness.agent.roles import AgentRole


@dataclass(frozen=True, slots=True)
class ContextMiddleware:
    """The three middlewares, each named for the position it has to take.

    ``turn`` and ``baseline`` both write at the turn boundary, right after the
    turn's user message, and the order they appear in the stack is the order
    their rows land in: the turn row first (when the turn opened, the market
    session, the gap since the last turn, the run context), then the baseline's
    rows for whatever moved underneath it. ``baseline`` must also follow the
    caching middlewares so its block lands after their system breakpoint and
    carries its own, and ``tail`` is innermost overall so what it carries is the
    true tail of the request and the breakpoint it pins stays on the last block.
    """

    turn: TurnContextMiddleware
    baseline: BaselineContextMiddleware
    tail: RowCarrierMiddleware


def build_context_middleware(
    *,
    now: datetime,
    guidance: str | None,
    model_name: str | None,
    turn_context: TurnContext | None = None,
    user_profile: dict | None = None,
    session: Any | None = None,
    workspace: Workspace | None = None,
    sources: BaselineSources | None = None,
    blocks: dict[str, BlockReader] | None = None,
    user_data_counts: dict[str, Any] | None = None,
    files_mounted: bool | None = None,
    role: AgentRole = "analyst",
    switches: ProfileSwitches = ProfileSwitches(),
    shared: bool = False,
) -> ContextMiddleware:
    """Wire the turn row, the per-thread baseline and the tail envelope.

    Everything from ``session`` down is the baseline's own material: the
    workspace and its sandbox to read, the store-backed tiers, and in
    ``blocks`` the harness-authored text the build states. ``role`` reaches
    the blocks whose wording differs by role; a build that names none is the
    analyst. ``shared`` is a shared workspace's build, whose baseline is given
    no profile and no zone (``SubagentContext`` likewise): several members
    write in its threads, so the sender's name and clock are the thread's no
    more than anyone's, and the turn row alone stamps the sender's zone.
    """
    turn = turn_context or TurnContext()
    preferred_market = _preferred_market(user_profile, user_data_counts)
    return ContextMiddleware(
        turn=TurnContextMiddleware(
            now=now,
            # A shared turn's stamp is in its sender's zone, and in UTC where
            # it has none: never the zone a baseline froze, which an older
            # build took from whoever started the thread.
            timezone=turn.timezone or ("UTC" if shared else None),
            preferred_market=preferred_market,
            last_turn_at=turn.last_turn_at,
            platform=turn.platform,
            device=turn.device,
            origin=turn.origin,
            surface_rules=turn.surface_rules,
            inherits_rules=turn.inherits_rules,
            disk_free_mb=turn.disk_free_mb,
            disk_known=turn.disk_known,
            home_away=turn.home_away,
            home_back=turn.home_back,
            forked=turn.forked,
            persistent=turn.persistent,
            message_ref=turn.message_ref,
        ),
        baseline=BaselineContextMiddleware(
            session=session,
            workspace=workspace,
            sources=sources,
            blocks=blocks,
            user_profile=None if shared else user_profile,
            user_data_counts=user_data_counts,
            # The product default in a shared baseline, never whoever froze
            # it; each turn's row states its sender's market.
            preferred_market=None if shared else preferred_market,
            timezone=None if shared else turn.timezone,
            guidance=guidance,
            model_name=model_name,
            files_mounted=files_mounted,
            role=role,
            switches=switches,
            shared=shared,
        ),
        tail=RowCarrierMiddleware(),
    )


def _preferred_market(
    user_profile: dict | None, user_data_counts: dict[str, Any] | None
) -> str | None:
    """The market the identity block reports, by the installed calendar, or
    None when the reads failed or no part gives a calendar.

    Both platform reads answer None on failure, and a market or a zone derived
    from a failed read is the product default rather than this user's. None
    here, for the zone as for the market, lets the turn row take what the
    frozen identity block states and the baseline carry the previous identity
    forward. ``turn.timezone`` keeps a zone the request names, which is this
    user's whatever the profile read did; the locale default its tools fall
    back to is ``tool_timezone`` and never comes here.
    """
    calendar = turn_calendar()
    if calendar is None or not profile_read_answered(user_profile) or user_data_counts is None:
        return None
    return calendar.resolve(user_profile, user_data_counts)


SkillManifest = Callable[[Any, frozenset[str]], str | None]


@dataclass(frozen=True, slots=True)
class SubagentContext:
    """What a subagent's baseline is built from, settled once per parent turn.

    The compiler builds one baseline per definition from it, since the MCP
    roster its connectors allow and the memory switch differ by definition.
    The stack those baselines join is shared, so what differs by run, the
    task's own scratchpad, is read from the run's config at its turn boundary.
    """

    timezone: str | None = None
    preferred_market: str | None = None
    #: Memory tiers.
    sources: BaselineSources | None = None
    skills: SkillManifest | None = None
    #: The thread's scratchpad folder; each task writes a folder inside it.
    scratchpad: str | None = None
    #: The parent turn's model label, for a subagent that runs the turn's model.
    model: str = ""
    #: A shared workspace's, whose baselines get no profile and no zone
    #: (``build_context_middleware``).
    shared: bool = False

    @classmethod
    def build(
        cls,
        *,
        turn_context: TurnContext | None,
        user_profile: dict | None,
        user_data_counts: dict[str, Any] | None,
        sources: BaselineSources | None,
        skills: SkillManifest | None,
        scratchpad: str | None,
        model: str,
        shared: bool = False,
    ) -> SubagentContext:
        return cls(
            timezone=None if shared else (turn_context or TurnContext()).timezone,
            # The product default in a shared baseline, as the main agent's.
            preferred_market=None if shared else _preferred_market(user_profile, user_data_counts),
            sources=(
                BaselineSources(
                    store=sources.store,
                    store_cache=sources.store_cache,
                    memory=sources.memory,
                    index_key=sources.index_key,
                )
                if sources is not None and sources.memory
                else None
            ),
            skills=skills,
            scratchpad=scratchpad,
            model=model,
            shared=shared,
        )

    def baseline(
        self,
        *,
        user_profile: dict | None,
        memory: bool,
        mcp_servers: str | None,
        withheld_skills: frozenset[str] = frozenset(),
        files: bool,
        writes_files: bool,
        guidance: str | None,
        model: str | None,
    ) -> tuple[dict[str, bool], BaselineContextMiddleware]:
        """One definition's baseline, and the prompt sections that point at it.

        Decided together, so a section never names a block the baseline lacks.
        ``memory`` is the definition's switch, ``files`` whether it can open
        what the memory index points to, and ``writes_files`` whether it
        writes files at all. ``model`` is the label of the model the
        definition runs, None for the turn's.
        """
        sources = self.sources if memory else None
        label = self.model if model is None else model
        blocks: dict[str, BlockReader] = {"model": lambda _state: label}
        if mcp_servers is not None:
            blocks["mcp_servers"] = lambda _state: mcp_servers
        if skills := self.skills:
            blocks["skills"] = lambda state: skills(state, withheld_skills) or ""
        if writes_files and self.scratchpad is not None:
            folder = self.scratchpad
            blocks["scratchpad"] = lambda _state: _task_folder(folder)
        sections = {
            "memory_system": sources is not None,
            "thread_scratchpad": "scratchpad" in blocks,
        }
        return sections, BaselineContextMiddleware(
            sources=sources,
            blocks=blocks,
            user_profile=None if self.shared else user_profile,
            # The counts stay with the main agent; empty rather than None, so
            # the profile reads as answered.
            user_data_counts={},
            sandbox_enabled=files,
            preferred_market=self.preferred_market,
            timezone=self.timezone,
            guidance=guidance,
            subagent=True,
            shared=self.shared,
        )


def _task_folder(thread_folder: str) -> str:
    """The running task's scratchpad, inside its thread's.

    A subagent's checkpoint namespace opens with ``task:<id>``. Outside a run
    there is no task to name the folder after, which states no folder rather
    than leaving the block unanswered.
    """
    try:
        namespace = (get_config().get("configurable") or {}).get("checkpoint_ns") or ""
    except RuntimeError:  # outside a runnable context
        return ""
    head = str(namespace).split("|", 1)[0]
    if not head.startswith("task:") or len(head) <= len("task:"):
        return ""
    return posixpath.join(thread_folder, head[len("task:") :]) + "/"
