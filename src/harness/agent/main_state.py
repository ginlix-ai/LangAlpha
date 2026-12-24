"""The main agent's state schema: every field its middleware keep, declared
whichever of them a build includes.

A graph writes back only the channels it declares, and the Postgres saver
keeps a primitive value (a count, a flag) inside the checkpoint row rather
than beside it, so one write through a graph that lacks such a field erases
it. The main agent's checkpoints are written by builds that differ (a turn's,
and thread maintenance's, which leaves the subagent switch out), so each
declares this schema.
"""

from __future__ import annotations

from harness.agent.middleware.compaction.brief import BriefState
from harness.agent.middleware.compaction.notes import NotesDueState
from harness.agent.middleware.compaction.types import CompactionState
from harness.agent.middleware.file_operations.multimodal_strip import ImageSideState
from harness.agent.middleware.plan import PlanState
from harness.agent.middleware.preapproval import PreapprovedCallsState
from harness.agent.middleware.runtime_context.frozen_prompt import SystemPinState
from harness.agent.middleware.skills.middleware import LoadedSkillsState
from harness.agent.middleware.subagent_switch import SubagentSwitchState
from harness.agent.middleware.tool_surface import ToolSurfaceState
from harness.agent.middleware.wakeups import WakeupCancelNoticeState
from harness.agent.state import DeltaAgentState


# DeltaAgentState last: a TypedDict takes each field from the last base that
# declares it, and only DeltaAgentState gives ``messages`` its DeltaChannel.
class MainAgentState(
    CompactionState,
    BriefState,
    NotesDueState,
    SubagentSwitchState,
    LoadedSkillsState,
    ToolSurfaceState,
    SystemPinState,
    WakeupCancelNoticeState,
    PlanState,
    ImageSideState,
    PreapprovedCallsState,
    DeltaAgentState,
):
    """The main agent's checkpointed state; see the module docstring."""
