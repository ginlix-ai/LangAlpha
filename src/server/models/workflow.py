"""
Models for a thread's turn checkpoints and the retry request.
"""

from typing import Optional, List
from pydantic import BaseModel, Field

from src.llms.preferences import Speed
from src.llms.reasoning import TurnEffort
from src.server.models.additional_context import AdditionalContext
from src.server.models.chart_view import ChartViews
from src.server.models.chat import RequestKey
from src.server.models.speed import AsksSpeed


class TurnCheckpointInfo(BaseModel):
    """
    Checkpoint IDs for a single conversation turn, enabling edit/regenerate operations.

    Each turn boundary is identified by the `source=input` checkpoint that LangGraph
    creates when a user message is injected into the graph state.
    """
    turn_index: int = Field(
        ...,
        description="The turn's persisted turn_index, the one its replayed "
        "messages carry. Not its position in this list: a turn whose run "
        "never checkpointed has no entry, and the turns after it keep "
        "their own numbers. Such turns past the last checkpointed one share "
        "a last entry whose checkpoints are both the branch tip, or the empty "
        "fork root on a thread with no checkpoint.",
    )
    edit_checkpoint_id: Optional[str] = Field(
        None,
        description="Checkpoint ID before the user message was added. "
        "Fork from here to edit/replace this user message. The thread's first "
        "message forks from the empty fork root. None for a resume, which "
        "has no message of its own.",
    )
    regenerate_checkpoint_id: str = Field(
        ...,
        description="Checkpoint ID with the user message (or, for a turn that "
        "resumed from a question, its answer) present but before AI response. "
        "Fork from here to regenerate the AI response.",
    )


class ThreadTurnsResponse(BaseModel):
    """
    Response for thread turns endpoint.

    Maps each conversation turn to checkpoint IDs that enable
    edit (fork before user message) and regenerate (fork before AI response) operations.
    """
    thread_id: str = Field(..., description="Thread ID")
    turns: List[TurnCheckpointInfo] = Field(
        default_factory=list,
        description="Per-turn checkpoint info, ordered by turn_index ascending",
    )
    retry_checkpoint_id: Optional[str] = Field(
        None,
        description="Most recent checkpoint ID. Use to retry a failed/interrupted thread.",
    )


class RetryRequest(AsksSpeed):
    """Request body for the retry endpoint."""
    require_side_chat: bool = False
    workspace_id: str = Field(..., description="Workspace ID (required for graph building)")
    checkpoint_id: Optional[str] = Field(
        None,
        description="Specific checkpoint ID to retry from. If not provided, "
        "auto-detects the last checkpoint. A failed message that runs again "
        "keeps the checkpoint it was sent against.",
    )
    run_id: Optional[str] = Field(
        None,
        description="The failed run to retry. Must be the thread's latest "
        "attempt; a stale id is rejected (409) instead of silently retrying "
        "a different run.",
    )
    request_key: Optional[RequestKey] = Field(
        None,
        description="Client-generated UUID for idempotent delivery; reuse "
        "across retransmits of the same retry.",
    )
    llm_model: Optional[str] = Field(
        None,
        description="Model for the retry attempt (the chat input's current "
        "selection). Omitted, the thread's llm_model, else the account default; "
        "a named model is stored on the thread as a send's is.",
    )
    reasoning_effort: Optional[TurnEffort] = Field(None)
    speed: Optional[Speed] = Field(None)
    keep_full_context: bool = Field(
        default=False,
        description="As on a send: the attempt starts without the summary a "
        "long thread gets after a break. For this attempt only.",
    )
    additional_context: Optional[List[AdditionalContext]] = Field(
        None,
        description="The failed send's additional context, when its message "
        "never reached the agent and so runs again. A replay ignores it.",
    )
    chart_views: ChartViews = Field(
        None,
        description="The failed send's chart views, as its additional context.",
    )
    about_tasks: Optional[List[str]] = Field(
        None,
        description="The background tasks this retry offers back "
        "(``ChatRequest.about_tasks``). Internal use only.",
    )
    without_computer: bool = Field(
        False,
        description="Run without the computer, which is away "
        "(``ChatRequest.without_computer``). Internal use only.",
    )
    resumes_run_id: Optional[str] = Field(
        None,
        description="The waiting run this retry resumes "
        "(``ChatRequest.resumes_run_id``). Internal use only.",
    )
