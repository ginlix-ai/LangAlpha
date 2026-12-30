"""
Pydantic models for workspace thread management API.

This module defines response models for workspace thread endpoints that work with
the query-response schema (workspaces, thread, query, response).
"""

from typing import Annotated, Optional, List, Dict, Any, Literal
from datetime import datetime
from uuid import UUID
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)

from src.server.models.report import PlatformStatus, ReportClient, ReportFollowUp
from src.server.models.speed import AsksSpeed, ShowsSpeed

from src.llms.preferences import Speed
from src.llms.reasoning import TurnEffort
from src.server.utils.thread_stamp import SCANNED_CHARS


# ==================== Workspace Thread Response Models ====================

class ThreadSender(BaseModel):
    user_id: str
    name: Optional[str] = None


class SharedThreadInfo(BaseModel):
    """Who started a shared workspace's thread and who sent its latest turn,
    and whether it is shared with the workspace or its starter's alone."""

    created_by: Optional[ThreadSender] = None
    last_sender: Optional[ThreadSender] = None
    shared_with_workspace: bool = True
    #: Someone other than its starter has sent a turn there, so it can no
    #: longer be made private.
    others_sent: bool = False


class ThreadVisibilityRequest(BaseModel):
    """Body of PUT /api/v1/threads/{id}/visibility."""

    shared_with_workspace: bool = Field(
        ...,
        description="True shares the thread with everyone in its shared "
        "workspace; False makes it its starter's alone again, refused once "
        "anyone else has sent a turn in it.",
    )


class GroupChatLastPost(BaseModel):
    """A group chat's newest message or comment, cut short, for its row."""

    author_kind: Literal["member", "bot"]
    author_name: Optional[str] = Field(None, description="The member's name, or the bot's.")
    mine: bool = Field(description="The reader wrote it: their own message, not their bot's.")
    text: str = Field(description="Empty for a post of files alone.")
    created_at: datetime
    comment: bool = Field(False, description="It is a comment on one of the chat's messages.")
    file_names: list[str] = Field(
        default_factory=list, description="Its first three files' names, in the order attached."
    )
    file_count: int = Field(0, description="How many files it carries.")


class BotChatRef(BaseModel):
    """The group chat a workspace bot's conversation is for."""

    thread_id: str
    title: Optional[str] = None
    workspace_id: str
    workspace_name: Optional[str] = Field(None, description="The workspace's name now.")


class WorkspaceThreadListItem(ShowsSpeed):
    """Response model for a thread in list view."""
    thread_id: str = Field(..., description="Thread ID")
    workspace_id: str = Field(..., description="Workspace ID")
    thread_index: Optional[int] = Field(
        None,
        description="Thread index within workspace; absent in a shared workspace",
    )
    current_status: str = Field(..., description="Thread status")
    msg_type: Optional[str] = Field(None, description="Message type")
    title: Optional[str] = Field(None, description="User-editable thread title")
    first_query_content: Optional[str] = Field(
        None, description="First user query content (preview)"
    )
    platform: Optional[str] = Field(
        None,
        description="Surface the thread originated from: 'web', 'market_view:<SYMBOL>', "
        "or channel name ('telegram', 'slack', 'discord', 'feishu'). NULL for "
        "pre-tracking rows and system-initiated threads.",
    )
    metadata: Dict[str, Any] = Field(
        default_factory=dict,
        description="Thread annotations. Known keys: 'origin' — "
        "{type: 'agent'|'automation'|'system', id?, name?, agent?} recording "
        "who initiated the thread (name: the automation's; agent: "
        "'chief_of_staff', the dispatcher); absent origin = user-initiated.",
    )
    is_shared: bool = Field(False, description="Whether thread is publicly shared")
    is_pinned: bool = Field(
        False, description="Pinned threads sort first within their workspace"
    )
    archived_at: Optional[datetime] = Field(
        None,
        description="When the thread was archived; NULL = active. Archived "
        "threads are excluded from listings unless explicitly requested.",
    )
    llm_model: Optional[str] = Field(
        None,
        description="The model this thread runs: the last one a client named "
        "for it. NULL = follows the account default for its mode.",
    )
    subagents_allowed: Optional[bool] = Field(
        None,
        description="Whether the thread's agent may start or direct subagents "
        "(the chat input's subagent switch). Off, those calls are refused; "
        "subagents already running keep going and their results stay "
        "collectable. NULL = follows the owner's subagents default "
        "(other_preference.subagents_default; on when unset).",
    )
    reasoning_effort: Optional[str] = Field(
        None,
        description="The thread's own reasoning effort, picked in its "
        "composer. NULL = follows the user's Settings (the model's own "
        "level, else the account default, else the model's).",
    )
    speed: Optional[Speed] = Field(
        None,
        description="The thread's own speed, picked in its composer. "
        "NULL = follows the user's Settings.",
    )
    bot_id: Optional[str] = Field(
        None,
        description="The bot this thread belongs to: its conversation, or "
        "work it handed off. Null for every other thread.",
    )
    bot_role: Optional[Literal["conversation", "work"]] = Field(
        None,
        description="conversation: the bot's own conversation; work: a "
        "thread the bot handed work to; null: no bot's.",
    )
    group_chat: bool = Field(
        False,
        description="A shared workspace's group chat: members write to each other "
        "and call their own bots there, and no agent runs in it. Default lists "
        "leave group chats out; ``GET /threads?workspace_id=…&group_chats=true`` "
        "lists them.",
    )
    last_post: Optional[GroupChatLastPost] = Field(
        None, description="Only on a group chat's row in its list: its newest message."
    )
    bot_count: Optional[int] = Field(
        None, description="Only on a group chat's row in its list: the bots added to it, "
        "not those on the whole workspace."
    )
    handle: Optional[str] = Field(
        None,
        description="The thread's handle (``launch-plan-4821``), which "
        "resolves to it through ``GET /threads/by-handle/{handle}``. Null where "
        "the deployment gives threads no handles, or for a thread too new to "
        "have one yet.",
    )
    turn_count: Optional[int] = Field(
        None,
        description="Number of turns (user queries) in the thread; only the "
        "list queries compute it — other constructor sites omit it.",
    )
    summary_handoff: Optional[bool] = Field(
        None,
        description="Only on the response to a model change: whether the "
        "model the thread was on is writing out, for the new one, the "
        "summary its provider compacted the thread into, which no other "
        "provider can read. Until it is written the new model reads a plain "
        "record of the compacted part.",
    )
    brief_handoff: Optional[bool] = Field(
        None,
        description="Only on the response to a model change: whether the "
        "model the thread was on is writing a brief of the thread for the "
        "Claude Code model it moved to, which has seen none of it. The next "
        "send waits for it.",
    )
    created_at: datetime = Field(..., description="Creation timestamp")
    updated_at: datetime = Field(..., description="Last update timestamp")
    shared: Optional["SharedThreadInfo"] = Field(
        None,
        description="Only on a thread in a shared workspace (absent elsewhere): "
        "who started it and who sent its latest turn.",
    )

    @model_serializer(mode="wrap")
    def _omit_absent_shared(self, handler):
        # A personal thread's item keeps exactly its shape from before shared
        # workspaces, rather than carrying a null for them.
        data = handler(self)
        if isinstance(data, dict) and data.get("shared") is None:
            data.pop("shared", None)
        if isinstance(data, dict) and not data.get("group_chat"):
            data.pop("last_post", None)
            data.pop("bot_count", None)
        return data

    # Lifecycle enrichment (thread-lifecycle v6) — derived from the latest
    # attempt on the run ledger. All optional: only the list queries join the
    # lifecycle LATERAL; other constructor sites (rename, external-id) omit
    # them. `current_status` above stays for back-compat.
    run_status: Optional[str] = Field(
        None,
        description="Latest run's PUBLIC status (idle|queued|running|stopping|"
        "recovering|completed|interrupted|failed|cancelled); 'idle' when the "
        "thread has no runs.",
    )
    interrupt_reason: Optional[str] = Field(
        None, description="Latest attempt's interrupt reason when interrupted"
    )
    latest_run_seq: Optional[int] = Field(
        None, description="Latest attempt's monotonic run sequence (0 = none)"
    )
    latest_run_id: Optional[str] = Field(
        None, description="Latest attempt's run id — the causal /seen token"
    )
    last_seen_run_seq: Optional[int] = Field(
        None, description="Durable seen cursor (thread row)"
    )
    unseen: Optional[bool] = Field(
        None,
        description="Latest run settled (completed/failed/cancelled) and the "
        "user hasn't seen it. interrupted is NOT unseen — needs-input is its "
        "own indicator.",
    )
    run_started_at: Optional[datetime] = Field(
        None, description="Latest attempt's start time (start, not settle)"
    )
    latest_run_model: Optional[str] = Field(
        None,
        description="The model the latest attempt was set to run on, which "
        "``llm_model`` does not say when the thread follows the account "
        "default. The thread's transcript records the model that answered, "
        "which differs after a fallback mid-turn. Null for an attempt that "
        "started before attempts recorded it.",
    )

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "thread_id": "3d4e5f6g-7h8i-9j0k-1l2m-3n4o5p6q7r8s",
            "workspace_id": "ws-abc123",
            "thread_index": 0,
            "current_status": "completed",
            "msg_type": "agent",
            "title": "Tesla Stock Analysis",
            "platform": "market_view:TSLA",
            "is_shared": False,
            "created_at": "2025-10-15T10:30:00Z",
            "updated_at": "2025-10-15T14:45:00Z",
        },
    })


class ThreadDetail(WorkspaceThreadListItem):
    """One thread as ``GET /threads/{thread_id}`` answers it."""

    bot_chat: Optional[BotChatRef] = Field(
        None,
        description="On a workspace bot's conversation for a group chat: that chat, "
        "where people reply. Null on every other thread.",
    )


class ThreadByHandleResponse(BaseModel):
    """A thread a handle (or an id) resolves to."""

    thread_id: str
    workspace_id: str
    handle: Optional[str] = None
    title: Optional[str] = None


class WorkspaceThreadsListResponse(BaseModel):
    """Response model for listing threads in a workspace."""
    threads: List[WorkspaceThreadListItem] = Field(
        default_factory=list, description="List of threads"
    )
    total: int = Field(0, description="Total number of threads")
    limit: int = Field(..., description="Page limit")
    offset: int = Field(..., description="Page offset")


# ==================== Debug Response Models ====================

class ResponseFullDetail(BaseModel):
    """Complete response details for debug inspection."""
    response_id: str = Field(..., description="Response ID")
    thread_id: str = Field(..., description="Thread ID")
    turn_index: int = Field(..., description="Turn index")
    status: str = Field(..., description="Response status")
    interrupt_reason: Optional[str] = Field(None, description="Interrupt reason")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Response metadata")
    warnings: List[str] = Field(default_factory=list, description="Warning messages")
    errors: List[str] = Field(default_factory=list, description="Error messages")
    execution_time: float = Field(0.0, description="Execution time in seconds")
    created_at: datetime = Field(..., description="Response timestamp")


# ==================== Messages API Response Models ====================

class MessageQuery(BaseModel):
    """Query information for messages endpoint."""
    query_id: str = Field(..., description="Query ID")
    content: str = Field(..., description="Query content")
    type: str = Field(..., description="Query type (initial, resume_feedback)")
    feedback_action: Optional[str] = Field(None, description="Feedback action if applicable")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Query metadata")
    created_at: datetime = Field(..., description="Query timestamp")


class MessageResponse(BaseModel):
    """Response information for messages endpoint."""
    response_id: str = Field(..., description="Response ID")
    status: str = Field(..., description="Response status (completed, interrupted, error, timeout)")
    interrupt_reason: Optional[str] = Field(None, description="Interrupt reason if applicable")
    execution_time: float = Field(0.0, description="Execution time in seconds")
    warnings: List[str] = Field(default_factory=list, description="Warning messages")
    errors: List[str] = Field(default_factory=list, description="Error messages")
    created_at: datetime = Field(..., description="Response timestamp")


class ConversationMessage(BaseModel):
    """A single message pair in a conversation/thread (query + response)."""
    turn_index: int = Field(..., description="Turn index within thread (0-based)")
    thread_id: str = Field(..., description="Thread ID (internal reference)")
    thread_index: int = Field(..., description="Thread index within workspace (0-based)")
    query: MessageQuery = Field(..., description="Query details")
    response: Optional[MessageResponse] = Field(None, description="Response details (may be null if pending)")


class WorkspaceMessagesResponse(BaseModel):
    """Response model for getting all messages in a workspace."""
    workspace_id: str = Field(..., description="Workspace ID")
    user_id: str = Field(..., description="User ID")
    name: Optional[str] = Field(None, description="Workspace name")
    messages: List[ConversationMessage] = Field(default_factory=list, description="All messages chronologically")
    total_messages: int = Field(0, description="Total message count")
    has_more: bool = Field(False, description="Whether more messages are available")
    created_at: datetime = Field(..., description="Creation timestamp")
    updated_at: datetime = Field(..., description="Last update timestamp")

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "workspace_id": "ws-abc123",
            "user_id": "user123",
            "name": "Code Analysis Project",
            "messages": [
                {
                    "turn_index": 0,
                    "thread_id": "thread-1",
                    "thread_index": 0,
                    "query": {
                        "query_id": "query-1",
                        "content": "Analyze the codebase",
                        "type": "initial",
                        "created_at": "2025-10-15T21:03:43Z",
                    },
                    "response": {
                        "response_id": "resp-1",
                        "status": "completed",
                        "execution_time": 123.45,
                        "created_at": "2025-10-15T21:05:47Z",
                    },
                }
            ],
            "total_messages": 1,
            "has_more": False,
            "created_at": "2025-10-15T21:03:43Z",
            "updated_at": "2025-10-15T21:05:47Z",
        },
    })


# ==================== Thread Management Request/Response Models ====================

class ThreadCreateRequest(AsksSpeed):
    """Request model for POST /api/v1/threads (pre-creation with auto-title).

    Resolves its workspace as the message-send path does, Home's id included,
    so a pre-created thread is indistinguishable from an ensure_thread_exists
    row.
    """
    workspace_id: Optional[str] = Field(
        None, description="Target workspace; Home's id for the user's Home"
    )
    first_query: str = Field(
        "",
        description="The user's first message; stamped as the initial title "
        "and fed to title generation. May be empty when `title` is given.",
    )
    title: Optional[str] = Field(
        None,
        min_length=1,
        max_length=255,
        description="The thread's title, stored as given, with no title "
        "generated after it. For a first turn that opens with no message of "
        "the user's to title it from.",
    )

    @field_validator("first_query")
    @classmethod
    def _clip_first_query(cls, v: str) -> str:
        # Clients send the full first message; the server reads only what the
        # title stamp scans, which has to reach a reply after a long quote.
        # Truncate rather than reject so long pastes don't 422 the fast door.
        return v[:SCANNED_CHARS]
    # Same contract as ChatRequest.platform (see models/chat.py for the format
    # rationale) — pre-created MarketView threads must carry their tag since
    # ensure_thread_exists never updates platform on an existing row.
    platform: Optional[str] = Field(
        default=None,
        pattern=r"^[a-z_]+(:[A-Z0-9][A-Z0-9.-]*)?$",
        max_length=50,
        description="Origin/platform identifier, e.g. 'web', 'market_view:AAPL'.",
    )
    timezone: Optional[str] = Field(
        default=None,
        max_length=64,
        description="IANA timezone identifier (e.g., 'America/New_York'); "
        "localizes relative-time resolution during title generation.",
    )
    llm_model: Optional[str] = Field(
        default=None,
        max_length=255,
        description="The model the first message will be sent to, null for the "
        "account's default. The thread does not keep it.",
    )
    subagents_allowed: Optional[bool] = Field(
        default=None,
        description="The thread's subagent switch; omitted, or the side the "
        "user's default (other_preference.subagents_default) is on, the thread "
        "follows that default until a PATCH switches it.",
    )
    reasoning_effort: Optional[TurnEffort] = Field(
        default=None,
        description="The thread's own reasoning effort, or `persistent`; omitted, the thread "
        "follows the user's Settings until a PATCH sets one.",
    )
    speed: Optional[Speed] = Field(
        default=None,
        description="The thread's own speed; omitted, the thread follows "
        "the user's Settings until a PATCH sets one.",
    )
    shared_with_workspace: bool = Field(
        default=False,
        description="In a shared workspace, start the thread shared with "
        "everyone in it; omitted, it is the starter's alone until they share "
        "it. Ignored anywhere else.",
    )
    group_chat: bool = Field(
        default=False,
        description="Make a group chat of a shared workspace: shared with everyone "
        "in it, where members write and call their own bots and no agent runs. "
        "Needs a title; the agent's settings above do not apply.",
    )

    @model_validator(mode="after")
    def _something_titles_the_thread(self) -> "ThreadCreateRequest":
        # The row is born with a title: the one named, else the stamp of the
        # first message. With neither there is nothing to stamp or generate.
        if self.group_chat and not (self.title or "").strip():
            raise ValueError("a group chat needs a title")
        if self.title is None and not self.first_query:
            raise ValueError("first_query or title is required")
        return self


class ThreadForkRequest(BaseModel):
    """Body of POST /api/v1/threads/{thread_id}/fork: where the copy is cut."""

    cut: Literal["through_turn", "before_turn"] = Field(
        "through_turn",
        description="'through_turn' keeps the turn's reply; 'before_turn' keeps "
        "everything before the turn and answers its message as ``prefill``.",
    )
    turn_index: int = Field(..., ge=0, description="The turn the cut is made at.")
    title: Optional[str] = Field(None, max_length=255, description="The fork's title; the source's when omitted.")
    # Same contract as ThreadCreateRequest.platform.
    platform: Optional[str] = Field(
        default=None,
        pattern=r"^[a-z_]+(:[A-Z0-9][A-Z0-9.-]*)?$",
        max_length=50,
        description="Origin/platform identifier, e.g. 'web', 'market_view:AAPL'.",
    )


class ThreadCreateResponse(ShowsSpeed):
    """201 body of POST /api/v1/threads — the created row.

    ``title`` is the creation-time stamp: the title the request named, else
    the raw first query, whose generated title arrives later on the lifecycle
    feed; it is never awaited here.
    """
    thread_id: str
    workspace_id: str
    thread_index: Optional[int] = None
    title: Optional[str] = None
    group_chat: bool = False
    msg_type: str
    subagents_allowed: Optional[bool] = Field(
        None,
        description="The switch the create stored; null follows the owner's "
        "subagents default.",
    )
    reasoning_effort: Optional[str] = Field(
        None, description="The effort the create stored; null follows Settings."
    )
    speed: Optional[Speed] = Field(
        None, description="The speed the create stored; null follows Settings."
    )
    created_at: datetime
    updated_at: datetime


class ThreadUpdateRequest(AsksSpeed):
    """Request model for updating a thread (title, pin, archive, model,
    subagent switch, effort, speed).

    Only fields explicitly present in the request are applied — the endpoint
    reads ``model_fields_set``, so ``{"is_pinned": true}`` cannot clear the
    title as a side effect.
    """
    title: Optional[str] = Field(None, max_length=255, description="New thread title")
    is_pinned: Optional[bool] = Field(
        None, description="Pin (true) or unpin (false) the thread"
    )
    archived: Optional[bool] = Field(
        None, description="Archive (true) or unarchive (false) the thread"
    )
    llm_model: Optional[str] = Field(
        None,
        min_length=1,
        max_length=255,
        description="The model this thread runs from its next turn. null "
        "returns it to the account default. A name this user cannot run is "
        "refused with a 400 of type 'model_unavailable'.",
    )
    subagents_allowed: Optional[bool] = Field(
        None,
        description="Allow (true) or refuse (false) subagents in this thread, "
        "from the next model call on, a running turn included. The side the "
        "user's default is on, or null, leaves the thread following the "
        "default, so it moves when the default does; the other side is the "
        "thread's own and stays whatever the default does.",
    )
    reasoning_effort: Optional[TurnEffort] = Field(
        None,
        description="The thread's reasoning effort from its next turn, any "
        "level of the vocabulary or `persistent`: a turn clamps it to what the thread's model "
        "offers, since the model can change under it. null returns the thread "
        "to the user's Settings.",
    )
    speed: Optional[Speed] = Field(
        None,
        description="The thread's speed from its next turn: `flex` costs less "
        "and can wait, `fast` costs more. A model without it runs Standard. null returns "
        "the thread to the user's Settings.",
    )

    model_config = ConfigDict(json_schema_extra={
        "example": {"title": "Tesla Stock Analysis"},
    })


class ThreadExternalIdRequest(BaseModel):
    """Request model for stamping a channel identity onto a thread.

    Both fields are required and non-empty — the stamp API never clears
    ``external_id`` back to NULL (the partial-unique dedup index relies on it).
    """
    platform: str = Field(
        ...,
        min_length=1,
        max_length=50,
        description="Origin platform to stamp (e.g. 'telegram', 'slack', "
        "'discord', 'feishu').",
    )
    external_id: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="External channel thread identifier to stamp "
        "(e.g. 'chat_id:topic_id').",
    )

    model_config = ConfigDict(json_schema_extra={
        "example": {"platform": "telegram", "external_id": "chat_id:topic_id"},
    })


class ThreadDeleteResponse(BaseModel):
    """Response model for deleting a thread."""
    success: bool = Field(..., description="Whether deletion was successful")
    thread_id: str = Field(..., description="Deleted thread ID")
    message: str = Field(..., description="Status message")

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "success": True,
            "thread_id": "3d4e5f6g-7h8i-9j0k-1l2m-3n4o5p6q7r8s",
            "message": "Thread deleted successfully",
        },
    })


# ==================== Thread Sharing Models ====================

class SharePermissions(BaseModel):
    """Configurable permissions for a shared thread."""
    allow_files: bool = Field(False, description="Allow browsing and reading workspace files")
    allow_download: bool = Field(False, description="Allow downloading raw workspace files")
    # Absent means the whole workspace, which is what every token minted so far
    # carries, so adding the field changes nothing about the tokens in the wild.
    root_path: str = Field(
        "",
        description=(
            "Workspace-relative subtree this token opens. Empty opens the whole "
            "workspace."
        ),
    )
    # Absent means anyone, which every token minted so far opens to.
    audience: Literal["public", "organization"] = Field(
        "public",
        description=(
            "Who the link opens to: anyone with it, or only members of the "
            "owner's organization, who sign in to open it."
        ),
    )

    @model_validator(mode="after")
    def download_requires_files(self):
        if self.allow_download and not self.allow_files:
            self.allow_files = True
        return self


class ThreadShareRequest(BaseModel):
    """Request model for toggling thread sharing."""
    is_shared: bool = Field(..., description="Enable or disable public sharing")
    permissions: Optional[SharePermissions] = Field(
        None, description="Share permissions (only provided fields are updated)"
    )


class ThreadShareResponse(BaseModel):
    """Response model for thread share status."""
    is_shared: bool = Field(..., description="Whether the thread is publicly shared")
    share_token: Optional[str] = Field(None, description="Opaque share token")
    share_url: Optional[str] = Field(None, description="Full share URL")
    permissions: SharePermissions = Field(
        default_factory=SharePermissions, description="Current share permissions"
    )
    audiences: List[Literal["public", "organization"]] = Field(
        default_factory=lambda: ["public"],
        description="The audiences the owner may choose for the link now",
    )


# ==================== Feedback Models ====================

class FeedbackRequest(BaseModel):
    """Request model for submitting feedback on a response."""
    turn_index: int = Field(..., description="Turn index of the response to rate")
    rating: str = Field(..., pattern=r"^(thumbs_up|thumbs_down)$", description="Rating: thumbs_up or thumbs_down")
    # Bounded as the platform bounds a report's, which refuses a longer one on
    # every retry.
    issue_categories: Optional[List[Annotated[str, Field(max_length=64)]]] = Field(
        None, max_length=20, description="Issue categories for thumbs_down"
    )
    comment: Optional[str] = Field(None, max_length=4000, description="Optional free-text comment")
    consent_human_review: bool = Field(False, description="Whether user consents to anonymous human review")
    client: Optional[ReportClient] = Field(
        None, description="The app the rating came from, for the report a thumbs-down sends"
    )


class FeedbackResponse(BaseModel):
    """Response model for feedback."""
    conversation_feedback_id: str
    turn_index: int
    rating: str
    issue_categories: Optional[List[str]] = None
    comment: Optional[str] = None
    consent_human_review: bool = False
    review_status: Optional[str] = None
    created_at: str
    # The report a thumbs-down sends; null on a thumbs-up, and on a thumbs-down
    # from before reports, which has none to add to.
    report_id: Optional[str] = None
    # When the team got the report this thumbs-down sent; null until it did.
    reported_at: Optional[str] = None
    # The notes the user added to that report since.
    report_follow_ups: List[ReportFollowUp] = Field(default_factory=list)
    # What became of the report this call sent; null when it sent none.
    report_status: Optional[PlatformStatus] = None


class FeedbackFollowUpRequest(BaseModel):
    """More for the report a thumbs-down sent: a note, a human review, or both."""
    turn_index: int
    note: Optional[str] = Field(None, max_length=4000)
    # Made by the client for the note and kept across its retries.
    note_id: Optional[UUID] = None
    human_review: bool = False
    client: Optional[ReportClient] = None

