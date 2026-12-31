"""
Request and response models for Chat API endpoint.

This module defines Pydantic models for the /api/v1/threads/messages endpoints,
whose turns the agent runs on the user's computers.
"""

import copy
from typing import Annotated, Any, Callable, Dict, List, Literal, Mapping, Optional, Union, get_args

from pydantic import (
    AfterValidator,
    AliasChoices,
    BaseModel,
    Field,
    field_validator,
    model_validator,
)

from harness.agent.wire import (
    CommandReportKind,
    Device,
    GuidancePart,
    _format_rejection_message,
)
from src.server.contracts.handoff_keys import EARLIER_REPORT_BACK_META, REPORT_BACK_META
from src.server.models.additional_context import AdditionalContext
from src.server.models.chart_view import ChartViews
from src.server.models.chart_layer import PublishedLayer
from src.server.models.command import FailureReason
from src.server.models.conversation import ThreadSender
from src.server.models.speed import AsksSpeed
from src.server.models.thread_post import ThreadPostFile
from src.server.utils.pg_sanitize import uuid_text

from src.llms.preferences import Speed
from src.llms.reasoning import ReasoningLevel, TurnEffort

# The key is stored in a UUID column.
RequestKey = Annotated[str, AfterValidator(uuid_text)]

ArtifactCommentId = Annotated[str, AfterValidator(uuid_text)]

# Comments one chat send may carry.
MAX_ARTIFACT_COMMENTS_PER_SEND = 50


class ShownComment(BaseModel):
    """One comment as a reader is shown it in place of the message."""

    comment_id: str
    artifact_id: str
    workspace_id: str
    #: A file's path, a chart's id, or a Drive file's path in its space.
    path: str
    #: Rows written before charts had comments hold files.
    kind: Literal["file", "chart", "drive"] = "file"
    #: A Drive file's entry, which names it wherever it moves. Left out for
    #: any other, so a file's or a chart's chip reads as it always has.
    entry_id: Optional[str] = Field(default=None, exclude_if=lambda v: v is None)
    title: Optional[str] = None
    number: int
    #: The owner's words this send carried, clipped.
    text: str
    #: The comment had an exchange before these words.
    follow_up: bool
    #: The anchor's label and quote, so the message says what the comment is
    #: on without opening the file, which a shared chat cannot.
    label: Optional[str] = None
    quote: Optional[str] = None


class ShownSend(BaseModel):
    """What a reader is shown for a message carrying file comments: the note
    the owner typed and a chip per comment. It rides the query row, a steer's
    payload and the ``steering_accepted`` event in this JSON shape."""

    note: str
    reading: Literal["chat", "file"]
    comments: List[ShownComment]
    #: Not shown: the parts of the agent's guidance this send needs, which a
    #: runtime-context row states once while in view.
    guidance: List[GuidancePart] = Field(default_factory=list)

# Roles the chat path can VALIDLY persist into the ``messages`` channel. The
# chat path writes ``{"role", "content"}`` dicts straight in; under DeltaChannel
# that raw write is stored BEFORE the reducer runs, so a role must clear TWO bars:
#
#   1. ``convert_to_messages`` must rebuild it from ``{"role", "content"}`` alone
#      — it is replayed on every reconstruction. ``tool``/``function`` fail here:
#      they map to ToolMessage/FunctionMessage and need ``tool_call_id``/``name``
#      ``ChatMessage`` can't supply, so they raise on every resume and brick the
#      thread.
#   2. langgraph's ``ensure_message_ids`` must STAMP it at ``put_writes`` (role in
#      langgraph's ``_MESSAGE_ROLES``). An accepted-but-unstamped role persists
#      id-less; the hard-stop checkpoint flush / offload write the full list back
#      via ``aupdate_state``, and the non-minting reducer can't dedup an id-less
#      message against that copy, so it DUPLICATES.
#
# ``developer`` clears bar 1 (``convert_to_messages`` maps it to SystemMessage) but
# FAILS bar 2 (not in langgraph's ``_MESSAGE_ROLES``), so it is excluded — clients
# wanting developer semantics send ``system``, which maps identically and stamps.
# ``role`` is client-controlled; reject the rest with a clean 422 before persisting.
_VALID_MESSAGE_ROLES = frozenset(
    {"user", "assistant", "system", "human", "ai"}
)


# =============================================================================
# HITL (Human-in-the-Loop) Models
# =============================================================================


class HITLOverrides(BaseModel):
    """What the user changed on a proposal before approving it.

    A field the user left alone stays None, which the tool reads as no
    change: it keeps what it proposed.
    """

    report_back: Optional[bool] = Field(
        default=None,
        description="A hand-off's report-back, as the approval card's switch left it",
    )
    model: Optional[str] = Field(
        default=None,
        description="Analyst model chosen on approval. An empty string restores the thread or account default.",
    )
    effort: ReasoningLevel | Literal[""] | None = Field(
        default=None,
        description="Effort chosen for the analyst's thread. An empty string keeps the thread or account setting.",
    )
    terms: Optional[Dict[str, Any]] = Field(
        default=None,
        description="The terms the card showed when the user approved, for a proposal whose terms they can change",
    )


class HITLDecision(BaseModel):
    """Decision for a single HITL action request."""

    type: Literal["approve", "reject"] = Field(
        description="Whether to approve or reject the action"
    )
    message: Optional[str] = Field(
        None,
        description="Feedback message, typically used when rejecting to explain why or request changes",
    )
    overrides: Optional[HITLOverrides] = Field(
        default=None,
        description="Changes the user made to the proposal before approving it",
    )


class HITLResponse(BaseModel):
    """Response to a HITL interrupt: positional decisions, keyed order verdicts.

    ``decisions`` answers the stock interrupt, where slot i is the answer to
    action request i. ``order_decisions`` answers an order interrupt, where the
    key is the attempt the verdict is about: an order authorizes one execution
    of one call, so its answer cannot be positional, and an attempt nobody
    names is refused rather than allowed through.
    """

    decisions: List[HITLDecision] = Field(
        default_factory=list,
        description="List of decisions corresponding to each action request in the interrupt",
    )
    order_decisions: Optional[Dict[str, HITLDecision]] = Field(
        default=None,
        description="Verdict per order attempt id, for an order_approval interrupt",
    )


def serialize_hitl_response_map(
    hitl_response: Mapping[str, Any], *, escape: Optional[Callable[[str], str]] = None
) -> Dict[str, dict]:
    """Convert validated HITLResponse models into plain dicts for LangGraph resume.

    LangChain's HumanInTheLoopMiddleware expects `resume` payloads to be
    subscriptable dicts (e.g. `{"decisions": [...]}`), not Pydantic model
    instances.

    For rejection decisions, this function also formats the message to clearly
    indicate that the user rejected the plan and includes their feedback.
    ``escape`` is applied to each decision's message first: in a shared
    workspace the answer reaches the model in a tool result, past the step
    that escapes a tag a member typed, so it is escaped here.
    """

    serialized: Dict[str, dict] = {}
    for interrupt_id, response in hitl_response.items():
        if hasattr(response, "model_dump"):
            response_dict = response.model_dump()  # type: ignore[call-arg]
        elif hasattr(response, "dict"):
            response_dict = response.dict()  # type: ignore[call-arg]
        elif isinstance(response, dict):
            response_dict = copy.deepcopy(
                response
            )  # Deep copy to avoid mutating nested structures
        else:
            raise TypeError(
                "Unsupported HITL response type: "
                f"interrupt_id={interrupt_id} type={type(response)!r}"
            )

        if escape is not None:
            for decision in [
                *(response_dict.get("decisions") or []),
                *(response_dict.get("order_decisions") or {}).values(),
            ]:
                if isinstance(decision, dict) and isinstance(decision.get("message"), str):
                    decision["message"] = escape(decision["message"])

        # Format rejection messages to be clear and include feedback
        if "decisions" in response_dict:
            for decision in response_dict["decisions"]:
                if decision.get("type") == "reject":
                    decision["message"] = _format_rejection_message(
                        decision.get("message")
                    )

        serialized[interrupt_id] = response_dict

    return serialized


def summarize_hitl_response_map(hitl_response: Mapping[str, Any]) -> Dict[str, Any]:
    """Summarize a HITL response map for persistence.

    Returns:
        Dict with keys:
            - feedback_action: "APPROVED" if all decisions approve; else "DECLINED"
            - content: concatenated reject messages (may be empty)
            - interrupt_ids: list of interrupt ids present
    """

    interrupt_ids = list(hitl_response.keys())
    reject_messages: List[str] = []
    any_reject = False

    for interrupt_id, response in hitl_response.items():
        if hasattr(response, "decisions"):
            decisions = list(getattr(response, "decisions") or [])
            orders = getattr(response, "order_decisions", None) or {}
        elif isinstance(response, dict):
            decisions = list(response.get("decisions") or [])
            orders = response.get("order_decisions") or {}
        else:
            raise TypeError(
                "Unsupported HITL response type: "
                f"interrupt_id={interrupt_id} type={type(response)!r}"
            )
        # A declined order is a declined turn: the summary drives the stored
        # feedback_action, and reading only the positional slots would file a
        # rejected order as an approval.
        decisions.extend(
            orders.values() if hasattr(orders, "values") else []
        )

        for decision in decisions:
            if hasattr(decision, "type"):
                decision_type = getattr(decision, "type")
                message = getattr(decision, "message", None)
            elif isinstance(decision, dict):
                decision_type = decision.get("type")
                message = decision.get("message")
            else:
                raise TypeError(
                    "Unsupported HITL decision type: "
                    f"interrupt_id={interrupt_id} type={type(decision)!r}"
                )

            if decision_type == "reject":
                any_reject = True
                if message:
                    msg = str(message).strip()
                    # The web answers an order in its positional slot and
                    # under order_decisions both, so the same reason arrives
                    # twice; it is stored once.
                    if msg and msg not in reject_messages:
                        reject_messages.append(msg)

    feedback_action = "DECLINED" if any_reject else "APPROVED"
    content = "\n".join(reject_messages) if reject_messages else ""

    return {
        "feedback_action": feedback_action,
        "content": content,
        "interrupt_ids": interrupt_ids,
    }


# =============================================================================
# Common Message Types
# =============================================================================


class ContentItem(BaseModel):
    type: str = Field(..., description="The type of content (text, image, etc.)")
    text: Optional[str] = Field(None, description="The text content if type is 'text'")
    image_url: Optional[str] = Field(
        None, description="The image URL if type is 'image'"
    )


class ChatMessage(BaseModel):
    role: str = Field(
        ..., description="The role of the message sender (user or assistant)"
    )
    content: Union[str, List[ContentItem]] = Field(
        ...,
        description="The content of the message, either a string or a list of content items",
    )

    @field_validator("role")
    @classmethod
    def _validate_role(cls, v: str) -> str:
        """Reject roles unsafe under delta replay — see ``_VALID_MESSAGE_ROLES``.

        An unsupported role either raises in ``convert_to_messages`` on every
        reconstruction (a bricked thread) or persists id-less and duplicates on
        the hard-stop flush; both are rejected with a 422 before anything persists.
        """
        if v not in _VALID_MESSAGE_ROLES:
            allowed = ", ".join(sorted(_VALID_MESSAGE_ROLES))
            raise ValueError(
                f"Unsupported message role {v!r}. Must be one of: {allowed}."
            )
        return v


# =============================================================================
# Chat Request/Response Models
# =============================================================================


class ThreadOrigin(BaseModel):
    """Who initiated a thread — stored under the thread's metadata['origin'].

    'agent' = spawned by another agent (id = the dispatching thread's id),
    'automation' = scheduled/triggered run (id = automation id), 'system' =
    set aside for platform-initiated threads. The label is advisory —
    client-supplied, not authenticated, and nothing branches on it.
    User-initiated threads carry no origin at all rather than an explicit
    'user' entry. ``name`` is display only (the history label above a
    message). ``agent`` labels it too, and the turn's run line names it as
    acting for the user; the rest of the model's context reads ``type`` alone.
    """

    type: Literal["agent", "automation", "system"]
    id: Optional[str] = Field(default=None, max_length=100)
    # automation: the automation's name at send time, capped as automations cap it
    name: Optional[str] = Field(default=None, max_length=255)
    # agent: which agent dispatched the thread; "cli" is a computer's agent
    # through the ``la`` CLI, the server's stamp (``principal.stamp_origin``)
    agent: Optional[Literal["chief_of_staff", "cli"]] = None


class AnalystReport(BaseModel):
    """A dispatched analyst's thread reporting back, and its workspace.

    ``outcome`` says how the reported run ended. ``run_ids`` names that run
    and the interrupted runs it continued, oldest first, so a hand-off finds
    its report by the run its result named even when an approval split the
    work across runs. ``steer_ids`` names the hand-offs those runs took in as
    steers, oldest first, since one steered into a run that ended before
    reading it is reported on by the later run that did. A list, empty or
    not, is final; absent means unknown: a report stored before it was kept,
    or one whose read of its steers failed. Rows stored before these were
    kept have none of them.
    """

    kind: Literal["analyst"]
    thread_id: str
    workspace_id: Optional[str] = None
    workspace_name: Optional[str] = None
    outcome: Optional[Literal["completed", "error", "cancelled"]] = None
    run_ids: Optional[List[str]] = None
    steer_ids: Optional[List[str]] = None


class TaskReport(BaseModel):
    """A background subagent task in this thread, finished or failed.

    ``subagent_type`` picks the role's glyph for the report's row. Reports
    enqueued before it was kept have none.
    """

    kind: Literal["task"]
    task_id: str
    display_id: str
    description: Optional[str] = None
    failed: bool = False
    subagent_type: Optional[str] = None


class CommandReport(BaseModel):
    """A background command (Bash) or code run (ExecuteCode) in this thread
    that ended on its own, completed or failed, or that the user stopped (no
    other stop reports).

    ``tool_call_id`` is the call that started it, whose card the caption
    opens. ``failure_reason`` says why a failed one failed: ``exit`` (a
    non-zero exit), ``lost`` (its computer stopped under it), ``vanished``
    (no exit recorded while its computer ran) or ``after_turn_limit``
    (stopped an hour after its turn ended, which the caption calls stopped
    early). ``chart_layers`` are the chart layers it published, drawn as
    the chart-layer card an inline call's result gets.
    """

    kind: CommandReportKind
    command_id: str
    tool: Literal["Bash", "ExecuteCode"]
    description: Optional[str] = None
    status: Literal["completed", "failed", "stopped"]
    failure_reason: Optional[FailureReason] = None
    tool_call_id: Optional[str] = None
    chart_layers: Optional[List[PublishedLayer]] = None


class MessageBot(BaseModel):
    """One of the user's bots, as a message names it: the bot whose
    conversation sent it, or received it."""

    bot_id: str
    name: str
    handle: str


class AgentMessageReport(BaseModel):
    """Another agent's message to this thread (``message_agent``).

    ``thread_id`` is the sending thread, and ``workspace_id`` and
    ``workspace_name`` its workspace (None for Home). ``sender_kind`` says
    who sent it: an automation's run (``sender_name`` its name), a
    workspace's analyst, or the Chief of Staff in Home. ``sender_bot`` is
    the bot whose conversation sent it, None for any other thread.
    ``text`` is the message as sent, which the row shows; a share drops it
    with the rest.
    """

    kind: Literal["agent_message"]
    thread_id: str
    workspace_id: Optional[str] = None
    workspace_name: Optional[str] = None
    sender_kind: Literal["automation", "workspace", "home"]
    sender_name: Optional[str] = None
    sender_bot: Optional[MessageBot] = None
    message_id: str
    text: str


class AutomationStoppedReport(BaseModel):
    """An automation saved from this thread that was switched off: after
    ``failures`` failed runs in a row (``max_failures``), or at once when the
    user's own model key was rejected (``provider_auth``). ``file_name`` is
    its file under the user's automations folder."""

    kind: Literal["automation_stopped"]
    automation_id: str
    name: str
    reason: Literal["max_failures", "provider_auth"]
    failures: Optional[int] = None
    file_name: str


class MentionReport(BaseModel):
    """A member's post in a shared workspace's thread that called this bot,
    delivered to the bot's own conversation. ``thread_id`` is that thread,
    ``thread_handle`` the address the bot answers it by, ``post_id`` the
    post, ``sender_name`` the member who wrote it, and ``text`` what they
    wrote, which the row shows. ``number`` is the post's in its chat. A call
    from the comments on a message names that message (``parent_post_id``,
    ``parent_number``); a call on a place in a file names the message that
    opened it (``spot_post_id``, ``spot_number``), the call itself or the
    one it comments on. ``files``
    are the post's, as a post lists them, for the row to show; the turn
    reads them from the post itself, never from here. ``place_files`` are
    the files the call carries that its turn copies onto the bot's
    computer, as the verdict found them; the turn finds them again from
    the post and copies only those it still carries. ``caller_id`` is the
    member who wrote it, which its turn's stamp keeps (``mention.run_metadata``).
    ``caller`` names them where they are not the bot's owner (a workspace bot's
    caller, or a teammate calling a person's bot), so its row can say whose
    call it was. ``hook`` is ``bot_call`` for a call delivered as one, which
    the turn's stamp keeps so its fallback goes the same way
    (``hook_jobs.CALL_HOOK``). ``recalled_to`` is how far a workspace bot's
    turn is told what the bot answered in other chats, which its stamp keeps so
    the next is told only what is newer (``thread_posts.answers_elsewhere``)."""

    kind: Literal["mention"]
    thread_id: str
    thread_handle: Optional[str] = None
    thread_title: Optional[str] = None
    workspace_id: str
    workspace_name: Optional[str] = None
    post_id: str
    number: int
    sender_name: Optional[str] = None
    caller_id: Optional[str] = None
    text: str
    parent_post_id: Optional[str] = None
    parent_number: Optional[int] = None
    files: List[ThreadPostFile] = Field(default_factory=list)
    spot_post_id: Optional[str] = None
    spot_number: Optional[int] = None
    place_files: List[ThreadPostFile] = Field(default_factory=list)
    caller: Optional[ThreadSender] = None
    hook: Optional[Literal["bot_call"]] = None
    recalled_to: Optional[int] = None


# What a report-back turn announces, kept on its query row for display only.
# The turn's own message is model-facing and hidden from the user, so history
# shows a labelled row built from this instead. Only the server's own
# report-back requests keep it: any other request has it dropped once parsed,
# so a malformed one is still refused there.
ReportSource = Annotated[
    AnalystReport
    | TaskReport
    | CommandReport
    | AgentMessageReport
    | AutomationStoppedReport
    | MentionReport,
    Field(discriminator="kind"),
]


class ChatRequest(AsksSpeed):
    """Request model for streaming chat endpoint."""

    # Identity fields (user_id comes from Bearer token JWT sub claim)
    workspace_id: Optional[str] = Field(
        default=None,
        description="Workspace the turn runs in; Home's id (POST /workspaces/home) "
        "runs it in the user's Home. Required on a new thread; a follow-up "
        "turn defaults to its thread's.",
    )

    # Messages
    messages: List[ChatMessage] = Field(
        default_factory=list,
        description="History of messages between the user and the assistant",
    )

    # Agent options
    subagents_enabled: Optional[List[str]] = Field(
        default=None,
        description="List of subagent names to enable (default: from config)",
    )
    require_side_chat: bool = Field(
        default=False, description="Send only to an existing side chat. Never create a thread."
    )
    steer_only: bool = Field(
        default=False,
        description="When True, this POST may only steer an in-flight workflow; "
        "if the thread has none, reject with admission-conflict "
        "code='not_running' (an SSE error event once the stream has started, "
        "HTTP 409 otherwise) instead of starting a new turn. Set by gateway "
        "steer probes, whose SSE readers ignore turn events — without this, a "
        "steer racing the workflow's exit silently spawns a turn whose output "
        "(interrupts included) is dropped.",
    )

    next_turn: bool = Field(
        default=False,
        description="Queue this message instead of steering: while a turn runs, "
        "hold it whole (model, files and context included) and open the "
        "thread's next turn with it once that turn completes. With no turn "
        "running it is an ordinary send. Answered with `steering_accepted` "
        "carrying `next_turn: true`.",
    )

    # Idempotency (v4 attempt chain): one logical send = one request_key,
    # reused verbatim across network retransmits. The server dedups on it
    # (globally unique), so a lost-response resubmit reconnects to the
    # existing run instead of starting a duplicate. Server-minted fallback
    # when omitted (no dedup).
    request_key: Optional[RequestKey] = Field(
        default=None,
        description="Client-generated UUID identifying this logical send; "
        "reuse across retransmits for idempotent delivery.",
    )
    # Internal retry provenance: only the /retry route sets it, as a
    # parameter to _handle_send_message — a body-supplied value is
    # overwritten there unconditionally, so clients cannot chain a new
    # attempt onto an arbitrary failed run. The new run reuses the
    # turn_index with attempt_no+1 and no new query row.
    retry_of_run_id: Optional[str] = Field(
        default=None,
        description="Run id this request is an attempt-chain retry of. "
        "Internal use only; ignored when supplied by clients.",
    )

    # Interrupt/resume support (HITL)
    hitl_response: Optional[Dict[str, HITLResponse]] = Field(
        default=None,
        description="Structured HITL response: {interrupt_id: HITLResponse}. "
        "Use this to respond to interrupt events with approve/reject decisions.",
    )
    checkpoint_id: Optional[str] = Field(
        default=None, description="Specific checkpoint ID to resume from"
    )
    fork_from_turn: Optional[int] = Field(
        default=None,
        ge=0,
        description="Marks the request as an edit/regenerate fork at checkpoint_id, "
        "naming the turn it replaces. The server reads that turn from the "
        "checkpoint and deletes queries/responses from it onward.",
    )
    expected_latest_run_id: Optional[str] = Field(
        default=None,
        description="The thread's newest run as this client last saw it: the "
        "replay's latest_run_id, or a run the client started or joined since. A "
        "fork is refused (409 stale_fork) when the thread's latest run is a "
        "different one, so an edit or regenerate from a view that missed a turn "
        "cannot delete it. Omit to skip the check.",
    )
    # Server-stamped: the thread's branch tip when the route read the fork's
    # turn. Read only for a fork, whose validation always overwrites it, so a
    # client value never reaches START, which admits the fork only while the
    # tip still holds this value.
    fork_branch_tip: Optional[str] = Field(
        default=None,
        description="Branch tip the fork was validated against. Server-stamped.",
    )
    # Server-stamped beside fork_branch_tip: the newest run_seq read with it.
    fork_run_horizon: Optional[int] = Field(
        default=None,
        description="Newest run sequence read with fork_branch_tip. Server-stamped.",
    )
    # Server-stamped: the newest run_seq read before the route found a HITL
    # answer's pause on the branch. Read only for an answer, whose route always
    # overwrites it. START refuses the answer if a run started since, so a fork
    # admitted after that check cannot leave it running on the replaced pause.
    resume_run_horizon: Optional[int] = Field(
        default=None,
        description="Newest run sequence read with the pause a HITL answer "
        "resumes. Server-stamped.",
    )

    # Localization and context
    locale: Optional[str] = Field(
        default=None, description="Locale for output language, e.g., 'en-US' or 'zh-CN'"
    )
    timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone identifier (e.g., 'America/New_York', 'Asia/Shanghai')",
    )

    # Skill loading
    additional_context: Optional[List[AdditionalContext]] = Field(
        default=None,
        description="Additional context to be included. Supports: skills (skill instructions)",
    )
    chart_views: ChartViews = Field(
        default=None,
        description="The charts on screen as the message is sent, for the turn's chart "
        "snapshots; never shown to the model.",
    )

    # LLM selection (optional)
    llm_model: Optional[str] = Field(
        default=None,
        description=(
            "Model name from models.json or the user's own models (e.g., "
            "'minimax-m4', 'claude-sonnet-5-6'). Omitted, the turn runs the "
            "thread's llm_model, else the account default, else the deployment "
            "default. A named model is stored on the thread once the turn is "
            "admitted, so later turns keep it."
        ),
    )

    # Unrelated to ``subagents_enabled``, which names the subagents a build
    # compiles.
    subagents_allowed: Optional[bool] = Field(
        default=None,
        description="The subagent switch for a thread this send creates; "
        "omitted, or the side the user's default is on, the thread follows "
        "that default. Ignored for an existing thread, which "
        "PATCH /threads/{id} changes.",
    )

    # Reasoning effort override (optional - defaults to model's configured level)
    # The full canonical vocabulary, not a subset: a level the chosen model does
    # not declare is clamped in LLM.__init__, which is the only layer that can
    # see the model's enum. Narrowing here instead turns an unsupported level
    # into a 422 the caller cannot act on.
    reasoning_effort: Optional[TurnEffort] = Field(
        default=None,
        description="Reasoning effort for this turn, or `persistent` on a model "
        "that offers it (a model without it runs at its default). An analyst "
        "hand-off also saves an explicit effort on the destination thread. Omit "
        "to use the thread's effort or the user's Settings.",
    )

    speed: Optional[Speed] = Field(
        default=None,
        description="The speed this turn runs at: `flex` costs less and can wait "
        "for spare capacity, `fast` answers sooner and costs more. A model "
        "without it runs Standard. Omitted, the turn runs the thread's own, "
        "else the user's Settings.",
    )

    keep_full_context: bool = Field(
        default=False,
        description="When True, this turn starts without the summary a long "
        "thread gets after a break, once the provider's prompt cache has "
        "expired (`next_summary.reason` `cold` in the thread's status). A "
        "summary at the threshold still runs. For this turn only.",
    )

    # Internal: query type override (e.g., "system" for report-back invocations)
    query_type: Optional[str] = Field(
        default=None,
        description="Override query_type for this request. Internal use only.",
    )

    # Internal: the run whose question or approval a report-back's turn sets
    # aside before it runs, once the card has waited unanswered
    # (``agent_change.set_aside_card``).
    set_aside_card_of: Optional[str] = Field(
        default=None,
        description="Run whose waiting card this turn sets aside. Internal use only.",
    )

    # Internal: the analyst thread whose report-back this run consumes. When
    # a report-back run (dispatched once the analyst's run ends) finishes, its
    # completion hook clears the durable watch-set entry for that thread. A
    # worker of the build before this one posts it under the earlier name.
    report_back_analyst_thread_id: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(REPORT_BACK_META, EARLIER_REPORT_BACK_META),
        description="Analyst thread id this report-back run consumes. "
        "Internal use only.",
    )

    # Internal: the thread watching this dispatched analyst run, in Home. Stamped
    # into the run's START metadata so finalize can build report-back hook
    # ordering keys (all completions reporting into one Chief of Staff thread
    # serialize) without I/O. An ordering hint only — executors re-resolve
    # the authoritative origin from Redis at execution time.
    origin_home_thread_id: Optional[str] = Field(
        default=None,
        description="Thread watching this dispatched analyst run. "
        "Internal use only.",
    )

    # Internal: dispatch-incarnation token for the report-back pair, minted
    # per reserve(). Stamped into START metadata; terminal teardowns compare
    # it against the live origin so a stale clear can never destroy a
    # re-dispatched pair's watch state.
    origin_dispatch_gen: Optional[str] = Field(
        default=None,
        description="Report-back dispatch generation token. Internal use only.",
    )

    # Internal: the automation run a report-back turn sends for. A run whose
    # delivery the messaging service holds can hand work off; the turn that
    # reports it back gets the run's id and targets in its config, as the
    # run's own turn had them, so its sends to those targets are the run's.
    automation_delivery: Optional[Dict[str, Any]] = Field(
        default=None,
        description="The automation run (id and targets) a report-back turn "
        "sends for. Internal use only.",
    )
    # Internal: the other automation runs a report-back turn's requests came
    # from, in the order of their requests, when there were several. A send
    # to one of their targets names that run instead.
    automation_earlier_runs: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="The earlier automation runs (id and targets) a "
        "report-back turn sends for. Internal use only.",
    )

    # Internal: what a report-back turn announces, stamped on its query row so
    # history can label the turn whose own message is hidden. Display only.
    report_source: Optional[ReportSource] = Field(
        default=None,
        description="What this report-back turn reports on. Internal use only.",
    )

    # Internal: build this turn's agent without the subagent machinery
    # (no Task/TaskOutput tools). Task report-back turns deliberately do
    # NOT set it — TaskOutput is their retrieval path; re-announce
    # recursion is prevented by the outbox's ledger arbitration
    # (result_delivered_at), not structurally.
    disable_subagents: Optional[bool] = Field(
        default=None,
        description="Build this turn's agent without subagent tools. "
        "Internal use only.",
    )

    # Internal: the background tasks a turn the server makes is about without
    # reporting on one, as ``report_source`` does: those a restart stopped, or
    # one that ended with a follow-up unread. Whose call started them decides
    # what a bot's turn may do (``bots.teammate_turns``).
    about_tasks: Optional[List[str]] = Field(
        default=None,
        description="The background tasks this server-made turn is about. "
        "Internal use only.",
    )

    # Internal: the user chose an answer now over waiting for a computer that
    # is away (``computer_wait``), so the turn runs without it.
    without_computer: Optional[bool] = Field(
        default=None,
        description="Run without the computer, which is away. Internal use only.",
    )

    # Internal: the run that waited for its computer which this turn goes on
    # from. START refuses the turn once a stop ended that wait.
    resumes_run_id: Optional[str] = Field(
        default=None,
        description="The waiting run this turn resumes. Internal use only.",
    )

    # Internal: how long what is asked has already waited for a computer
    # (``contracts.status.WAITED_META``), so a turn that carries it out much
    # later has its orders put to the user.
    waited_s: Optional[float] = Field(
        default=None,
        description="Seconds the message waited for a computer. Internal use only.",
    )

    # Internal: the parked steer this turn is posted for. START claims the
    # job in its own transaction, so a steer some running turn already read
    # never also becomes a turn of its own.
    steer_job_id: Optional[str] = Field(
        default=None,
        description="The steer job this turn carries. Internal use only.",
    )

    # Internal: the price-target notice a market_target wake turn delivers,
    # kept on the turn's query metadata so a replay can tell which target
    # the turn is about without reading the alert text.
    market_target: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Market target notice this wake turn delivers. "
        "Internal use only.",
    )

    # Server-set: the notices a wakeup's wake turn delivers ({"v": 1, "notices":
    # [...]}), kept on the turn's query metadata as ``market_target`` is, so
    # history can name what fired without reading the model-facing block.
    wakeup: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Wakeup notices this wake turn delivers. Server use only.",
    )

    # Comments the owner left on files, sent to this thread as this turn's
    # message: the server takes their unsent words under the send's
    # ``request_key`` and writes the message (``services/artifacts/comments``).
    artifact_comment_ids: Optional[
        Annotated[
            List[ArtifactCommentId], Field(max_length=MAX_ARTIFACT_COMMENTS_PER_SEND)
        ]
    ] = Field(
        default=None,
        description="Comments on files to send to this thread with the message, "
        "which then holds the typed text, if any, and each comment's unsent "
        "words in pin order. Requires request_key and reading; a retransmit "
        "with the same key sends the same comments once. Comments already "
        "sent, deleted, or on a file whose comments may not go to this thread "
        "are left out, and a send left with nothing is refused (409 "
        "comments_unavailable).",
    )
    # Where the person would rather have the answers, which sets how much the
    # agent says under each comment and how much in the chat.
    reading: Optional[Literal["chat", "file"]] = Field(
        default=None,
        description="Where the user prefers answers to artifact_comment_ids: "
        "their setting, or else 'chat' when the chat is on screen and 'file' "
        "when it is not. Required with artifact_comment_ids, ignored without.",
    )
    # Server-set by the send that carries comments, and by the turn a parked
    # steer of one becomes: what history shows in place of the message
    # (``services/artifacts/comments.shown_send``). Display only.
    artifact_comments: Optional[ShownSend] = Field(
        default=None,
        description="The file comments this turn's message carries. Server use only.",
    )

    # Server-stamped: the burst-guard ZSET member held by this request's
    # admission. The route overwrites whatever a client sent (a forged value
    # could only orphan the caller's own slot until reap, but stamping keeps
    # the release chain trustworthy end to end).
    burst_slot_id: Optional[str] = Field(
        default=None,
        description="Burst-guard slot held for this request. Server-stamped.",
    )

    # Server-stamped: the computer a computer's token's turn was checked to
    # run on (``cli_approval.admit_turn``); its START refuses the run when
    # the workspace has moved off it since.
    checked_computer_id: Optional[str] = Field(
        default=None,
        description="The computer this turn was checked to run on. Server-stamped.",
    )

    # External thread identity (for channel integrations like Telegram, Slack)
    external_thread_id: Optional[str] = Field(
        default=None,
        description="Stable external thread identifier (e.g. 'chat_id:topic_id'). "
        "When provided with platform, langalpha resolves to an existing thread or creates a new one.",
    )
    # Format: lowercase prefix (a-z, underscore), optionally `:<SYMBOL>` where the
    # suffix is a market ticker — it starts with a letter OR digit and accepts
    # A-Z, 0-9, `.` and `-`. Digit-first symbols are real and common: CN A-shares
    # (002851.SZ, 600519.SH) and HK tickers (0700.HK) all begin with a digit, not
    # a letter, so the suffix must not require a leading [A-Z].
    # Current namespace: 'web', 'market_view:<SYMBOL>', 'telegram', 'slack',
    # 'discord', 'feishu'. Reserved prefixes shouldn't be reused for other origins.
    platform: Optional[str] = Field(
        default=None,
        pattern=r"^[a-z_]+(:[A-Z0-9][A-Z0-9.-]*)?$",
        max_length=50,
        description="Surface the chat originated from. Examples: 'web', "
        "'market_view:AAPL', 'market_view:002851.SZ', 'telegram', 'slack', "
        "'discord', 'feishu'. Absent for system-initiated threads (see origin).",
    )
    # Accepted from any client without gating: it only shapes the wording of
    # the turn's surface paragraph.
    device: Optional[Device] = Field(
        default=None,
        description="The layout the web app was in when the user sent the "
        "turn: 'phone' below a 768 px viewport width, 'desktop' at or above. "
        "The reply is shaped for that device first.",
    )
    # The client that draws a surface owns what that surface accepts, so the
    # rules for it are text on the request rather than a branch in langalpha.
    # langalpha ships built-in rules only for the surfaces it renders itself
    # (`web`, `market_view`), and this field replaces them when it is sent.
    surface_rules: Optional[str] = Field(
        default=None,
        max_length=2000,
        description="Delivery rules for the surface this turn arrived on, "
        "written by the client that owns the surface (a channel gateway). "
        "Honoured only on a service-token request; a user's own value is "
        "dropped. langalpha carries them to the model only when they are news "
        "to the thread: the first turn, a change of surface or of the text, the "
        "first turn after a compaction. The client sends them on every request; "
        "langalpha decides whether to restate.",
    )
    # Orthogonal to platform: platform = which user surface, origin = who
    # initiated. Absent origin = user-initiated (the common case is never
    # written). Affects the caller's own thread labeling and the delivery
    # rules of its own turn, so it is accepted from any client without gating.
    origin: Optional["ThreadOrigin"] = Field(
        default=None,
        description="Who sent this turn. Recorded on the thread at creation "
        "and read on every turn for the turn's delivery rules, so an "
        "automation sends it on every request; a turn without it is a "
        "person's, even on a thread an automation started.",
    )

    @field_validator("artifact_comment_ids")
    @classmethod
    def _distinct_artifact_comments(
        cls, v: Optional[List[str]]
    ) -> Optional[List[str]]:
        if not v:
            return None
        return list(dict.fromkeys(v))

    @model_validator(mode="after")
    def _artifact_comments_are_a_send(self) -> "ChatRequest":
        """Comments ride a new message only: an answer to a pause, an edit
        or a regenerate has no message of the user's to carry them, and a
        send without a key could not be retransmitted without sending them
        twice. ``reading`` must come with them, since the agent's answer
        depends on it and no default would be right for both."""
        if not self.artifact_comment_ids:
            return self
        if not self.request_key:
            raise ValueError("artifact_comment_ids requires request_key")
        if self.reading is None:
            raise ValueError("artifact_comment_ids requires reading")
        if self.hitl_response or self.checkpoint_id or self.fork_from_turn is not None:
            raise ValueError(
                "artifact_comment_ids cannot ride a HITL answer, an edit or a "
                "regenerate"
            )
        return self

    @field_validator("device", mode="before")
    @classmethod
    def _known_device_or_none(cls, v: Any) -> Any:
        """A layout this server does not know (an older or newer client's) is
        no device rather than a 422: it only shapes wording, and refusing it
        would refuse the whole send."""
        return v if v in get_args(Device) else None

    @field_validator("surface_rules")
    @classmethod
    def _normalize_surface_rules(cls, v: Optional[str]) -> Optional[str]:
        """Blank text is no rules, not empty rules.

        A gateway with nothing to say may send an empty string or drop the key,
        and both have to land in the same state: the built-in behavior, and a
        rules key that carries no digest of nothing.
        """
        if v is None:
            return None
        return v.strip() or None

    def message_text(self) -> str:
        """The words of the message the turn sends: the last message's text,
        or its first text part; empty for a turn that sends none."""
        if not self.messages:
            return ""
        content = self.messages[-1].content
        if isinstance(content, str):
            return content
        return next((item.text for item in content if getattr(item, "text", None)), "")


# =============================================================================
# Utility Request Models
# =============================================================================


class TTSRequest(BaseModel):
    text: str = Field(..., description="The text to convert to speech")
    voice_type: Optional[str] = Field(
        "BV700_V2_streaming", description="The voice type to use"
    )
    encoding: Optional[str] = Field("mp3", description="The audio encoding format")
    speed_ratio: Optional[float] = Field(1.0, description="Speech speed ratio")
    volume_ratio: Optional[float] = Field(1.0, description="Speech volume ratio")
    pitch_ratio: Optional[float] = Field(1.0, description="Speech pitch ratio")
    text_type: Optional[str] = Field("plain", description="Text type (plain or ssml)")
    with_frontend: Optional[int] = Field(
        1, description="Whether to use frontend processing"
    )
    frontend_type: Optional[str] = Field("unitTson", description="Frontend type")


class GeneratePodcastRequest(BaseModel):
    content: str = Field(..., description="The content of the podcast")


class SubagentMessageRequest(BaseModel):
    """Request model for sending a message to a running subagent."""

    content: str = Field(..., description="The instruction/message to send to the subagent")
    input_id: Optional[str] = Field(
        None,
        pattern=r"^[A-Za-z0-9_-]{1,64}$",
        description=(
            "Client-chosen id for this instruction, echoed on the "
            "steering_delivered entry or steering_returned frame that settles "
            "it. The delivery can arrive before this request answers, so the "
            "client names the instruction up front. Generated when omitted."
        ),
    )


