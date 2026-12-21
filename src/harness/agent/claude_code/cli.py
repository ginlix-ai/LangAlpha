"""Starting the Claude Code CLI for a turn: its options, its launch, and reading what it says.

The options give Claude Code none of its own prompt, settings or tools, so a
turn's prefix is the one langalpha builds. Every launch, a turn's and a
compaction's, goes through ``launch``, which leaves nothing behind when a
step fails.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import AsyncIterable, AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
    HookMatcher,
    Message,
    ProcessError,
    ResultMessage,
    SystemMessage,
    Transport,
)
from langchain_core.messages import BaseMessage, ToolMessage
from langchain_core.tools import BaseTool

from harness.agent.claude_code.launcher import Launcher, Prepared, session_thread_key
from harness.agent.claude_code.mid_turn import AfterTool, BeforeTool, Waits
from harness.agent.claude_code.plan import PlanWatch
from harness.agent.claude_code.session import CheckpointSessionStore, SessionPin, SessionRecords, unstopped
from harness.agent.claude_code.tools_bridge import SERVER, ToolResults, allow_rule, build_tool_server
from harness.agent.middleware.comment_guidance import CommentGuidanceMiddleware
from harness.agent.middleware.file_operations.multimodal import MAX_CONTENT_BYTES
from src.llms.claude_code import ClaudeCodeTarget, ClaudeTurnFailed
from src.utils.error_text import sanitize_error_text

#: How much of the CLI's stderr a failed start passes on.
STARTUP_REASON_LINES = 5
STARTUP_REASON_CHARS = 600
#: What the CLI subtracts from ``CLAUDE_CODE_AUTO_COMPACT_WINDOW`` to get the
#: context it compacts at: its output reserve, capped at 20k, and a 13k margin.
_CLI_COMPACT_RESERVE = 20_000 + 13_000
#: The window sizes the CLI accepts; it reads anything outside as the bound.
_CLI_WINDOW_BOUNDS = (100_000, 1_000_000)

#: Ends of a query that did what was asked: done, a call deferred, or a
#: hook ending the turn after a result. Anything else is a failed turn.
_DONE = {None, "completed", "tool_deferred", "hook_stopped"}
#: The CLI's own login messages; a word like "authentication" alone also turns up in tool and MCP errors.
_AUTH_TEXT = ("not logged in", "run /login", "invalid api key", "oauth token has been revoked")
#: How the CLI says a session holds nothing it can summarize.
_NOTHING_TO_COMPACT = ("no messages to compact", "not enough messages to compact")
_ASSISTANT_ERROR_KIND = {"authentication_failed": "auth_failed", "rate_limit": "plan_exhausted", "billing_error": "plan_exhausted"}
#: What the CLI's summary request asks on Haiku on top of its own instruction.
#: The CLI summarizes all but the newest reply, so in a chat the request ends
#: on the prompt that reply answered, which Haiku answers instead.
COMPACT_INSTRUCTIONS = (
    "Summarize the whole conversation from its first message, as instructed above. "
    "Do not answer the last user message here."
)
#: The CLI's pointer at its own transcript, a file in the launch's config dir
#: that is gone once the launch ends.
_CLI_TRANSCRIPT = re.compile(
    r"\n\nIf you need specific details from before compaction \(like exact code snippets, error messages, "
    r"or content you generated\), read the full transcript at: [^\n]*"
)
_CLI_TRANSCRIPT_ASIDE = " (the full transcript mentioned above still has it)"


def _never(*_: Any) -> bool:
    return False


@dataclass(frozen=True)
class RuntimeSpec:
    """What this build runs a Claude Code turn with.

    The system prompt and the tool list are part of the prefix every earlier
    thinking block is bound to, so they only start a session: its later turns
    run on the copy it keeps (``session.SessionPin``), and what changes
    reaches Claude as appended messages.
    """

    #: None for a spec made without the agent (``detached``), which knows
    #: no prompt and tools of this build's to move a session to.
    system_prompt: str | None
    model: str
    tools: Sequence[BaseTool]
    #: The client metadata usage is recorded under (``billing_attribution``),
    #: as the LLM layer stamps it for the thread's catalog entry.
    billing: Mapping[str, str]
    effort: str | None = None
    read_only: frozenset[str] = frozenset()
    #: The calls that may wait for the user, which the CLI defers (``BeforeTool``).
    waits: Waits = _never
    #: The results that end the turn (a quiet wake turn's), after which the CLI stops.
    ends_turn: Callable[[ToolMessage], bool] = _never
    #: Whether the thread's latest round of results ends the turn: one of them
    #: does, and none is the user's reply to a pause (``ends_turn`` is per
    #: result, read before the CLI goes on; this, once a held call has run).
    ends_round: Callable[[Sequence[BaseMessage]], bool] = _never
    #: A shared workspace's turn, whose unrecorded user messages are escaped
    #: as the API path's naming step escapes them (``name_senders``).
    shared: bool = False
    #: The agent's guidance for the comments a send carries, which a Claude
    #: Code turn sends after the message whole (``CommentGuidanceMiddleware.inline``).
    comment_guidance: CommentGuidanceMiddleware | None = None

    @classmethod
    def detached(cls, target: ClaudeCodeTarget) -> RuntimeSpec:
        """A spec for a compaction between turns made without the agent, where
        its CLI runs off the computer whose tools the build reads: the
        compaction then runs on the session's own pin, which is all it sends,
        and the session moves to this build's at its next launch."""
        return cls(system_prompt=None, model=target.model, tools=(), billing=billing_of(target), effort=target.effort)

    @property
    def builds_pin(self) -> bool:
        """Whether it knows this build's prompt and tools (``ClaudeTurn.current_pin``)."""
        return self.system_prompt is not None

    @property
    def catalog_model(self) -> str:
        """The thread's catalog row, which ``model`` (the CLI's model id) can
        sit behind more than one of; the id for a spec the LLM layer never
        stamped."""
        return self.billing.get("manifest_model") or self.model


def billing_of(target: ClaudeCodeTarget) -> dict[str, str]:
    """The client metadata a Claude Code target's usage is recorded under."""
    return {k: v for k, v in (target.metadata or {}).items() if isinstance(v, str)}


def is_haiku(model: str) -> bool:
    """Whether ``model``, a session's model by its API id, is a Claude Haiku
    (``claude-haiku-*``), whose summary of a chat answers the chat's last
    prompt instead, so its compactions get help no other model's need: every
    other model compacts as Claude Code does on its own."""
    return model.startswith("claude-haiku-")


async def compact_instructions(_input: Any, _tool_use_id: str | None, _context: Any) -> dict[str, Any]:
    """The PreCompact hook: the CLI adds what a hook's ``systemMessage`` says
    to its summary request."""
    return {"systemMessage": COMPACT_INSTRUCTIONS}


def with_transcript(entries: list[dict[str, Any]], note: str) -> list[dict[str, Any]]:
    """``entries`` with each compaction summary ending on ``note``, the
    pointer at the thread's transcript, in place of the CLI's pointer at its
    own, which no later launch can read; with no note, on neither."""
    return [_pointed(e, note) if e.get("isCompactSummary") else e for e in entries]


def pointed(text: str, note: str) -> str:
    """A compaction summary's ``text`` ending on ``note`` in place of the
    CLI's pointer at its own transcript; with no note, on neither, and without
    the aside that sends the reader to it."""
    text = _CLI_TRANSCRIPT.sub(lambda _: note, text)
    return text if note else text.replace(_CLI_TRANSCRIPT_ASIDE, "")


def _pointed(entry: dict[str, Any], note: str) -> dict[str, Any]:
    message = entry.get("message") or {}
    content = message.get("content")
    if isinstance(content, str):
        content = pointed(content, note)
    elif isinstance(content, list):
        content = [{**b, "text": pointed(b["text"], note)} if isinstance(b, dict) and isinstance(b.get("text"), str) else b
                   for b in content]
    else:
        return entry
    return {**entry, "message": {**message, "content": content}}


def auto_compact_window(threshold: int) -> int:
    """The ``CLAUDE_CODE_AUTO_COMPACT_WINDOW`` that has the CLI compact at
    ``threshold``, or as near to it as the CLI's bounds allow."""
    low, high = _CLI_WINDOW_BOUNDS
    return min(max(threshold + _CLI_COMPACT_RESERVE, low), high)


def compacts_at(threshold: int) -> int:
    """The context the CLI compacts at when launched for ``threshold``:
    ``threshold`` itself, unless its window is past the CLI's bounds."""
    return auto_compact_window(threshold) - _CLI_COMPACT_RESERVE


def options_for(
    spec: RuntimeSpec,
    *,
    pin: SessionPin,
    server: Any,
    store: CheckpointSessionStore,
    session_id: str | None,
    prepared: Prepared,
    after_tool: AfterTool,
    before_tool: BeforeTool | None = None,
    compact_at: int = 0,
    auto_compact: bool = True,
    compaction: bool = False,
) -> ClaudeAgentOptions:
    """The SDK options: Claude Code with none of its own prompt, settings or tools.

    The system prompt goes as a file in the turn's config dir, never on the
    command line, where Linux caps one argument at 128 KiB and any local
    account can read it. ``before_tool``, a turn's and never a compaction's,
    is the hook the CLI calls before each of our calls runs, and
    ``after_tool`` the one it calls once each returns, whether it succeeded
    or failed. A line the CLI
    writes can carry a whole result, a PDF's document block included, so
    the SDK reads lines up to twice the largest one a tool returns.
    ``compact_at``, the thread's threshold, sets the window that turns the
    CLI's compaction before a request on: on its own default window it
    compacts only near the model's limit. Without ``auto_compact``, the
    thread's compaction being off, the CLI makes none on its own, so a turn
    that outgrows the model fails as an API thread's does; ``/compact``
    still runs. A ``compaction`` launch is the one that sends a slash
    command (``/compact``). Any launch may compact, so on Haiku
    (``is_haiku``) each adds ``COMPACT_INSTRUCTIONS`` to the summary request.
    """
    hooks = {event: [HookMatcher(matcher=None, hooks=[after_tool])] for event in ("PostToolUse", "PostToolUseFailure")}
    if is_haiku(spec.model):
        hooks["PreCompact"] = [HookMatcher(matcher=None, hooks=[compact_instructions])]
    if before_tool is not None:
        hooks["PreToolUse"] = [HookMatcher(matcher=None, hooks=[before_tool])]
    return ClaudeAgentOptions(
        tools=[],
        system_prompt={"type": "file", "path": prepared.system_prompt_file},
        setting_sources=[],
        strict_mcp_config=True,
        extra_args={} if compaction else {"disable-slash-commands": None},
        mcp_servers={SERVER: server},
        allowed_tools=[allow_rule(t["name"]) for t in pin["tools"]],
        permission_mode="dontAsk",
        model=spec.model,
        effort=spec.effort,
        thinking={"type": "adaptive", "display": "summarized"},
        include_partial_messages=True,
        session_store=store,
        session_store_flush="eager",
        resume=session_id,
        # User text reaches Claude as written: no @path expansion reading files
        # on this machine, and no slash commands.
        verbatim_prompts=not compaction,
        cwd=prepared.cwd,
        env={
            "CLAUDE_CONFIG_DIR": prepared.config_dir,
            "ENABLE_TOOL_SEARCH": "false",
            "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
            "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1",
            "CLAUDE_CODE_DISABLE_ADVISOR_TOOL": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            # The 1h cache whatever the login: an API key or an account in
            # overage would otherwise get 5m, and a thread's gaps (a reply
            # read, a background command, a wakeup) often pass five minutes.
            "CLAUDE_CODE_PROMPT_CACHE_TTL": "1h",
            "CLAUDE_CODE_MCP_AUTO_BACKGROUND_MS": "0",
            "MCP_TOOL_TIMEOUT": "3600000",
            "MAX_MCP_OUTPUT_TOKENS": "200000",
            # Claude sees our tools under the names the prompt and the
            # docstrings use. With the CLI's mcp__langalpha__ prefix they would
            # read as the prompt's "MCP tools", which have no tool-call form.
            "CLAUDE_AGENT_SDK_MCP_NO_PREFIX": "1",
            **({"CLAUDE_CODE_AUTO_COMPACT_WINDOW": str(auto_compact_window(compact_at))} if compact_at else {}),
            **({} if auto_compact else {"DISABLE_AUTO_COMPACT": "1"}),
            # A compaction strips the thinking of the turn it keeps after its
            # summary: the next launch may send it under another prefix, where
            # the API drops it, and the record says so from then on.
            **({"CLAUDE_CODE_WISE_COMET": "1"} if compaction else {}),
        },
        # A tool named Bash makes the CLI add its own git attribution reminder.
        settings=json.dumps({"includeGitInstructions": False}),
        hooks=hooks,
        max_buffer_size=2 * MAX_CONTENT_BYTES,
    )


def startup_failure(error: ProcessError) -> ClaudeTurnFailed:
    """The CLI exiting before it took the turn, in its own words: the last
    lines of its stderr, bounded, and scrubbed although a refusal to start
    names no credential."""
    lines = [line.strip() for line in (error.stderr or "").splitlines() if line.strip()]
    reason = sanitize_error_text(" ".join(lines[-STARTUP_REASON_LINES:]))[:STARTUP_REASON_CHARS]
    return ClaudeTurnFailed("startup_failed", reason or f"it exited with code {error.exit_code}")


def turn_failure(
    result: ResultMessage | None,
    assistant_errors: Sequence[tuple[str, str]],
    plan: PlanWatch,
    failed: ClaudeTurnFailed | None = None,
) -> ClaudeTurnFailed | None:
    """Why a finished query did not do its turn, or None if it did:
    ``failed`` where the caller already knows, else what its result and
    errors say. One the plan gate stopped did not, though the CLI ended it
    as done, and a used-up plan's refusal names the window and its reset
    where the turn's reports gave them (``PlanWatch.failure``).
    """
    return plan.failure(failed or _failure(result, assistant_errors, plan.rejected))


def _failure(
    result: ResultMessage | None, assistant_errors: Sequence[tuple[str, str]], rejected: bool,
) -> ClaudeTurnFailed | None:
    if assistant_errors:
        error, text = assistant_errors[0]
        return ClaudeTurnFailed(_ASSISTANT_ERROR_KIND.get(error, "api_error"), text or error)
    if result is not None and not result.is_error and result.subtype == "success" and result.terminal_reason in _DONE:
        return None
    # Only a query that failed reads the plan as used up: a rejected window
    # beside a served request means usage credits paid for it, where under
    # Stop the gate ends the run before the next one (``PlanWatch``).
    if rejected:
        return ClaudeTurnFailed("plan_exhausted", "the Claude plan's limit is used up")
    if result is None:
        return ClaudeTurnFailed("no_result", "the CLI ended without a result")
    text = str(result.result or "") or "; ".join(result.errors or [])
    detail = f"{result.subtype}/{result.terminal_reason}: {text or 'no detail'}"
    if str(result.terminal_reason or "").startswith("aborted"):
        return ClaudeTurnFailed("interrupted", detail)
    # The login text is read only where the CLI's request failed: any other
    # end's text is the model's or a tool's, which can quote a vendor's.
    cli_said = result.terminal_reason == "api_error" and any(s in text.lower() for s in _AUTH_TEXT)
    if result.api_error_status == 401 or cli_said:
        return ClaudeTurnFailed("auth_failed", detail)
    if result.api_error_status == 429:
        return ClaudeTurnFailed("plan_exhausted", detail)
    return ClaudeTurnFailed("api_error", detail)



def compaction_failure(error: str) -> ClaudeTurnFailed | None:
    """Why a compaction the CLI reports failed did, read as a turn's failure
    is; None when it found nothing to summarize, the one failure that leaves
    a session as compacted as it can be."""
    text = error.lower()
    if any(s in text for s in _NOTHING_TO_COMPACT):
        return None
    status = re.search(r"API Error: (\d{3})", error)
    if any(s in text for s in _AUTH_TEXT) or (status and status[1] == "401"):
        return ClaudeTurnFailed("auth_failed", error)
    return ClaudeTurnFailed("plan_exhausted" if status and status[1] == "429" else "api_error", error or "the compaction failed")


@contextlib.asynccontextmanager
async def connected(client: ClaudeSDKClient) -> AsyncIterator[None]:
    """Start the CLI for the body to send the query. A CLI that exits first,
    or while the query goes, fails in its own words."""
    try:
        await client.connect()
        yield
    except ProcessError as e:
        raise startup_failure(e) from None


async def received(client: ClaudeSDKClient, *, init_seen: bool = False) -> AsyncIterator[Message]:
    """What the CLI says. One that exits before its init never took the
    turn, so it fails in its own words as at the start."""
    try:
        async for m in client.receive_messages():
            init_seen = init_seen or (isinstance(m, SystemMessage) and m.subtype == "init")
            yield m
    except ProcessError as e:
        if init_seen:
            raise
        raise startup_failure(e) from None


class _Gated(Transport):
    """``transport``, asking ``plan``'s gate once the CLI started on it and
    before it is told anything: the credential it signed in with is known
    by then, and a CLI resuming an interrupted turn sends its first request
    as soon as it is initialized, with no query to hold back. A launch it
    lets through starts a new query, so a refusal an earlier one saw is not
    this one's (``PlanWatch.reopen``). A stop, and a turn cut off while the
    gate reads, closes the transport itself: the
    client's disconnect after a failed connect closes it only through a
    query, and none exists yet, so the CLI (and over SSH its slot) would be
    left running."""

    def __init__(self, transport: Transport, plan: PlanWatch) -> None:
        self._transport = transport
        self._plan = plan

    async def connect(self) -> None:
        await self._transport.connect()
        try:
            stops = await self._plan.gate()
        except BaseException:
            await self._transport.close()
            raise
        if stops:
            await self._transport.close()
            await self._plan.settled()
            raise self._plan.failure(None)
        self._plan.reopen()

    async def write(self, data: str) -> None:
        await self._transport.write(data)

    def read_messages(self) -> AsyncIterator[dict[str, Any]]:
        return self._transport.read_messages()

    async def close(self) -> None:
        await self._transport.close()

    def is_ready(self) -> bool:
        return self._transport.is_ready()

    async def end_input(self) -> None:
        await self._transport.end_input()


async def launch(
    spec: RuntimeSpec,
    pin: SessionPin,
    launcher: Launcher,
    *,
    thread_key: str,
    identity: str,
    records: SessionRecords | None,
    store: CheckpointSessionStore,
    results: ToolResults,
    query: str | AsyncIterable[dict[str, Any]] | None,
    before_tool: BeforeTool | None = None,
    compact_at: int = 0,
    auto_compact: bool = True,
    compaction: bool = False,
    transcript_note: str = "",
    plan: PlanWatch,
) -> tuple[Prepared, ClaudeSDKClient, AfterTool]:
    """Lay out the session, start the CLI on ``pin`` and send ``query``; nothing
    is left behind if any step fails, and the caller releases what it gets,
    with the hook the CLI calls as each of our calls returns.

    With no query the CLI is resumed as an interrupted turn: it carries on
    from the tool results that end its session without a new query. Its
    compaction summaries end on ``transcript_note`` (``with_transcript``),
    and it is not handed where a hook stopped it (``unstopped``).
    Nothing is sent, nor resumed, where ``plan``'s gate says the Claude
    plan is used up, asked as the CLI starts (``_Gated``); the hook stops
    the CLI at a batch end where it says so.
    """
    session_id = (records or {}).get("session_id")
    entries = unstopped(with_transcript((records or {}).get("entries") or [], transcript_note))
    # A resumed session runs where it began, under a fork's source's key too.
    cwd_key = session_thread_key(entries, thread_key) if session_id else thread_key
    prepared = await launcher.prepare(
        cwd_key, session_id, entries, identity=identity, system_prompt=pin["system_prompt"],
    )
    client: ClaudeSDKClient | None = None
    try:
        after_tool = AfterTool(results, send=lambda text: client.query(text), plan=plan, shared=spec.shared)
        options = options_for(
            spec, pin=pin, server=build_tool_server(pin["tools"], results), store=store, session_id=session_id,
            prepared=prepared, after_tool=after_tool, before_tool=before_tool, compact_at=compact_at,
            auto_compact=auto_compact, compaction=compaction,
        )
        if query is None:
            options.env["CLAUDE_CODE_RESUME_INTERRUPTED_TURN"] = "1"
        client = ClaudeSDKClient(options, transport=_Gated(launcher.transport(options), plan))
        async with connected(client):
            if query is not None:
                await client.query(query)
    except BaseException:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.disconnect()
        await launcher.release(prepared)
        raise
    return prepared, client, after_tool
