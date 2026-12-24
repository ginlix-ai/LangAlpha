"""Claude Code's own session records, kept verbatim in the thread's checkpoint.

A Claude Code thread resumes Claude's session each turn instead of rebuilding
it from langalpha's messages: a fresh CLI fed the history moves its own
context blocks, which invalidates every earlier signed thinking block and the
prompt cache past the system prompt. So the JSONL records the CLI writes are
the session, and they are stored exactly as written.

They live in the checkpoint, in the ``claude_session`` channel, beside
``messages``. A turn then commits its records in the same checkpoint write as
the messages they explain, so a rollback, a fork or a retry from any
checkpoint resumes the session as it stood at that point, and any worker that
holds the run's lock can resume it. The channel is a ``DeltaChannel`` for the
reason ``messages`` is: a long session re-serialized whole at every step
would grow storage with the square of its length.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Annotated, Any, TypedDict

from langchain_core.messages import BaseMessage, HumanMessage, ToolMessage
from typing_extensions import NotRequired

from langgraph.channels import DeltaChannel

from harness.agent.claude_code.relay import anthropic_content
from harness.agent.pending_calls import pending_calls
from src.llms.claude_code import COMPUTER_LOST, ClaudeTurnFailed, computer_lost

SESSION_SNAPSHOT_FREQUENCY = 250
#: How long a step waits for the CLI's records behind the messages it commits.
SETTLE_TIMEOUT_S = 10.0
#: The state key holding the rules a Claude Code turn ran under
#: (``CompactionRules.reading``), which ``compaction.next_summary`` reads
#: between turns. Here rather than there because this module loads without
#: the SDK, and the server reads the key on every thread to learn whether it
#: needs the SDK at all.
RULES_KEY = "_claude_code_rules"


def claude_code_rules(values: Mapping[str, Any]) -> dict[str, Any] | None:
    """The rules the thread's last Claude Code turn ran under, read off the
    checkpointed ``values``, when its last answer was Claude Code's; None
    when it never ran one, or another model has answered since."""
    rules = values.get(RULES_KEY)
    if not rules or rules.get("at", 0) < (values.get("_last_model_response_at") or 0):
        return None
    return rules
#: The record the CLI writes for a call a PreToolUse hook deferred.
_DEFERRED = "hook_deferred_tool"
#: The record the CLI writes where a hook's ``continue: false`` stopped it.
_STOPPED = "hook_stopped_continuation"
#: The record of the prompt and tools a launch ran on, which the CLI writes
#: at each launch and replays, the newest of them, on every later one.
_PROMPT_SNAPSHOT = "prompt_snapshot"
#: What a record the CLI writes carries besides its own content, as a result
#: it records takes it from the call's deferral, whose place in the chain
#: (``uuid``) it takes too, so the records written after it still lead to it.
_RECORD_KEYS = ("uuid", "parentUuid", "isSidechain", "timestamp", "userType", "entrypoint", "cwd", "sessionId", "version", "gitBranch")


class SessionDrift(RuntimeError):
    """The CLI's session file and the checkpoint stopped agreeing.

    Raised when the SDK drops a mirror batch (its ``mirror_error``) or when a
    step's records do not arrive in time. The turn fails rather than commit a
    checkpoint that cannot resume what the thread shows.
    """


class ToolDefinition(TypedDict):
    """A tool as a session offers it to Claude, kept for the session's life."""

    name: str
    description: str
    input_schema: dict[str, Any]
    read_only: bool


class SessionPin(TypedDict):
    """The system prompt and tool definitions a session runs on, byte for byte.

    Claude's thinking is bound to the prefix in front of it: under another
    prompt or tool list the API reads past every earlier block, and the cache
    holds none of the session. So every turn of a session is launched from
    these rather than from what the current build would send: a deploy that
    changes the prompt or a tool reaches a session only where its prefix is
    rewritten anyway, at a compaction. The build's prompt sources and
    ``prompt_version`` are kept beside them, to tell a deploy's change from
    a change of per-turn inputs, and the turn's configuration, whose change
    moves the session at its next turn start (``compaction.py``).
    """

    system_prompt: str
    tools: list[ToolDefinition]
    source_digest: NotRequired[str]
    prompt_version: NotRequired[int]
    configuration: NotRequired[str]


class SessionRecords(TypedDict, total=False):
    """The channel's value: Claude's session id, its transcript in write order,
    the prompt and tools it runs on, the baseline epoch it was handed, and
    whether the CLI compacted it on a pin the build of that run did not send,
    which leaves it due the move that compaction was for (``repin_due``)."""

    session_id: str
    entries: list[dict[str, Any]]
    pinned: SessionPin
    baseline: str
    repin_due: bool


class SessionWrite(TypedDict):
    """One write to the channel: records the CLI appended, in its order, and
    the pin or baseline epoch the session holds from this write on, and
    whether a pin it writes is one the session is due to move from."""

    session_id: str
    entries: list[dict[str, Any]]
    pinned: NotRequired[SessionPin | None]
    baseline: NotRequired[str]
    repin_due: NotRequired[bool]


#: The write that ends the session held, so the next run starts one of its own.
ENDED: SessionWrite = {"session_id": "", "entries": []}


def compacted(entry: Mapping[str, Any]) -> bool:
    """Whether a record is the CLI compacting the session, which summarizes
    away the turn its baseline was sent in."""
    return entry.get("subtype") == "compact_boundary" or bool(entry.get("isCompactSummary"))


def session_records_reducer(
    state: SessionRecords | None, writes: Sequence[SessionWrite | Sequence[SessionWrite]]
) -> SessionRecords:
    """Append records, once each.

    A record with a ``uuid`` is kept the first time it is seen, which makes a
    retried mirror batch harmless; one without (titles, mode markers) is
    appended as written. Folding two batches separately or together gives
    the same value, which ``DeltaChannel`` requires to replay its writes.
    A write naming another session id starts that session over, pin and
    baseline included: the CLI mints a new id only when it starts a new
    session, and nothing of the old one is resumed after that. ``ENDED``
    names none, which leaves no session for the next run to resume. A write's pin
    and baseline apply ahead of its records, and a compaction among them
    voids the baseline. The pin holds: the CLI records the prompt and tools
    of each launch (``_PROMPT_SNAPSHOT``) and replays the newest record on
    every later launch, whatever that launch passes, so the session goes on
    running on the pin it was launched with until a launch is handed none
    of the records that keep it (``unpinned``). A write that names a pin says
    whether the session is due to move from it, so a new pin clears it.
    """
    state = state or {}
    session_id = state.get("session_id")
    entries = list(state.get("entries") or [])
    pinned, baseline, due = state.get("pinned"), state.get("baseline"), state.get("repin_due", False)
    seen = {e["uuid"] for e in entries if e.get("uuid")}
    for w in (w for item in writes for w in ([item] if isinstance(item, dict) else item)):
        if session_id and w["session_id"] != session_id:
            entries, seen, pinned, baseline, due = [], set(), None, None, False
        session_id = w["session_id"]
        pinned, baseline = w.get("pinned", pinned), w.get("baseline", baseline)
        if "pinned" in w:
            due = w.get("repin_due", False)
        for entry in w["entries"]:
            uid = entry.get("uuid")
            if uid in seen:
                continue
            if uid:
                seen.add(uid)
            if compacted(entry):
                baseline = None
            entries.append(entry)
    out: SessionRecords = {"entries": entries}
    if session_id:
        out["session_id"] = session_id
    if pinned:
        out["pinned"] = pinned
    if baseline:
        out["baseline"] = baseline
    if due:
        out["repin_due"] = True
    return out


def _snapshot(entry: Mapping[str, Any]) -> Mapping[str, Any] | None:
    return _attached(entry, _PROMPT_SNAPSHOT)


def same_pin(a: SessionPin, b: SessionPin) -> bool:
    """Whether two pins send the same prefix, whichever build recorded them."""
    return a["system_prompt"] == b["system_prompt"] and a["tools"] == b["tools"]


def _last_boundary(entries: Sequence[Mapping[str, Any]]) -> int | None:
    """The index of the session's last compaction boundary, which the CLI
    replays from."""
    return next((i for i in range(len(entries) - 1, -1, -1) if entries[i].get("subtype") == "compact_boundary"), None)


def records_pin(entry: Mapping[str, Any]) -> bool:
    """Whether a record is the CLI's record of the prompt and tools a launch
    runs on, the one a moved pin waits for: the snapshot it writes as a
    launch opens names the prompt alone, and a later one the tools too."""
    snapshot = _snapshot(entry)
    return snapshot is not None and "tools" in snapshot


def unpinned(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """``entries`` without the CLI's records of the prompt and tools it ran on
    since the session's last compaction, for a launch that moves the session
    to another pin. The CLI replays the newest such record, and before the
    compaction it replays none, so the launch then runs on the prompt and
    tools it is given. Thinking already in the session stays, and Claude
    reads past what was written under another prefix."""
    start = _last_boundary(entries)
    if start is None:
        return [dict(e) for e in entries]
    return _without(entries, {i for i, e in enumerate(entries) if i > start and _snapshot(e) is not None})


def unstopped(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """``entries`` without the records of a hook stopping the CLI, which is how
    a gate pauses a run and a result ends a turn. The CLI reads one as the
    turn's end (since 2.1.323), so a run carried on with no query would wait
    for a prompt that never comes, and it sends Claude the stop's note after
    the next prompt, as if about that. They are left out of every launch, not
    only the next: the checkpoint keeps them, and one sent later would change
    what Claude has already read."""
    return _without(entries, {i for i, e in enumerate(entries) if _attached(e, _STOPPED) is not None})


def _without(entries: Sequence[Mapping[str, Any]], left_out: set[int]) -> list[dict[str, Any]]:
    """``entries`` less those at ``left_out``. The CLI reads the session back
    along each record's ``parentUuid``, so a record whose parent is left out
    takes that parent's own."""
    dropped = {e.get("uuid"): e.get("parentUuid") for i, e in enumerate(entries) if i in left_out and e.get("uuid")}
    kept = [dict(e) for i, e in enumerate(entries) if i not in left_out]
    for e in kept:
        parent, seen = e.get("parentUuid"), set()
        while parent in dropped and parent not in seen:
            seen.add(parent)
            parent = dropped[parent]
        if "parentUuid" in e:
            e["parentUuid"] = parent
    return kept


def pending_deferral(records: SessionRecords | None) -> str | None:
    """The call the session holds deferred, which the CLI asks for again as it
    resumes: the last one a PreToolUse hook put off, unless a result for it
    followed, as the CLI itself reads the session. It never resumes more."""
    entries = (records or {}).get("entries") or []
    for i in range(len(entries) - 1, -1, -1):
        if (tool_use_id := _deferred_call(entries[i])) is not None:
            return None if any(_answers(e, tool_use_id) for e in entries[i + 1 :]) else tool_use_id
    return None


def awaiting_user(records: SessionRecords | None, messages: Sequence[BaseMessage]) -> bool:
    """Whether a call the CLI deferred still waits for the user: the session
    holds it deferred and the thread has no result for it yet."""
    held = pending_deferral(records)
    return held is not None and any(c["id"] == held for c in pending_calls(messages)[1])


def resume_from(records: SessionRecords | None, messages: Sequence[BaseMessage]) -> tuple[list[dict[str, Any]], ToolMessage | None]:
    """The records a new CLI resumes on, and the result it is handed for the
    call the session holds deferred, which it asks for first.

    It is handed the result only when the turn carries on from it. With a
    message after the result (the run it resumed stopped before its CLI took
    it, and the user wrote again), the call ran, so the session holds the
    result in place of the deferral (``answered_in``) and the CLI goes on to
    the prompt. With no result, the thread went on without the call. The CLI
    is then resumed on a session with no record of the deferral, so it answers
    the call as cut off, as it does a call a CLI that died held, and goes on
    to the prompt. Left deferred, either would have the CLI ask Claude to
    carry on from the call, in a query of its own the turn ends on, and the
    prompt would never reach Claude.
    """
    entries = (records or {}).get("entries") or []
    if (held := pending_deferral(records)) is None:
        return entries, None
    at = next((i for i, m in enumerate(messages) if isinstance(m, ToolMessage) and m.tool_call_id == held), None)
    if at is None:
        return _without(entries, {i for i, e in enumerate(entries) if _deferred_call(e) == held}), None
    if any(isinstance(m, HumanMessage) for m in messages[at + 1 :]):
        return answered_in(entries, messages[at]), None
    return entries, messages[at]


def answered_in(entries: Sequence[Mapping[str, Any]], message: ToolMessage) -> list[dict[str, Any]]:
    """``entries`` with the deferral of the call ``message`` answers in place of
    the record the CLI writes for a result it is handed, for a launch that
    must not ask for the call again: a compaction's CLI waits on a deferred
    call with nothing to run it, and one handed the result first asks Claude
    to carry on."""
    content = anthropic_content(message)
    blocks = [{"type": "text", "text": content}] if isinstance(content, str) else content
    result = {"tool_use_id": message.tool_call_id, "type": "tool_result", "content": blocks,
              **({"is_error": True} if message.status == "error" else {})}
    return [
        {**{k: e[k] for k in _RECORD_KEYS if k in e}, "type": "user",
         "message": {"role": "user", "content": [result]}, "toolUseResult": blocks,
         "sourceToolAssistantUUID": e.get("parentUuid")}
        if _deferred_call(e) == message.tool_call_id else dict(e)
        for e in entries
    ]


def _deferred_call(entry: Mapping[str, Any]) -> str | None:
    """The call a record says a PreToolUse hook deferred, when it is such a record."""
    attachment = _attached(entry, _DEFERRED)
    return attachment.get("toolUseID") if attachment is not None else None


def _attached(entry: Mapping[str, Any], kind: str) -> Mapping[str, Any] | None:
    """A record's attachment, when it is an attachment record of ``kind``."""
    attachment = entry.get("attachment") if entry.get("type") == "attachment" else None
    return attachment if isinstance(attachment, Mapping) and attachment.get("type") == kind else None


def _answers(entry: Mapping[str, Any], tool_use_id: str) -> bool:
    content = (entry.get("message") or {}).get("content") if entry.get("type") == "user" else None
    return any(isinstance(b, dict) and b.get("type") == "tool_result" and b.get("tool_use_id") == tool_use_id
               for b in (content if isinstance(content, list) else ()))


def session_channel() -> DeltaChannel:
    return DeltaChannel(session_records_reducer, snapshot_frequency=SESSION_SNAPSHOT_FREQUENCY)


class SessionState(TypedDict):
    """A checkpoint's Claude session alone, for a read that needs no other
    channel: a status read through it takes about half the time."""

    claude_session: NotRequired[Annotated[SessionRecords, session_channel()]]


class Reach:
    """Whether the CLI can be reached now: off while its transport reattaches
    after a lost connection (``SSHTransport``), when nothing it would
    report can arrive, and for good once the transport gave up (``gone``).
    ``probe``, set by a transport that can ask, says whether the machine
    still answers, for a wait that ran out with the CLI in reach."""

    def __init__(self) -> None:
        self.up = asyncio.Event()
        self.up.set()
        #: How many times the CLI has gone out of reach.
        self.drops = 0
        #: Why the transport gave up reaching the CLI, once it has.
        self.failure: BaseException | None = None
        self.probe: Callable[[], Awaitable[bool]] | None = None

    def lost(self) -> None:
        """Out of reach until ``back``; never once the transport gave up, whose
        failure the waits must still find."""
        if self.failure is None and self.up.is_set():
            self.drops += 1
            self.up.clear()

    def back(self) -> None:
        self.up.set()

    def gone(self, failure: BaseException) -> None:
        self.failure = failure
        self.up.set()

    def still(self, drops: int) -> bool:
        """Whether the CLI has stayed in reach since it had gone out of it
        ``drops`` times, the transport not having given up."""
        return self.failure is None and self.drops == drops and self.up.is_set()

    async def answers(self) -> bool:
        """Whether the machine still answers (``probe``); a probe that finds
        it does not also takes the CLI out of reach, as a lost connection would."""
        return self.probe is None or await self.probe()


class Arrivals:
    """Values the CLI's side reported, by key, and a wait for the ones a step needs."""

    def __init__(self, what: str, reach: Reach) -> None:
        self._what = what
        self._reach = reach
        self._got: dict[str, str] = {}
        self._changed = asyncio.Condition()

    async def add(self, items: Mapping[str, str]) -> None:
        async with self._changed:
            self._got.update(items)
            self._changed.notify_all()

    async def wait(self, keys: Sequence[str], timeout: float) -> list[str]:
        """The value of each key, once all have arrived; ``SessionDrift`` if
        they don't in time. A wait the CLI went out of reach during is given
        the time again once it is back: what it would report could not come.
        One that ran out first asks whether the machine still answers
        (``Reach.answers``). Its time starts only with the CLI in reach. Once
        the transport gave up, the wait ends with its failure: the turn's
        lost computer, else a drift."""

        async def ready() -> None:
            async with self._changed:
                await self._changed.wait_for(lambda: all(k in self._got for k in keys))

        def missing() -> list[str]:
            return [k for k in keys if k not in self._got]

        while True:
            if missing():
                while not self._reach.up.is_set():
                    await self._reach.up.wait()
                if (failure := self._reach.failure) is not None:
                    if (lost := computer_lost(failure)) is not None:
                        raise ClaudeTurnFailed(COMPUTER_LOST, str(lost)) from failure
                    raise SessionDrift(f"{self._what} {missing()} did not arrive: the CLI's connection ended") from failure
            drops = self._reach.drops
            try:
                await asyncio.wait_for(ready(), timeout)
                return [self._got[k] for k in keys]
            except TimeoutError:
                if self._reach.still(drops) and await self._reach.answers():
                    if not missing():
                        return [self._got[k] for k in keys]
                    if self._reach.still(drops):
                        raise SessionDrift(f"{self._what} {missing()} did not arrive within {timeout:g}s") from None


class CheckpointSessionStore:
    """The SDK's ``SessionStore``, written back through the checkpoint.

    ``append`` never writes to a database: it holds the records until the
    runtime's next step hands them to the graph as a channel write, which the
    run's fenced saver commits with the step's messages. A worker that has
    lost the run's lock therefore cannot write a record, the same way it
    cannot write a message. ``arrived`` lets a step wait until the records
    behind the messages it is about to commit are here, so a checkpoint never
    holds a message whose record it lacks.

    The store is never read. Given a custom transport, the SDK skips loading
    the session through it; the launcher writes the session file from the
    checkpoint instead (``launcher.py``), so ``load`` only completes the protocol.
    Only the main transcript is kept: the CLI writes another only for a
    subagent of its own Agent tool, which a turn never offers, so one arriving
    is drift.
    """

    def __init__(self) -> None:
        #: (session id, record), in the order the CLI wrote them.
        self._pending: list[tuple[str, dict[str, Any]]] = []
        #: Whether the CLI can be reached, which its transport keeps.
        self.reach = Reach()
        self.arrived = Arrivals("session records", self.reach)
        #: The record of each tool result, by tool use id, including the ones
        #: the CLI writes without saying so on its stream (a cut-off call's).
        self.results = Arrivals("tool result records", self.reach)
        #: Each result's (record, block), by tool use id.
        self.result_blocks: dict[str, tuple[str, dict[str, Any]]] = {}
        #: The record of each call a hook deferred, by tool use id.
        self.deferrals = Arrivals("deferred call records", self.reach)

    async def append(self, key: dict[str, Any], entries: list[dict[str, Any]]) -> None:
        if key.get("subpath"):
            raise SessionDrift(f"the CLI wrote a {key['subpath']} transcript, which a turn never keeps")
        entries = copy.deepcopy(entries)
        self._pending.extend((key["session_id"], e) for e in entries)
        await self.arrived.add({e["uuid"]: e["uuid"] for e in entries if e.get("uuid")})
        results = {}
        for e in entries:
            content = (e.get("message") or {}).get("content") if e.get("type") == "user" and e.get("uuid") else None
            for block in content if isinstance(content, list) else []:
                if isinstance(block, dict) and block.get("type") == "tool_result":
                    self.result_blocks[block["tool_use_id"]] = (e["uuid"], block)
                    results[block["tool_use_id"]] = e["uuid"]
        await self.results.add(results)
        await self.deferrals.add({call: e["uuid"] for e in entries if (call := _deferred_call(e)) and e.get("uuid")})

    async def load(self, key: dict[str, Any]) -> None:
        return None

    def pending(self) -> list[dict[str, Any]]:
        """The records appended since the last drain."""
        return [e for _, e in self._pending]

    def drain(self, through: Sequence[str] = ()) -> list[SessionWrite]:
        """The records appended since the last drain, as channel writes.

        With ``through``, only up to the last of those records: the CLI goes on
        once a step hands it the tool results, so the next message's records
        can already be here, and they belong to the step that commits it.
        """
        cut = len(self._pending)
        if through:
            want = set(through)
            cut = 1 + max((i for i, (_, e) in enumerate(self._pending) if e.get("uuid") in want), default=-1)
        taken, self._pending = self._pending[:cut], self._pending[cut:]
        writes: list[SessionWrite] = []
        for sid, entry in taken:
            if writes and writes[-1]["session_id"] == sid:
                writes[-1]["entries"].append(entry)
            else:
                writes.append({"session_id": sid, "entries": [entry]})
        return writes
