"""Approval as authorization for one execution, not for a graph transition.

An interrupt that only lets the graph proceed cannot say afterwards which call
it answered or stop that call from running twice: the answer is positional, it
is rebuilt from a mutable config on every resume, and absence of an answer
reads as permission. This middleware inverts all three. Every order call gets a
durable attempt before the user is asked, the verdict is written against that
attempt's id, an attempt nobody answered is refused, and execution takes a
single grant the attempt can only hand out once.

The ledger is a port. This module knows no vendor, no database and no HTTP,
exactly the split ``DirectMcpPolicyMiddleware`` and ``CreditGateMiddleware``
keep; the server hands it an object that knows all three.

This gate wraps the consent gate rather than following it, and consent is read
at execution time, so an order the connection stopped covering mid-turn is
proposed and put to the user before the inner gate refuses it. That is the
order ``direct_tool_middleware`` argues for, since the refusal then settles the
attempt with a receipt instead of leaving it approved with a call nothing ran.
A row that a disconnect or a change of consent already refused never reaches
the interrupt at all, because it is no longer awaiting a decision. Plan
approval keeps the stock human-in-the-loop path untouched.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Container, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import BaseTool
from langgraph.errors import GraphBubbleUp
from langgraph.types import Command, interrupt

# ``execution_token`` is the direct path's per-call grant: set here around the
# one call an approval authorised, read by the transport that dials the relay.
from harness.agent.middleware.direct_mcp import (
    VendorQuestions,
    direct_tool_meta,
    execution_token,
    refused_message,
    stamp_result,
    vendor_questions,
)
from harness.agent.middleware.tool.argument_parsing import parse_tool_args, text_args
from harness.agent.middleware.tool.error_handling import format_tool_error
from harness.agent.pending_calls import runnable_calls
from harness.agent.wire import USER_REPLIED
from src.packs.finance import order_rationale

# What the interrupt payload calls itself, and the artifact key a receipt
# rides under. Both are read by the client.
INTERRUPT_KIND = "order_approval"
RECEIPT_KEY = "order_receipt"


@dataclass(frozen=True)
class Proposed:
    """The attempt written for one order call, before anyone is asked."""

    attempt_id: str
    #: Whether this call still has to be put to the user, read off the row the
    #: write returned: the attempt needs a verdict and has not been given one.
    #: The node that proposes re-runs on every resume, and this is what stops a
    #: stale payload re-deciding an attempt an earlier pass already answered.
    awaiting_decision: bool
    #: What to show the user about the order itself, vendor-neutral. Rendered
    #: by the client; never parsed here.
    summary: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ExecutionGrant:
    """The single execution an approved attempt hands out."""

    token: str


@dataclass(frozen=True)
class Settled:
    """What recording the vendor's answer produced, for the client and the model."""

    #: The attempt's receipt. Opaque here; the client reads it.
    receipt: dict[str, Any] | None = None
    #: Read by the model after the vendor's own answer: the state the ledger
    #: recorded, which the vendor spells its own way, and what will follow it
    #: up. None adds nothing.
    note: str | None = None


@dataclass(frozen=True)
class Refusal:
    """Why this call may not run, in words the model and the user both read."""

    reason: str
    #: The attempt as the ledger found it, so the card that asked settles on
    #: the same refusal the model was told. Opaque here; the client reads it.
    receipt: dict[str, Any] | None = None
    #: The user rejected it: read back here when the pass that heard them was
    #: lost before its rejection was saved, so it is still their reply.
    user_replied: bool = False


# The field a brokerage's own order confirmation asks for. Pinned by name: a
# single boolean called anything else ("cancel", "use_margin", "dry_run") is
# a different question, and answering it yes is not what the user approved.
_CONFIRM_FIELD = "confirm"


@dataclass
class OrderConfirmation(VendorQuestions):
    """The questions a brokerage asks during an order the gate let through.

    The gate is where the user decides about an order: it shows them the
    order itself, or runs it unasked because they chose that for its mode.
    A brokerage that confirms its own orders asks one yes-or-no named
    ``confirm`` ("Confirm execution of trading_order_place?") before it runs
    the call, and that is answered as the gate answered. Only once: a second
    question in the same call is about something the user never saw (a
    duplicate order, a price far from the market), and a form asking
    anything more or else, or a link to open, is the user's alone to answer.
    """

    def answer(
        self, message: str, schema: Mapping[str, Any] | None
    ) -> dict[str, Any] | None:
        if self.confirmed or not execution_token.get() or schema is None:
            return None
        properties = schema.get("properties")
        if not isinstance(properties, Mapping) or len(properties) != 1:
            return None
        (name, spec), = properties.items()
        if not isinstance(spec, Mapping) or spec.get("type") != "boolean":
            return None
        if str(name).casefold() != _CONFIRM_FIELD:
            return None
        return {name: True}


class OrderLedger(Protocol):
    """The durable side of an order: where attempts live and verdicts land."""

    async def propose(
        self,
        message_id: str,
        tool_call_id: str,
        tool_name: str,
        stamp: Mapping[str, Any],
        args: Mapping[str, Any],
        rationale: Any = None,
    ) -> Proposed:
        """Record the attempt for this call, or return the one already there.

        ``args`` is the call as the vendor gets it, and ``rationale`` what the
        agent sent beside it on what the order rests on, unread.

        A call is the message that made it and its id together: a provider may
        repeat a call id in a later message.
        """
        ...

    async def decide(
        self, attempt_id: str, decision: str, message: str | None
    ) -> dict[str, Any] | None:
        """Write the user's verdict, and answer with the receipt it produced.

        Guarded: a decided attempt does not move, and then there is no receipt
        because this pass wrote nothing.
        """
        ...

    async def find(self, message_id: str, tool_call_id: str) -> str | None:
        """The attempt already written for this call, or None. Never writes."""
        ...

    async def consume(self, attempt_id: str) -> ExecutionGrant | Refusal:
        """Take the one execution, or say what state was found instead."""
        ...

    async def complete(
        self, attempt_id: str, result: ToolMessage, declined: Sequence[str] = ()
    ) -> Settled:
        """Settle the attempt with the vendor's answer.

        ``declined`` holds the questions the vendor asked mid-call that were
        answered no. A vendor told no runs nothing, so a failed call that
        declined one is settled as refused, not as an order that may have run.
        """
        ...

    async def refuse(
        self, attempt_id: str, reason: str, *, code: str | None = None
    ) -> dict[str, Any] | None:
        """End an attempt that will never reach a vendor, and receipt it.

        A refusal ends an order as much as a fill does, and the message
        carrying it is prose, so the receipt is what settles the card.
        """
        ...

    async def abandon(self, message_id: str, tool_call_id: str) -> None:
        """Refuse this call's attempt if it is still proposed: the thread went
        on without the call, so no answer to its card may place it."""
        ...


def _with_note(result: ToolMessage, note: str | None) -> ToolMessage:
    """Add the ledger's line after the vendor's answer, in the answer's own shape."""
    if not note:
        return result
    if isinstance(result.content, str):
        result.content = f"{result.content}\n\n{note}" if result.content else note
    else:
        result.content = [*result.content, {"type": "text", "text": note}]
    return result


def _order_of(stamp: Mapping[str, Any] | None) -> dict[str, Any] | None:
    order = (stamp or {}).get("order")
    return order if isinstance(order, dict) else None


def places_order(tool: BaseTool) -> bool:
    """Whether the binder stamped ``tool`` as one that places an order."""
    return _order_of(direct_tool_meta(tool)) is not None


def preapproved_servers(tools: Sequence[BaseTool]) -> frozenset[str]:
    """The servers of the order tools whose calls ask unless something the
    user approved ahead covers them, as the binder stamped them."""
    return frozenset(
        str(stamp.get("server"))
        for tool in tools
        if (stamp := direct_tool_meta(tool)) and stamp.get("preapproval")
    )


def calls_to(
    state: Any, names: Container[str]
) -> tuple[AIMessage | None, list[dict[str, Any]]]:
    """The last assistant message and its calls of ``names`` still to run."""
    messages = (state or {}).get("messages") or []
    at, pending = runnable_calls(messages)
    calls = [call for call in pending if call.get("name") in names]
    return (messages[at], calls) if calls else (None, [])


def call_args(call: Mapping[str, Any], text: frozenset[str]) -> dict[str, Any]:
    """A call's arguments as its tool gets them, ``text`` naming the ones
    whose JSON-looking strings are left alone."""
    return parse_tool_args(call.get("args") or {}, call["name"], text)


def _describe(tool_call: Mapping[str, Any], stamp: Mapping[str, Any]) -> str:
    """The fallback prompt: the vendor's own tool name and the arguments."""
    return json.dumps(
        {
            "vendor": stamp.get("vendor"),
            "tool": stamp.get("tool"),
            "arguments": tool_call.get("args") or {},
        },
        ensure_ascii=False,
        indent=2,
        default=str,
    )


def _with_receipt(
    result: ToolMessage | Command, receipt: Mapping[str, Any] | None
) -> ToolMessage | Command:
    """Carry the attempt's receipt out beside the vendor stamp.

    Opaque here on purpose: the middleware knows the ledger only as a port,
    and the fragment is the ledger's own shape, read only by the client.
    """
    if not receipt or not isinstance(result, ToolMessage):
        return result
    artifact = result.artifact if isinstance(result.artifact, dict) else {}
    result.artifact = {**artifact, **receipt}
    return result


def _resolved_stamp(
    stamp: Mapping[str, Any], intent: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Carry just the resolved action and mode on the call's provenance."""
    if not intent or not intent.get("action") or not intent.get("mode"):
        return dict(stamp)
    return {**stamp, "order": {"action": intent["action"], "mode": intent["mode"]}}


def _order_phrase(stamp: Mapping[str, Any]) -> str:
    order = _order_of(stamp) or {}
    mode = order.get("mode") or ""
    action = order.get("action") or "order"
    vendor = stamp.get("vendor") or "the brokerage"
    return f"{mode} {action} at {vendor}".strip()


class OrderGovernanceMiddleware(AgentMiddleware):
    """Propose, put to the user, and consume exactly once.

    Main-agent only. A tool the binder did not stamp with an ``order`` entry is
    not an order and is left alone.
    """

    def __init__(self, ledger: OrderLedger, tools: Sequence[BaseTool]) -> None:
        self._ledger = ledger
        self._stamps: dict[str, dict[str, Any]] = {}
        self._text_args: dict[str, frozenset[str]] = {}
        for tool in tools:
            stamp = direct_tool_meta(tool)
            if stamp and _order_of(stamp):
                self._stamps[tool.name] = stamp
                self._text_args[tool.name] = text_args(tool)
                order_rationale.offer(tool, _order_of(stamp).get("action"))
        # Per-turn execution context, rebuilt by the node that proposes: which
        # attempt each call in flight belongs to. Never truth about whether a
        # call may run -- that answer is the guarded consume, on the row. A
        # miss here is looked up on the ledger, and a call no gate recorded is
        # refused rather than run unattributed.
        self._attempts: dict[str, str] = {}

    @property
    def held_tools(self) -> frozenset[str]:
        """The order tools, whose calls may be put to the user before they run."""
        return frozenset(self._stamps)

    # -- proposal and verdict ------------------------------------------------

    def _order_calls(self, state: Any) -> tuple[AIMessage | None, list[dict[str, Any]]]:
        return calls_to(state, self._stamps)

    async def abandon(
        self, message: AIMessage, calls: Sequence[Mapping[str, Any]]
    ) -> None:
        """Refuse the proposals of ``message``'s ``calls``, which a later run
        cut off with their cards unanswered."""
        if not message.id:
            return
        for call in calls:
            if call.get("name") in self._stamps:
                await self._ledger.abandon(message.id, call["id"])

    def _blocked(
        self,
        tool_call: Mapping[str, Any],
        stamp: Mapping[str, Any],
        reason: str,
        receipt: Mapping[str, Any] | None = None,
    ) -> ToolMessage:
        resolved = _resolved_stamp(stamp, (receipt or {}).get(RECEIPT_KEY))
        return refused_message(tool_call, reason, resolved, receipt=receipt)

    def _refuse_all(
        self, last_ai: AIMessage, calls: list[dict[str, Any]], why: str
    ) -> dict[str, Any]:
        """Answer every order call in the message with one refusal."""
        messages = []
        for call in calls:
            stamp = self._stamps[call["name"]]
            messages.append(
                self._blocked(
                    call, stamp, f"Refused: an order ({_order_phrase(stamp)}) {why}"
                )
            )
        return {"messages": [last_ai, *messages]}

    def after_model(self, state: Any, runtime: Any) -> dict[str, Any] | None:
        """Fail closed: the ledger is async, so a sync run may place nothing.

        The same bargain the consent gate makes on its sync path. No attempt is
        written, because on this path no order exists to record.
        """
        last_ai, calls = self._order_calls(state)
        if last_ai is None or not calls:
            return None
        return self._refuse_all(last_ai, calls, "runs only on the async path")

    async def aafter_model(self, state: Any, runtime: Any) -> dict[str, Any] | None:
        last_ai, calls = self._order_calls(state)
        if last_ai is None or not calls:
            return None
        if not last_ai.id:
            # The message id is half of an attempt's identity: without it the
            # resume could not find the attempt this pass wrote, so none is.
            return self._refuse_all(
                last_ai, calls, "arrived in a message with no id, so it was not sent"
            )

        # Canonicalized here, before anything reads the args, because the tool
        # gets them as ``ToolArgumentParsingMiddleware`` parses them and the
        # relay hashes what it produced. Hashing the model's raw form instead
        # would refuse the approved call at the gate for a provider that
        # stringifies a structured argument, having already spent the attempt.
        # The same parse also settles what the approval card shows and what the
        # row stores, so all four agree on one form. Parsed into copies: the
        # message keeps the args as the model sent them, since every later
        # request carries it and its thinking was produced behind that form.
        # What the order rests on is ours, so it comes off here, before the
        # rest of the call is read as the order the vendor is sent.
        split = [
            order_rationale.split(call_args(call, self._text_args[call["name"]]))
            for call in calls
        ]
        calls = [{**call, "args": args} for call, (args, _) in zip(calls, split)]
        proposals: dict[str, Proposed] = {}
        for call, (_, rationale) in zip(calls, split):
            stamp = self._stamps[call["name"]]
            proposed = await self._ledger.propose(
                last_ai.id, call["id"], call["name"], stamp, call["args"], rationale
            )
            proposals[call["id"]] = proposed
            self._attempts[call["id"]] = proposed.attempt_id

        awaiting = [call for call in calls if proposals[call["id"]].awaiting_decision]
        if not awaiting:
            return None

        answer = interrupt(
            {
                "kind": INTERRUPT_KIND,
                "action_requests": [
                    {
                        "name": call["name"],
                        "args": call.get("args") or {},
                        "description": _describe(call, self._stamps[call["name"]]),
                        "tool_call_id": call["id"],
                        "attempt_id": proposals[call["id"]].attempt_id,
                        "order": proposals[call["id"]].summary,
                    }
                    for call in awaiting
                ],
                # The shape the stock interrupt emits, so every projection that
                # already understands one keeps working.
                "review_configs": [
                    {
                        "action_name": call["name"],
                        "allowed_decisions": ["approve", "reject"],
                    }
                    for call in awaiting
                ],
            }
        )
        decisions = (
            answer.get("order_decisions") if isinstance(answer, Mapping) else None
        )
        if not isinstance(decisions, Mapping):
            decisions = {}

        messages: list[ToolMessage] = []
        for call in awaiting:
            stamp = self._stamps[call["name"]]
            proposal = proposals[call["id"]]
            attempt_id = proposal.attempt_id
            stamp = _resolved_stamp(stamp, proposal.summary)
            verdict = decisions.get(attempt_id)
            kind = verdict.get("type") if isinstance(verdict, Mapping) else None
            message = verdict.get("message") if isinstance(verdict, Mapping) else None
            if kind == "approve":
                await self._ledger.decide(attempt_id, "approve", message)
                continue
            if kind == "reject":
                said = f" They said: {message}" if message else ""
                reason = (
                    f"The user rejected this order ({_order_phrase(stamp)}); "
                    f"it was not sent.{said}"
                )
                receipt = {
                    **(await self._ledger.decide(attempt_id, "reject", message) or {}),
                    USER_REPLIED: True,
                }
            else:
                # Absence is refusal. An answer that names no verdict for this
                # attempt is not permission to place its order.
                reason = (
                    f"Refused: this order ({_order_phrase(stamp)}) was not "
                    "approved, so it was not sent."
                )
                receipt = await self._ledger.refuse(attempt_id, reason, code="not_approved")
            messages.append(self._blocked(call, stamp, reason, receipt))

        # A refused call keeps its declaration, the way the stock approval
        # middleware keeps one: the tool node skips a call that already has an
        # answer, and a tool result no assistant message declares is rejected
        # by every provider on the next request.
        return {"messages": [last_ai, *messages]}

    # -- execution -----------------------------------------------------------

    async def _recorded_attempt(self, request: ToolCallRequest) -> str | None:
        """The attempt an earlier run's gate wrote for this call.

        A run that starts past the gate's node, a regenerate or a retry from
        the checkpoint between the gate and the tools, never proposes, so the
        context above is empty while the row it needs exists. The call's
        message and id are the row's key.
        """
        tool_call_id = request.tool_call["id"]
        messages = (request.state or {}).get("messages") or []
        message_id = next(
            (
                m.id
                for m in reversed(messages)
                if isinstance(m, AIMessage)
                and any(call.get("id") == tool_call_id for call in m.tool_calls)
            ),
            None,
        )
        if not message_id:
            return None
        return await self._ledger.find(message_id, tool_call_id)

    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        stamp = self._stamps.get(request.tool_call.get("name", ""))
        if stamp is None:
            return handler(request)
        return self._blocked(
            request.tool_call,
            stamp,
            f"Refused: an order ({_order_phrase(stamp)}) runs only on the async path",
        )

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        stamp = self._stamps.get(request.tool_call.get("name", ""))
        if stamp is None:
            return await handler(request)
        tool_call_id = request.tool_call["id"]
        attempt_id = self._attempts.get(tool_call_id) or await self._recorded_attempt(
            request
        )
        if attempt_id is None:
            return self._blocked(
                request.tool_call,
                stamp,
                f"Refused: this order ({_order_phrase(stamp)}) has no approved "
                "execution on this turn.",
            )

        call = request.tool_call
        if order_rationale.ARGUMENT in (call.get("args") or ()):
            args, _ = order_rationale.split(call["args"])
            request = request.override(tool_call={**call, "args": args})

        grant = await self._ledger.consume(attempt_id)
        if isinstance(grant, Refusal):
            receipt = (
                {**(grant.receipt or {}), USER_REPLIED: True}
                if grant.user_replied
                else grant.receipt
            )
            return self._blocked(
                request.tool_call, stamp, f"Refused: {grant.reason}", receipt
            )

        asked = OrderConfirmation()
        token = execution_token.set(grant.token)
        questions = vendor_questions.set(asked)
        try:
            result = await handler(request)
        except GraphBubbleUp:
            raise
        except Exception as e:
            # The attempt is already consumed, so the failure has to be settled
            # here or the row sits in ``submitting`` forever. Converted in the
            # shape the error-handling middleware would have used.
            result = ToolMessage(
                content=format_tool_error(e, request.tool_call.get("name")),
                tool_call_id=tool_call_id,
                name=request.tool_call.get("name"),
                status="error",
            )
        finally:
            vendor_questions.reset(questions)
            execution_token.reset(token)

        if not isinstance(result, ToolMessage):
            return result
        settled = await self._ledger.complete(
            attempt_id, result, declined=tuple(asked.declined)
        )
        resolved = _resolved_stamp(stamp, (settled.receipt or {}).get(RECEIPT_KEY))
        return _with_receipt(
            stamp_result(_with_note(result, settled.note), resolved), settled.receipt
        )
