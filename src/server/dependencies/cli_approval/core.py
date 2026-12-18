"""The hold every surface goes through: what a request is for (``_ask``),
the user's answer (``gate``), and the refusals a held request ends in."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import Any, Final

from fastapi import HTTPException, Request
from pydantic import BaseModel

from src.config.product import get_product
from src.config.settings import (
    get_cli_approval_hold_seconds,
    get_cli_approval_max_pending,
    get_cli_approval_pending_ttl,
)
from src.server.database.computer import get_computer
from src.server.database.conversation.threads_read import get_thread_auth_meta
from src.server.database.home_workspace import is_home_row
from src.server.database.workspace import get_workspace
from src.server.dependencies.principal import (
    CliCall,
    Principal,
    computer_call,
    uuid_or_none,
)
from src.server.services import cli_approvals as store
from src.server.services.cli_calls import note_approved

logger = logging.getLogger(__name__)

#: Header naming the request a send already waits on, so a send that crosses
#: the user's answer, or outlives its request, is told so rather than asking
#: again.
APPROVAL_HEADER: Final = "X-Langalpha-Approval"

#: How much of a message or an automation's prompt the app shows.
PREVIEW_CHARS: Final = 280

# A held request asks again at most this many times, should copies of it keep
# taking each other's approvals or moving its request.
_MAX_ROUNDS: Final = 5


#: What the app shows of a request: the mapping, or a coroutine function
#: reading it, which ``gate`` calls only when it writes the request down, so
#: a costly read is spent once per request rather than on every check.
Details = dict[str, Any] | Callable[[], Awaitable[dict[str, Any]]]


@dataclass(frozen=True)
class Ask:
    """What the user is asked to approve. ``intent`` is what an approval is
    for, so only the same command takes it; ``target`` and ``details`` are
    what the app shows."""

    action: str
    intent: dict[str, Any]
    target: dict[str, Any]
    details: Details
    #: What the command says it waits for and what the user declined.
    waiting: str = "approve this"
    declined: str = "this"

    @property
    def digest(self) -> str:
        return hashlib.sha256(
            json.dumps(self.intent, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()


def _ask(
    action: str,
    *,
    target: dict[str, Any],
    details: Details,
    kind: str | None = None,
    path: dict[str, Any] | None = None,
    query: dict[str, Any] | None = None,
    body: BaseModel | None = None,
    computer_id: str | None = None,
    acts_on: dict[str, Any] | None = None,
    waiting: str = Ask.waiting,
    declined: str = Ask.declined,
) -> Ask:
    """The one rule for what a request is for: the action (and ``kind``, the
    route among those sharing one), the ids its path names, the parsed query
    that changes what it does, the whole parsed body, and the computer the
    user is shown it runs or is created on, so an approval never carries the
    work to another one (a workspace may move, or the primary change, while
    the request waits), and ``acts_on``, the stored state that decides what
    runs, so an edit while it waits needs a new OK. A turn's request key is in its body, and a retransmit
    sends the same one, so the same command sent again still finds its own
    request."""
    intent = {
        "action": action,
        "kind": kind,
        "path": path or {},
        "query": query or {},
        # What the request set, so a field left out and one sent as its
        # default stay apart where the route tells them apart.
        "body": body.model_dump(mode="json", exclude_unset=True) if body is not None else None,
    }
    if computer_id is not None:
        intent["computer_id"] = computer_id
    if acts_on is not None:
        intent["acts_on"] = json.loads(json.dumps(acts_on, default=str))
    return Ask(action, intent, target, details, waiting, declined)


Builder = Callable[[CliCall | None], Awaitable[Ask | None]]


def held_for_approval(principal: Principal) -> bool:
    """Whether the caller is a computer's token, which the user approves for
    (a signed-in person and a person's own CLI login are not): the one test,
    for a route that refuses such a caller instead of asking."""
    return principal.computer_id is not None


async def gate(request: Request, principal: Principal, build: Builder) -> None:
    """Return once the user approved what ``build`` asks, taking the
    approval; raise otherwise. Only a computer's token is held, and ``build``
    answering None asks nothing."""
    if not held_for_approval(principal):
        return
    call = computer_call(request.scope)
    ask = await _built(build, call)
    if ask is None:
        return
    try:
        approval_id = await _hold(request, principal, call, ask)
    except store.Unavailable:
        # Nothing runs without an approved record to take, and none can be
        # read or written.
        logger.warning(
            "CLI approval unavailable (user=%s, action=%s)", principal.user_id, ask.action
        )
        raise _refusal(
            503,
            "approval_unavailable",
            "Can't ask for approval right now; nothing was done. Try again shortly.",
        ) from None
    # The user approved what they were shown; where it would run may have
    # changed while the request waited (its workspace or automation moved).
    again = await _built(build, call)
    if again is not None and again.digest != ask.digest:
        raise _expired()
    # The OK may have come within the hold, leaving the command no other sign
    # that the user was asked (``cli_calls.APPROVED_HEADER``).
    note_approved(request.scope, approval_id)


async def _built(build: Builder, call: CliCall | None) -> Ask | None:
    """What ``build`` asks, as the call's own: the dialog names the thread
    that asked, so the same request from another thread is another one."""
    ask = await build(call)
    if ask is None:
        return None
    return replace(ask, intent={**ask.intent, "requester": call.thread_id if call else None})


async def _hold(request: Request, principal: Principal, call: CliCall | None, ask: Ask) -> str:
    """Return the id of the approval taken; raise otherwise."""
    user_id = principal.user_id
    named = uuid_or_none(request.headers.get(APPROVAL_HEADER))
    deadline = time.monotonic() + get_cli_approval_hold_seconds()
    summary: dict[str, Any] | None = None
    last: store.Approval | None = None
    for _ in range(_MAX_ROUNDS):
        if await request.is_disconnected():
            # The command quit: an OK given meanwhile is left untaken.
            raise _expired()
        found = await store.ask(
            user_id,
            principal.computer_id,
            ask.digest,
            action=ask.action,
            named=named,
            summary=summary,
            ttl=get_cli_approval_pending_ttl(),
            max_pending=get_cli_approval_max_pending(),
        )
        if found.outcome == store.TAKEN:
            await store.announce(user_id, found.approval_id, store.USED)
            return found.approval_id
        if found.outcome == store.REJECTED:
            raise _rejected(ask)
        if found.outcome == store.LIMIT:
            raise _refusal(
                429,
                "approval_limit",
                "Too many requests are waiting for the user's answer in the app; "
                "wait for them to be answered or to expire",
            )
        if found.outcome == store.ABSENT:
            if named is not None:
                # What it waited on lapsed, or a copy of the command took it.
                raise _expired()
            details = ask.details if isinstance(ask.details, dict) else await ask.details()
            summary = {
                "target": ask.target,
                "details": details,
                "requester": await _requester(principal, call),
            }
            continue
        if found.outcome == store.MOVED:
            continue
        if found.outcome == store.CREATED:
            await store.announce(user_id, found.approval_id, store.PENDING)
        answer = await store.wait_for_answer(user_id, found.approval_id, deadline)
        if answer is not None:
            last = answer
            if answer.status == store.REJECTED:
                raise _rejected(ask)
            if answer.status == store.PENDING:
                raise _pending(answer, ask)
        # Approved, which the next round takes; or used by a copy of the
        # command, or gone, which the next round finds absent.
    if last is not None:
        raise _pending(last, ask)
    raise store.Unavailable()


def _refusal(status: int, kind: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=status, detail={"type": kind, "message": message, **extra})


def _expired() -> HTTPException:
    return _refusal(
        403,
        "approval_expired",
        "This request is no longer waiting in the app; nothing was done. "
        "Run the command again to ask again.",
    )


def _rejected(ask: Ask) -> HTTPException:
    return _refusal(
        403, "approval_rejected", f"The user declined {ask.declined} in the app; nothing was done"
    )


def _pending(approval: store.Approval, ask: Ask) -> HTTPException:
    return _refusal(
        403,
        "approval_pending",
        f"Waiting for the user to {ask.waiting} in the {get_product().name} app",
        approval_id=approval.approval_id,
        expires_at=approval.expires_at.isoformat(),
    )


async def _requester(principal: Principal, call: CliCall | None) -> dict[str, Any]:
    """Who asked, as the call reports it: the thread's agent, or a command
    that names no thread."""
    computer = await get_computer(principal.computer_id)
    requester: dict[str, Any] = {
        "kind": "command",
        "thread_id": None,
        "thread_title": None,
        "workspace_id": None,
        "workspace_name": None,
        "computer_name": computer.get("name") if computer else None,
    }
    thread = await get_thread_auth_meta(call.thread_id) if call and call.thread_id else None
    # The id was the user's thread when the command started; deleted since,
    # it can be another account's now, whose names are not this user's to see.
    if thread is None or thread["user_id"] != principal.user_id:
        return requester
    workspace = await get_workspace(str(thread["workspace_id"]))
    home = is_home_row(workspace)
    requester.update(
        kind="chief_of_staff" if home else "analyst",
        thread_id=call.thread_id,
        thread_title=thread.get("title"),
        workspace_id=str(thread["workspace_id"]),
        workspace_name=None if home or workspace is None else workspace.get("name"),
    )
    return requester


def _preview(text: str | None) -> str | None:
    text = (text or "").strip()
    if not text:
        return None
    return text if len(text) <= PREVIEW_CHARS else text[: PREVIEW_CHARS - 1].rstrip() + "…"
