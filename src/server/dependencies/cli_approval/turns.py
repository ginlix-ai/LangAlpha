"""Work started on another computer: a message, a retry, and an automation
created, edited, run now or resumed whose runs would go there."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from fastapi import Request

from src.server.database.conversation.threads_read import get_thread_auth_meta
from src.server.database.runs import lifecycle as runs_db
from src.server.database.turn_targets import Place, in_shared_workspace, turn_place
from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask, _preview
from src.server.dependencies.principal import (
    SHARED_WORKSPACE_REFUSAL,
    CliCall,
    Principal,
    check_turn_body,
    computer_call,
    forbidden,
    reaches_shared,
    refuse_loop,
    refuse_rewrite,
    uuid_or_none,
)
from src.server.models.automation import AutomationCreate, AutomationUpdate
from src.server.models.chat import ChatRequest
from src.server.models.workflow import RetryRequest
from src.server.services import membership
from src.server.services.automations.held import automation_ask, automation_target
from src.server.services.home_placement import home_turn_computer
from src.server.services.runs.admission import run_named_by_key
from src.server.services.runs.pending_input import can_retry
from src.server.services.turn_runtime import ensure_home, named_workspace_id


async def refuse_shared(
    principal: Principal, *, workspace_id: Any = None, thread_id: Any = None
) -> None:
    """Refuse a computer's token a shared workspace, or a thread of one, that
    its request's body names, as ``require_scopes`` refuses one its path or
    query names, before the route reads anything of it. A turn there would
    run on the workspace's own computer, none of the user's, so no OK of
    theirs covers it, and the token is their own agent's, which the
    workspace's members did not let in. Read nothing with the ``teams`` door
    shut, and leave what the user does not reach to the route, as
    ``require_scopes`` does (``reaches_shared``)."""
    if principal.computer_id is None or not membership.teams_door_open():
        return
    ids = {"workspace_id": uuid_or_none(workspace_id), "thread_id": uuid_or_none(thread_id)}
    if await in_shared_workspace(**ids) and await reaches_shared(principal.user_id, **ids):
        raise forbidden(SHARED_WORKSPACE_REFUSAL)


async def _turn_place(
    user_id: str, *, workspace_id: str | None = None, thread_id: str | None = None
) -> Place | None:
    """``turn_place``, with Home created and put on its computer before the
    user is asked, as its first turn would: a Home on none follows the
    primary, which could change between the user's OK and the turn, and a
    bound one never moves. A failure refuses the request rather than ask
    about a computer the turn might not use.

    A Home turn is judged on the computer it runs on, which the user is shown
    (``home_placement.home_turn_computer``). Read only: the turn's bind places
    the stand-in, and its START refuses one that then runs anywhere else
    (``admission.refuse_moved_off``)."""
    place = await turn_place(user_id, workspace_id=workspace_id, thread_id=thread_id)
    if place is None or not place.in_home:
        return place
    await ensure_home(user_id)
    place = await turn_place(user_id, workspace_id=workspace_id, thread_id=thread_id)
    if place is None:
        return None
    cloud, stand_in = await home_turn_computer(user_id)
    if not stand_in:
        return place
    return replace(place, computer_id=str(cloud["computer_id"]), computer_name=cloud.get("name"))


def _checked(checked: list[str], place: Place | None) -> None:
    """Record the computer a turn was first checked to run on: the one the
    user is shown when it asks, and the one a move must not take it off when
    it asks nothing (``admission.refuse_moved_off``)."""
    if not checked and place is not None and place.computer_id is not None:
        checked.append(place.computer_id)


def _elsewhere(computer_id: str | None, place: Place | None) -> bool:
    """Whether a turn there runs on a computer other than ``computer_id``,
    the token's own; a place the user does not have is the route's own 404."""
    return place is not None and place.computer_id != computer_id


def _place_details(place: Place) -> dict[str, Any]:
    return {
        "workspace_name": place.workspace_name,
        "computer_name": place.computer_name,
        "in_home": place.in_home,
    }


async def _retransmit(thread_id: str, request_key: str | None) -> bool:
    """Whether this key already reached a run: its route answers the copy
    as a duplicate, so asking would put a request already done to the user."""
    return bool(request_key) and await run_named_by_key(thread_id, request_key) is not None


async def admit_turn(
    request: Request,
    principal: Principal,
    body: ChatRequest,
    thread_id: str | None,
    *,
    from_path: bool = False,
) -> str | None:
    """What a turn's body may ask (``check_turn_body``), then the user's OK
    for one that would run on another computer, before its admission.
    ``thread_id`` is the path's, or the one an external id resolved to; None
    for a thread minted for it. Returns the computer it was checked to run
    on, for a computer's token, which its START holds it to (``_checked``)."""
    await check_turn_body(principal, request, body, thread_id, from_path=from_path)
    # A path's thread is ``require_scopes``'s; an external id's is not.
    await refuse_shared(
        principal, workspace_id=body.workspace_id, thread_id=None if from_path else thread_id
    )

    async def build(call: CliCall | None) -> Ask | None:
        tid = uuid_or_none(thread_id) if thread_id is not None else None
        if thread_id is not None and tid is None:
            return None  # The route's own 404.
        thread = await get_thread_auth_meta(tid) if tid is not None else None
        if thread is not None and (
            thread["user_id"] != principal.user_id or await _retransmit(tid, body.request_key)
        ):
            return None  # The route's own 403, or its duplicate answer.
        # Again here, since the gate builds again after the user's OK: a
        # send into the caller's thread meanwhile changes who sent its turn.
        await refuse_loop(principal, call, tid)
        # Where ``_handle_send_message`` runs it.
        workspace_id = named_workspace_id(body.workspace_id, thread)
        if workspace_id is None:
            return None  # The route's own 400.
        place = await _turn_place(principal.user_id, workspace_id=workspace_id)
        _checked(checked, place)
        if not _elsewhere(principal.computer_id, place):
            return None
        details = {"message_preview": _preview(body.message_text()), **_place_details(place)}
        if thread is not None:
            return _ask(
                "thread_send",
                kind="send",
                path={"thread_id": tid},
                body=body,
                target={"id": tid, "name": thread.get("title")},
                details={"kind": "send", **details},
                computer_id=place.computer_id,
            )
        return _ask(
            "thread_create",
            path={"thread_id": tid},
            body=body,
            target={"id": place.workspace_id, "name": place.workspace_name},
            details=details,
            computer_id=place.computer_id,
        )

    checked: list[str] = []
    await core.gate(request, principal, build)
    return checked[0] if checked else None


async def admit_retry(
    request: Request, principal: Principal, thread_id: str, body: RetryRequest | None
) -> str | None:
    """The history a retry may not rewrite, then the user's OK for one that
    would run on another computer, before its admission. A retry the route
    refuses once admitted (none to retry, a stale run, a retransmit) is not
    asked. Returns the computer it was checked to run on, as ``admit_turn``."""
    refuse_rewrite(principal, body.checkpoint_id if body else None)
    # The path's thread is ``require_scopes``'s.
    await refuse_shared(principal, workspace_id=body.workspace_id if body else None)

    async def build(call: CliCall | None) -> Ask | None:
        tid = uuid_or_none(thread_id)
        thread = await get_thread_auth_meta(tid) if tid is not None else None
        if thread is None or thread["user_id"] != principal.user_id:
            return None
        await refuse_loop(principal, call, tid)
        if body is not None and await _retransmit(tid, body.request_key):
            return None
        latest = await runs_db.get_latest_attempt(tid)
        if latest is None or latest["status"] == "in_progress" or not can_retry(latest):
            return None
        if body is not None and body.run_id and body.run_id != str(
            latest["conversation_response_id"]
        ):
            return None
        workspace_id = named_workspace_id(body.workspace_id if body else None, thread)
        place = await _turn_place(principal.user_id, workspace_id=workspace_id)
        _checked(checked, place)
        if not _elsewhere(principal.computer_id, place):
            return None
        return _ask(
            "thread_send",
            kind="retry",
            path={"thread_id": tid},
            body=body,
            target={"id": tid, "name": thread.get("title")},
            details={"kind": "retry", "message_preview": None, **_place_details(place)},
            computer_id=place.computer_id,
        )

    checked: list[str] = []
    await core.gate(request, principal, build)
    return checked[0] if checked else None


async def automation_runs(
    request: Request,
    principal: Principal,
    kind: str,
    *,
    automation_id: str | None = None,
    body: AutomationCreate | AutomationUpdate | None = None,
) -> str | None:
    """Before an automation is created (``body``), edited (``automation_id``
    and ``body``), run now or resumed (``automation_id``): never into the thread the
    call runs in, or the one that sent it its current turn, whose turns its
    runs would start, and with the user's OK when its runs would go to
    another computer.

    Returns the computer a run now was checked to run on, which its turn is
    held to at START, as a send's is."""
    if principal.computer_id is None:
        return None
    if body is not None and body.conversation_thread_id is not None:
        await refuse_loop(principal, computer_call(request.scope), body.conversation_thread_id)

    async def build(call: CliCall | None) -> Ask | None:
        target = await automation_target(principal.user_id, kind, automation_id, body)
        if target is None:
            return None
        await refuse_loop(principal, call, target.runs_into)
        place = await _turn_place(principal.user_id, workspace_id=target.workspace_id)
        _checked(checked, place)
        return await automation_ask(target, place, principal.computer_id)

    checked: list[str] = []
    await core.gate(request, principal, build)
    return checked[0] if checked else None
