"""Which automation changes from a computer's token wait for the user's OK,
and what a save through the files is told instead.

``la`` holds such a change open for the user's answer
(``cli_approval.automation_runs``): a create, edit, run now or resume whose
runs would go to a computer other than the token's own. The file mount and
the file tools cannot hold a save open, so they refuse what ``la`` would
hold, a delete too, and point at the ``la`` command, which asks
(``automation_held``). Both read the change the same two steps:
``automation_target``, then ``automation_ask`` once the place is known.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal

from pydantic import ValidationError

from src.server.database.automation import get_automation
from src.server.database.conversation.threads_read import get_thread_auth_meta
from src.server.database.turn_targets import Place
from src.server.models.automation import AutomationCreate, AutomationUpdate
from src.server.services.automations.lifecycle import (
    TRIGGERABLE,
    AutomationRefusal,
    check_claude_code_hosted,
    check_delivery,
    check_model,
    resume_refusal,
    trigger_edit_refusal,
    trigger_refusal,
)
from src.server.utils.pg_sanitize import normalize_uuid

if TYPE_CHECKING:
    from src.server.dependencies.cli_approval import Ask

#: A change a save through the files makes that ``la`` would hold for the user's OK.
HeldChange = Literal["create", "edit", "resume", "delete"]

#: What decides the work an automation's runs do, so a change to any of
#: them while a request waits needs a new OK.
_RUN_FIELDS: Final = (
    "name",
    "instruction",
    "llm_model",
    "additional_context",
    "workspace_id",
    "thread_strategy",
    "conversation_thread_id",
    "trigger_type",
    "cron_expression",
    "trigger_config",
    "timezone",
    "delivery_config",
)

# What a save that ``la`` would hold for the user's OK is told instead.
_ELSEWHERE = "its runs would go to another computer than this one, which waits for the user's OK in the app"
_HELD: dict[HeldChange, str] = {
    "delete": "deleting an automation waits for the user's OK in the app. Run `la automations delete {id}`, which asks them.",
    "create": (
        f"{_ELSEWHERE}. Create it with `la automations create`, which asks them; it takes a cron or "
        "one-time schedule, so for anything else ask the user to create it on the Automations page."
    ),
    "edit": (
        f"{_ELSEWHERE}. Change it with `la automations edit {{id}}`, which asks them; for a change "
        "it can't make, ask the user to make it on the Automations page."
    ),
    "resume": f"{_ELSEWHERE}. Resume it with `la automations resume {{id}}`, which asks them.",
}


def held_refusal(kind: HeldChange, automation_id: str | None) -> str:
    """What a save of a change ``la`` would hold is refused with."""
    done = "deleted" if kind == "delete" else "saved"
    return f"nothing was {done}: {_HELD[kind].format(id=automation_id)}"


@dataclass(frozen=True)
class AutomationTarget:
    """An automation change the route would make: ``stored`` is the row it
    writes over (empty for a create), ``fields`` what it saves, and
    ``runs_into`` the thread its runs would start turns in once written."""

    user_id: str
    kind: str
    automation_id: str | None
    body: AutomationCreate | AutomationUpdate | None
    stored: dict[str, Any]
    fields: dict[str, Any]
    workspace_id: str
    runs_into: Any
    moved: bool

    def after(self, name: str) -> Any:
        return self.fields.get(name, self.stored.get(name))


async def automation_target(
    user_id: str,
    kind: str,
    automation_id: str | None,
    body: AutomationCreate | AutomationUpdate | None,
    fields: dict[str, Any] | None = None,
) -> AutomationTarget | None:
    """The automation change ``kind`` (``create``, ``edit``, ``trigger`` or
    ``resume``) would make; None for what the route refuses itself, which is
    left to it, so nothing is asked. ``fields`` is what a save writes where
    that is not the body's own, as a save through the files writes it."""
    stored: dict[str, Any] = {}
    if automation_id is not None:
        stored = await get_automation(automation_id, user_id) or {}
        if not stored:
            return None  # The route's own 404.
    if isinstance(body, AutomationUpdate) and stored:
        # The route reads an edit by the stored trigger's kind.
        try:
            AutomationUpdate.model_validate(
                body.model_dump(exclude_unset=True),
                context={"trigger_type": stored.get("trigger_type")},
            )
        except ValidationError:
            return None  # The route's own 422.
    if fields is None:
        # What the route saves.
        if isinstance(body, AutomationUpdate):
            fields = body.saved_fields()
        else:
            fields = body.model_dump(exclude_none=True) if body is not None else {}
    moved = "workspace_id" in fields
    workspace_id = fields.get("workspace_id", stored.get("workspace_id"))
    if not workspace_id:
        # A create naming none is the route's refusal; an older row on
        # none fails its runs, so none start.
        return None
    # What the route itself refuses for this kind, before anyone is asked.
    if kind == "trigger" and stored.get("status") not in TRIGGERABLE:
        return None
    if kind == "resume" and resume_refusal(stored) is not None:
        return None
    if isinstance(body, AutomationCreate) and trigger_refusal(body.trigger_type):
        return None
    if isinstance(body, AutomationUpdate) and trigger_edit_refusal(
        stored.get("trigger_type"), fields
    ):
        return None
    # A pin names a thread in the automation's workspace, or the route
    # refuses the write.
    pin = fields.get("conversation_thread_id")
    if pin is not None:
        pinned = await get_thread_auth_meta(str(pin))
        if (
            pinned is None
            or pinned["user_id"] != user_id
            or str(pinned["workspace_id"]).lower() != str(workspace_id).lower()
        ):
            return None  # The route's own refusal.
    # The thread its runs would start turns in once written: the one the
    # write names, else none for a move to another workspace, which
    # unpins, else the stored one. Checked again after the OK.
    if pin is not None:
        runs_into = pin
    elif moved and normalize_uuid(str(workspace_id)) != normalize_uuid(
        str(stored.get("workspace_id") or "")
    ):
        runs_into = None
    else:
        runs_into = stored.get("conversation_thread_id")
    return AutomationTarget(
        user_id=user_id,
        kind=kind,
        automation_id=automation_id,
        body=body,
        stored=stored,
        fields=fields,
        workspace_id=str(workspace_id),
        runs_into=runs_into,
        moved=moved,
    )


async def automation_ask(
    target: AutomationTarget,
    place: Place | None,
    computer_id: str | None,
    *,
    checked_earlier: bool = False,
) -> Ask | None:
    """What the user is asked before ``target`` is written from
    ``computer_id``, a token's own, when its runs go to ``place``, its
    workspace's (the executor continues a pinned thread only while it lives
    there, and makes a missing one again there). None where nothing is
    asked: runs that stay on ``computer_id``, and what the route refuses.
    ``checked_earlier`` says the caller ran the route's checks before asking
    and saves on what it read then, so a refusal here would not stop its
    save: the delivery's chats are not checked again, and a model refused
    here is asked about like any other."""
    # The gate module imports this one.
    from src.server.dependencies.cli_approval.core import _ask, _preview
    from src.server.dependencies.cli_approval.turns import _elsewhere, _place_details

    if not _elsewhere(computer_id, place):
        return None
    stored, body = target.stored, target.body
    # A model the route would refuse, checked as it checks one: only a new
    # name. Read only for runs that go elsewhere, where it would ask.
    model = body.llm_model if body is not None else None
    runs_on = target.after("llm_model")
    try:
        if model and model != stored.get("llm_model"):
            await check_model(target.user_id, model, None)
        # A Claude Code model and a place are judged together, as the route does.
        if not stored or runs_on != stored.get("llm_model") or target.moved:
            await check_claude_code_hosted(target.user_id, runs_on, target.workspace_id)
    except AutomationRefusal:
        if not checked_earlier:
            return None  # The route's own refusal.
    # A chat the route would refuse to deliver to, checked only before
    # asking, since it asks the messaging service: a save that cannot
    # succeed does not ask the user first.
    delivery = target.fields.get("delivery_config") or {}
    if delivery.get("methods") and not checked_earlier:
        saved = (stored.get("delivery_config") or {}).get("methods") or []
        try:
            await check_delivery(target.user_id, delivery["methods"], stored=saved)
        except AutomationRefusal:
            return None  # The route's own refusal.
    name = target.after("name")
    return _ask(
        "automation_change",
        kind=target.kind,
        path={"automation_id": target.automation_id},
        body=body,
        target={"id": target.automation_id, "name": name},
        details={
            "kind": target.kind,
            "automation_name": name,
            "prompt_preview": _preview(target.after("instruction")),
            **_place_details(place),
        },
        computer_id=place.computer_id,
        acts_on={field: stored.get(field) for field in _RUN_FIELDS} if stored else None,
    )


async def automation_held(
    user_id: str,
    kind: HeldChange,
    *,
    computer_id: str | None = None,
    workspace_id: str | None = None,
    automation_id: str | None = None,
    body: AutomationCreate | AutomationUpdate | None = None,
    fields: dict[str, Any] | None = None,
) -> bool:
    """Whether ``la`` would hold this change for the user's OK: a delete, and
    a create, edit or resume whose runs would go to a computer other than the
    one it is made from. That is ``computer_id``, a token's own; where none
    is named, the computer ``workspace_id`` runs on, and with neither, none,
    so every computer is another. For the surfaces that cannot hold a request
    open for an answer (the file mount, and the file tools in process), which
    refuse instead. They pass ``fields``, what their save writes, nulls included,
    and have run the route's checks before this is asked: the save commits on
    what it read then, so a check that fails here would not stop it and does
    not clear the hold."""
    if kind == "delete":
        # The route's own 404 where the user has none.
        return automation_id is not None and await get_automation(automation_id, user_id) is not None
    # The gate module imports this one.
    from src.server.dependencies.cli_approval.turns import _turn_place

    if computer_id is None and workspace_id is not None:
        own = await _turn_place(user_id, workspace_id=workspace_id)
        computer_id = own.computer_id if own is not None else None
    target = await automation_target(user_id, kind, automation_id, body, fields)
    if target is None:
        return False
    place = await _turn_place(user_id, workspace_id=target.workspace_id)
    return await automation_ask(target, place, computer_id, checked_earlier=True) is not None
