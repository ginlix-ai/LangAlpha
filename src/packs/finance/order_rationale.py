"""What an order or a trading plan rests on, kept with it: the agent's reason,
copies of the files, and the plan an order follows.

The agent sends it as one argument on every order tool. The argument is ours,
so it is taken off a call before anything else reads the call: what the vendor
is sent, hashed and shown is the call without it. The files are copied before
the attempt or the plan is written, since the user approves what they see and
the originals go on changing.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

from langchain_core.tools import BaseTool
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, field_validator

from src.packs.finance.database.trading_plans import get_plan
from src.packs.finance.trading_plans import WITHDRAWING, PlanStatus, plan_words, was_edited
from src.server.services.brokerage_capabilities import OrderAction

#: The argument's name on every order tool. No brokerage's own schema has it.
ARGUMENT = "order_rationale"

#: The pack's name on the objects its copies are kept under.
PACK = "finance"

#: The calls that are a new order, which a required rationale holds to a reason. A
#: change goes on under its order's.
NEW_ORDERS = (OrderAction.PLACE, OrderAction.STAGE, OrderAction.EXERCISE)

#: The calls that only take an order back or move one along, which rest on
#: nothing of their own.
_UNEXPLAINED = (*WITHDRAWING, OrderAction.CONFIRM)

_MB = 1024 * 1024
FILE_MAX_BYTES = 20 * _MB
FILES_MAX_BYTES = 50 * _MB
FILES_MAX = 10
REASON_MAX = 1000

FilePaths = Annotated[
    list[
        Annotated[
            str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1024)
        ]
    ],
    Field(max_length=FILES_MAX),
]


class SentRationale(BaseModel):
    """The argument as the agent sends it."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: str | None = Field(default=None, max_length=REASON_MAX)
    files: FilePaths = []
    plan_id: str | None = None

    @field_validator("reason")
    @classmethod
    def _says_something(cls, reason: str | None) -> str | None:
        """A reason with nothing in it to read is none."""
        return reason if reason and any(c.isalnum() for c in reason) else None


_SCHEMA: dict[str, Any] = {
    "type": "object",
    "description": (
        "What this order rests on. The user reads it on the approval card and in their "
        "order history; the brokerage never sees it."
    ),
    "properties": {
        "reason": {
            "type": "string",
            "maxLength": REASON_MAX,
            "description": (
                "One to three sentences in the user's language: what this order is for and "
                "why now."
            ),
        },
        "files": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                f"Paths of the files the order rests on, at most {FILES_MAX}: workspace files, or "
                "Drive files under `.agents/drive/`. Each is copied as it is now, so later "
                "edits do not change what this order shows."
            ),
        },
        "plan_id": {
            "type": "string",
            "description": (
                "The id, from `la trading-plans list --all`, of the trading plan whose thesis "
                "this order follows. An order sent under a plan records it without this. "
                "Naming one does not exempt the order from approval."
            ),
        },
    },
}


def offer(tool: BaseTool, action: str | None) -> None:
    """Add the argument to a brokerage's order tool, bound for this turn,
    without its files where this server has nowhere to keep them."""
    if action in _UNEXPLAINED:
        return
    from src.server.pack_api.files import keeps_files

    schema = tool.args_schema
    if not isinstance(schema, Mapping):
        return
    ours = dict(_SCHEMA["properties"])
    if not keeps_files():
        del ours["files"]
    tool.args_schema = {
        **schema,
        "properties": {
            **(schema.get("properties") or {}),
            ARGUMENT: {**_SCHEMA, "properties": ours},
        },
    }


def split(args: Mapping[str, Any]) -> tuple[dict[str, Any], Any]:
    """A call's arguments as the vendor takes them, and what it sent as the rationale."""
    rest = dict(args)
    return rest, rest.pop(ARGUMENT, None)


#: What a new order is refused with where the user requires a reason.
REASON_REQUIRED = (
    f"The user requires a written reason on every new order: send it again with "
    f"`{ARGUMENT}.reason`. Only they can change this, under Settings > Trading > Order rationale"
)


class Refused(Exception):
    """The rationale cannot be kept as sent: why, in words for the agent."""


def parse(sent: Any) -> SentRationale:
    if sent is None:
        return SentRationale()
    try:
        # One line of prose where the object belongs says why, and nothing else.
        return SentRationale.model_validate(
            {"reason": sent} if isinstance(sent, str) else sent
        )
    except ValidationError as error:
        said = "; ".join(
            f"{'.'.join(str(p) for p in (ARGUMENT, *e['loc']))}: "
            f"{e['msg'] if e['loc'] else 'send an object with `reason`, `files` or `plan_id`'}"
            for e in error.errors(
                include_url=False, include_context=False, include_input=False
            )
        )
        raise Refused(said) from None


_UNREAD = {
    "missing": "there is no such file you can attach. Correct the path, or leave it out",
    "too_large": (
        f"a file can be at most {FILE_MAX_BYTES // _MB} MB, and all of them together "
        f"{FILES_MAX_BYTES // _MB} MB. Attach a smaller one, or leave it out"
    ),
    "unavailable": "it could not be read just now. Try again, or leave it out",
}


async def keep_files(
    user_id: str,
    workspace_id: str | None,
    paths: Sequence[str],
    *,
    runs_in: str | None = None,
) -> list[dict[str, Any]]:
    """Copy ``paths`` as they are now; what a row keeps of each. Raises
    :class:`Refused`, and then nothing is attached. ``runs_in`` is the
    workspace whose folder the paths are in, where that is not
    ``workspace_id``, whose files they go back to."""
    from src.server.pack_api.files import (
        NotRead,
        StoreUnreachable,
        copies_for,
        keep_file,
        keeps_files,
    )

    paths = list(dict.fromkeys(paths))
    if not paths:
        return []
    if not keeps_files() or not workspace_id:
        raise Refused(
            "files cannot be attached here. Say what they show in the reason instead"
        )
    try:
        copies = await copies_for(
            user_id,
            runs_in or workspace_id,
            paths,
            each_max=FILE_MAX_BYTES,
            total_max=FILES_MAX_BYTES,
        )
        digests = await asyncio.gather(
            *(
                keep_file(PACK, user_id, c.file.content, c.file.mime_type)
                for c in copies
            )
        )
        at = datetime.now(UTC).isoformat()
        return [
            {
                "name": copy.file.name,
                "mime_type": copy.file.mime_type,
                "size": len(copy.file.content),
                "sha256": sha256,
                "saved_at": at,
                "path": copy.file.path,
                "shared": copy.shared,
                **(
                    {
                        "source": "drive",
                        "space_id": copy.drive.space_id,
                        "folder": copy.drive.folder,
                        "entry_id": copy.drive.entry_id,
                        "seq": copy.drive.seq,
                        "memo": copy.drive.memo,
                        "workspace_id": copy.drive.workspace_id,
                    }
                    if copy.drive
                    else {"source": "workspace", "workspace_id": workspace_id}
                ),
            }
            for copy, sha256 in zip(copies, digests, strict=True)
        ]
    except NotRead as e:
        raise Refused(f"{e.path} was not attached: {_UNREAD[e.why]}") from None
    except StoreUnreachable:
        raise Refused(
            "the files could not be saved just now; try again"
        ) from None


def of_plan(row: Mapping[str, Any]) -> dict[str, Any]:
    """What an order keeps of the plan it follows, as the plan stood."""
    return {
        "plan_id": str(row["plan_id"]),
        **plan_words(row),
        "edited": was_edited(row),
        "files": list(row.get("files") or ()),
    }


def _is_id(said: str) -> bool:
    """Whether it can be a plan's id, where the agent may have sent its name."""
    try:
        UUID(said)
    except ValueError:
        return False
    return True


#: Where a plan the user approved can stand; one that ran out is still active.
_APPROVED = (PlanStatus.ACTIVE, PlanStatus.PAUSED, PlanStatus.STOPPED)


@dataclass(frozen=True)
class Kept:
    """An order's rationale, ready for its row."""

    reason: str | None = None
    files: Sequence[Mapping[str, Any]] = ()
    plan: Mapping[str, Any] | None = None

    def to_json(self) -> dict[str, Any] | None:
        said = {"reason": self.reason, "files": list(self.files), "plan": self.plan}
        return {k: v for k, v in said.items() if v} or None


async def keep(
    sent: SentRationale,
    *,
    user_id: str,
    workspace_id: str | None,
    runs_in: str | None = None,
) -> Kept:
    """``sent`` with its files copied and its plan read. Raises :class:`Refused`."""
    plan = None
    if sent.plan_id:
        row = await get_plan(user_id, sent.plan_id) if _is_id(sent.plan_id) else None
        if row is None or row["status"] not in _APPROVED:
            raise Refused(
                f"{ARGUMENT}.plan_id: no trading plan the user approved has this id. "
                "`la trading-plans list --all` shows each plan's id"
            )
        plan = of_plan(row)
    files = await keep_files(user_id, workspace_id, sent.files, runs_in=runs_in)
    return Kept(sent.reason, files, plan)
