"""What the agent's catalog tools need from the server: who may write what
this turn, a skill folder read off the computer, and the person's OK.

A computer's token reads the catalog and writes none of it, since any code
on the computer holds that token. The writes are tools the server runs for
the turn's own user, bound only where that user holds the right somewhere
(``reach``); each call still checks the item, as the routes do.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from fastapi import HTTPException
from langgraph.types import interrupt

from harness.agent.wire import read_decision
from src.server.database import org_catalog as db
from src.server.services.org_catalog import diff, publish, rights
from src.server.services.org_catalog.archive import version_archive
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.org_catalog.rights import Viewer
from src.server.services.user_skills.limits import (
    MAX_SKILL_ARCHIVE_BYTES,
    MAX_SKILL_FILES,
    MAX_SKILL_SINGLE_FILE_BYTES,
    MAX_SKILL_UNCOMPRESSED_BYTES,
)
from src.server.services.user_skills.reconcile import SkillSyncError, download_folder
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)

#: How long a write waits for the person's answer before its approval is
#: forgotten; a later yes then asks the agent to call again.
APPROVAL_TTL_S = 24 * 3600
#: The interrupt's kind: a tool call stopped for the person's OK, drawn as
#: the thread's tool approval card.
CHANGE_KIND = "catalog_change"
_REACH_TIMEOUT_S = 3.0


@dataclass(frozen=True)
class CatalogReach:
    """Which of the catalog's tool groups a turn's user gets. ``author``:
    they maintain an item, may start one, or admin the organization.
    ``deploy``: they admin the organization or a team."""

    author: bool
    deploy: bool


async def reach(user_id: str | None) -> CatalogReach | None:
    """The turn's catalog tool groups, or None for no catalog tools: not in
    an organization with the catalog on, or rights that could not be read in
    time (a turn does not wait on them)."""
    if not user_id:
        return None
    try:
        return await asyncio.wait_for(_reach(user_id), _REACH_TIMEOUT_S)
    except (CatalogRefusal, HTTPException):
        return None
    except Exception:
        logger.warning("Reading catalog rights for a turn failed; no catalog tools", exc_info=True)
        return None


async def _reach(user_id: str) -> CatalogReach | None:
    viewer = await rights.viewer_for(user_id)
    author = viewer.admin or viewer.can_create
    if not author:
        author = bool(await db.maintained(user_id, viewer.org_id))
    if not (author or viewer.deployer):
        return None
    return CatalogReach(author=author, deploy=viewer.deployer)


async def item_named(viewer: Viewer, name: str) -> dict[str, Any]:
    """The item of that name as the viewer stands with it (``maintainer``)."""
    name = name.strip()
    item = await db.get_item_by_name(
        viewer.org_id, name, user_id=viewer.user_id, team_ids=viewer.team_ids, admin=viewer.admin
    )
    if item is None or not rights.may_see(viewer, item):
        raise CatalogRefusal(404, "not_found", f"The catalog has no skill named {name}.")
    return item


# --- the folder on the computer ---------------------------------------------------


class FolderError(Exception):
    """The folder could not be read as a skill; the message says why.
    ``transient`` when the computer did not answer, which a retry can mend."""

    def __init__(self, message: str, *, transient: bool = False) -> None:
        super().__init__(message)
        self.transient = transient


def _unread(path: str) -> FolderError:
    return FolderError(f"Could not read {path} off the computer just now; try again.", transient=True)


def _folder_refusal(path: str, exc: SkillSyncError) -> FolderError:
    what = str(exc).partition(": ")[2]
    match exc.code:
        case "missing":
            return FolderError(f"There is no folder at {path}.")
        case "unsyncable":
            return FolderError(
                f"{path} can't be published as it is ({what}): only plain files are, never "
                "a link. Put a copy of what the link points to in its place."
            )
        case "unreadable":
            return FolderError(
                f"{what.partition(': ')[2]} in {path} can't be read by this computer's user. "
                "Fix its permissions and publish again."
            )
        case "too_many_files":
            return FolderError(f"{path} holds more than {MAX_SKILL_FILES} files.")
        case "tree_too_large":
            return FolderError(f"{path} holds more than {MAX_SKILL_UNCOMPRESSED_BYTES // 2**20} MB.")
        case "file_too_large":
            return FolderError(f"{what} in {path} is over {MAX_SKILL_SINGLE_FILE_BYTES // 2**20} MB.")
    return _unread(path)


async def pull_folder(sandbox: Any, path: str) -> publish.Content:
    """The skill folder at ``path`` on the turn's computer (``sandbox``, the
    turn's file backend), zipped there and checked as a person's upload is:
    hidden files and ``node_modules`` are left out, and a link anywhere in
    it refuses the folder, so nothing outside it is published."""
    path = path.strip()
    if not sandbox.validate_path(path):
        raise FolderError(f"{path} is outside the folders you can reach.")
    try:
        raw = await download_folder(sandbox.sandbox, sandbox.normalize_path(path))
    except SkillSyncError as exc:
        raise _folder_refusal(path, exc) from exc
    except Exception as exc:
        logger.warning("Reading a skill folder for the catalog failed", exc_info=True)
        raise _unread(path) from exc
    if len(raw) > MAX_SKILL_ARCHIVE_BYTES:
        raise FolderError(f"{path} is over {MAX_SKILL_ARCHIVE_BYTES // 2**20} MB zipped.")
    return await publish.from_archive(raw)


# --- what a change does ---------------------------------------------------------


async def _files(item: Mapping[str, Any] | None, version: int | None) -> dict[str, bytes]:
    if item is None or version is None:
        return {}
    return await diff.archive_files(await version_archive(item["item_id"], version))


async def publish_changes(archive: bytes, item: Mapping[str, Any] | None) -> diff.ChangedPaths:
    """The files ``archive`` adds, changes and removes against the item's
    live version (every file is added for a new item or one with nothing
    live)."""
    old, new = await asyncio.gather(
        _files(item, item and item["live_version"]), diff.archive_files(archive)
    )
    return diff.changed_paths(old, new)


async def version_changes(item: Mapping[str, Any], version: int) -> diff.ChangedPaths:
    """What making ``version`` live adds, changes and removes."""
    old, new = await asyncio.gather(
        _files(item, item["live_version"]), _files(item, version)
    )
    return diff.changed_paths(old, new)


# --- the person's OK ----------------------------------------------------------------

#: ``declined``: the person said no. ``changed``: they said yes, but what the
#: card showed no longer holds. ``unrecorded``: what was shown could not be
#: held, so a yes cannot be checked against it.
Outcome = Literal["approved", "declined", "changed", "unrecorded"]


@dataclass(frozen=True)
class Answer:
    outcome: Outcome
    #: What the person wrote with a rejection, empty for none.
    feedback: str = ""


def _hold_key(thread_id: str, tool_call_id: str) -> str:
    # A provider may number a turn's calls afresh, so a call id alone can
    # name a call of another thread.
    return f"org_catalog:asked:{thread_id}:{tool_call_id}"


def _fingerprint(shown: Mapping[str, Any], pin: str) -> str:
    text = json.dumps(dict(shown), sort_keys=True, default=str) + "\0" + pin
    return hashlib.sha256(text.encode()).hexdigest()


async def confirm(
    tool_name: str,
    *,
    thread_id: str,
    tool_call_id: str,
    shown: Mapping[str, Any],
    pin: str = "",
) -> Answer:
    """Stop the turn on the thread's approval card for this call, showing
    ``shown``, and return the person's answer once they give it.

    The call runs again from its start when the turn resumes, so the state
    it then reads may not be what the card showed. The first run holds a
    fingerprint of ``shown`` and ``pin`` (what the card stands for beyond its
    text, such as a folder's content) until the answer comes; the resumed
    run's yes counts only when its own fingerprint matches. Nothing is asked
    when the hold cannot be written."""
    key = _hold_key(thread_id, tool_call_id)
    mark = _fingerprint(shown, pin)
    client = get_cache_client().client
    if client is None:
        return Answer("unrecorded")
    try:
        first = bool(await client.set(key, mark, ex=APPROVAL_TTL_S, nx=True))
        held = mark if first else await client.get(key)
    except Exception:
        logger.warning("Holding a catalog approval failed", exc_info=True)
        return Answer("unrecorded")
    decision = read_decision(
        interrupt(
            {
                "kind": CHANGE_KIND,
                "action_requests": [
                    {"name": tool_name, "args": dict(shown), "tool_call_id": tool_call_id}
                ],
            }
        )
    )
    # Only a resumed run gets here: the first one stopped at the interrupt.
    try:
        await client.delete(key)
    except Exception:
        logger.debug("Dropping a catalog approval's hold failed", exc_info=True)
    if not decision.approved:
        return Answer("declined", decision.feedback)
    if first or held is None:
        # The first run's hold was gone (expired), so nothing says what the
        # person approved.
        return Answer("unrecorded")
    if isinstance(held, bytes):
        held = held.decode()
    return Answer("approved" if held == mark else "changed")


# --- refusals as the model reads them -------------------------------------------------


def refusal_text(exc: CatalogRefusal) -> str:
    """A refusal from the catalog: an outage reads as one to retry; a rule's
    refusal with what the model can act on, never an internal id."""
    if exc.status >= 500:
        return "The catalog could not be reached just now, and nothing changed; try again."
    if exc.plain and exc.status == 404:
        return "Refused: not found, or not something you can see in the catalog."
    said = [exc.message.rstrip(".") + "."]
    if exc.kind == "invalid_skill":
        said = [f"not a valid skill: {said[0]}"]
    if names := exc.extra.get("maintainers"):
        said.append(f"Its maintainers: {', '.join(names)}.")
    if (last := exc.extra.get("last_version")) is not None:
        said.append(f"The latest version is v{last}.")
    return "Refused: " + " ".join(said)


def account_refusal_text(exc: HTTPException) -> str:
    """A refusal from the account a write is checked against."""
    if exc.status_code >= 500:
        return "Your account could not be read just now, and nothing changed; try again."
    detail = exc.detail.get("message") if isinstance(exc.detail, dict) else exc.detail
    return f"Refused: {detail}"
