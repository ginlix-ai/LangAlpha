"""A call's files on the computer its bot's turn runs on.

A call that carries files (``report_back.mention``) has its turn place them
at its start as a chat turn's attachments, by one plan (:func:`plan`): each
file at a path stable by file (:func:`carried_path`), recorded once copied
(``bot_file_copies``, :func:`record_copied`), so a later call names it there
and sends nothing twice, and a file the bot posted itself named at the path
it posted it from. ``la groups get`` (``thread_posts.bot_reads``) writes a
file it downloads at the same path.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Optional

from src.server.database import thread_post_files as files_db
from src.server.models.chat_attachment import StoredSource, TurnAttachment, TurnAttachments
from src.server.utils.multimodal_context import upload_rel_path

logger = logging.getLogger(__name__)

#: The most files one call brings, and the most bytes it copies of those
#: that are not its own post's.
CARRIED_MAX = 10
CARRIED_EXTRA_BYTES = 50 * 1024 * 1024

#: The mark on a file the bot posted itself, named at the path it came
#: from: the bot may have changed or removed it since (draft wording, which
#: the user approves).
CARRIED_OWN = "you posted it from there; it may have changed since"


@dataclass(frozen=True)
class Carried:
    """Files sorted by :func:`plan`: to copy onto the bot's computer now,
    copied there before, posted by the bot itself, and past the limits."""

    place: list[dict[str, Any]] = field(default_factory=list)
    there: list[dict[str, Any]] = field(default_factory=list)
    own: list[dict[str, Any]] = field(default_factory=list)
    named: list[dict[str, Any]] = field(default_factory=list)


def carried_path(row: Mapping[str, Any]) -> str:
    """Where a post's file is copied onto a bot's computer: the same for
    every call, so a later one finds it there."""
    return upload_rel_path(
        str(row["name"]), str(row["mime_type"]), unique_id=str(row["file_id"]).replace("-", "")[:12]
    )


def plan(rows: Sequence[Mapping[str, Any]], workspace_id: Optional[str]) -> Carried:
    """A call's files (``carried_files``) sorted for a turn in
    ``workspace_id``: one the bot posted is named at its own path, one
    copied there before at that copy's, and the rest copied, in order, while
    :data:`CARRIED_MAX` and, for those not the call's own
    (``carried_from``), :data:`CARRIED_EXTRA_BYTES` allow."""
    out = Carried()
    count = extra = 0
    for row in rows:
        row = dict(row)
        if row.get("bots_own") and row.get("source_path"):
            out.own.append(row)
            continue
        there = row.get("copied_path") and row.get("copied_workspace") == workspace_id
        if count >= CARRIED_MAX:
            out.named.append(row)
            continue
        if not there and row.get("carried_from") != "own":
            if extra + int(row["size"]) > CARRIED_EXTRA_BYTES:
                out.named.append(row)
                continue
            extra += int(row["size"])
        count += 1
        (out.there if there else out.place).append(row)
    return out


def post_file(row: Mapping[str, Any], *, attached_by: Optional[str] = None) -> TurnAttachment:
    """A post's file as a turn's attachment saved at its :func:`carried_path`,
    ``attached_by`` naming its writer to the model when not the user."""
    from src.server.services.thread_posts.stored_files import read_bytes

    async def load() -> Optional[bytes]:
        return await read_bytes(row)

    return TurnAttachment(
        name=row["name"],
        mime_type=row["mime_type"],
        size=row["size"],
        source=StoredSource(row["file_id"], row["object_key"], load=load, post_id=row["post_id"]),
        save_as=carried_path(row),
        attached_by=attached_by,
    )


async def record_copied(
    attachments: TurnAttachments, bot_id: Optional[str], workspace_id: Optional[str]
) -> None:
    """Record the post files a turn copied where a later call looks for them (``bot_file_copies``). A failure only costs a second copy."""
    if not (bot_id and workspace_id):
        return
    copies = [
        (a.source.attachment_id, a.path)
        for a in attachments.files
        if isinstance(a.source, StoredSource)
        and a.source.post_id
        and a.path
        and a.path == a.save_as
    ]
    if not copies:
        return
    try:
        await files_db.record_copies(str(bot_id), str(workspace_id), copies)
    except Exception:
        logger.warning("[bot_copies] recording copied files failed", exc_info=True)
