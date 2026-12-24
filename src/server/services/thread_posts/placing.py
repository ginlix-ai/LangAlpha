"""A group chat's files in its shared workspace's folder.

A file sent in a group chat, by a member or a bot, is the group's: the
server puts it in the workspace's folder as an upload there would land, at
the folder's root and never over a file already there. The post keeps the
bytes as they were sent, so the message opens with the computer off and
whatever becomes of the copy in the folder.

``thread_post_files.workspace_path`` is where a file was put, and null is
the whole record of one still owed. The request that posts it starts the
work (:func:`place_soon`), and every worker's sweep takes what is left: a
worker that died, a computer that did not answer, and the files sent while
the workspace was off, which wait for it to run and never start it. A
file the folder refuses for good, or past its tries, waits for a member's
Save (``files.save``). It is
done as the workspace's holder, not the sender: the file was the group's
once sent, so a member who has left since does not take it back.
"""

from __future__ import annotations

import asyncio
import logging
import posixpath
import shlex
import uuid
from collections.abc import Mapping
from datetime import timedelta
from typing import Any, Optional

import anyio
from fastapi import HTTPException

from src.server.agent_files.routes import route_for
from src.server.database import thread_post_files as files_db
from src.server.models.thread_post import ThreadPost
from src.server.models.workspace import served_from_mirror
from src.server.ports.thread_lifecycle_feed import build_lifecycle_event, publish_user_event
from src.server.services.artifacts.following import keep_updated_after_change
from src.server.services.background_starts import schedule_start
from src.server.services.persistence.transfer import held_bytes_budget
from src.server.services.served_paths import is_always_hidden_path
from src.server.services.sweep_loop import JitteredSweeper
from src.server.services.thread_posts.stored_files import read_whole
from src.server.services.workspace_files import (
    acquire_sandbox_to_change,
    not_running_for_upload,
    owner_work_dir,
    reached_workspace_on_computer,
    record_fs_bytes,
    to_client_path,
)
from src.utils.error_text import single_line

logger = logging.getLogger(__name__)

# One placing ends well inside its claim, so two workers never write one file.
_LEASE = timedelta(minutes=5)
_PLACE_TIMEOUT_S = 240.0
_RETRY_STEP = timedelta(seconds=30)
_RETRY_MAX = timedelta(hours=1)
_SWEEP_LIMIT = 10
#: Refusals no later try changes: the file stays for a member's Save.
_FINAL = frozenset({"name_not_allowed", "name_taken", "file_not_found"})

#: How many numbered names a save tries before it gives up.
_SAVE_TRIES = 100


def _save_script(temp: str, folder: str, name: str) -> str:
    """Moves ``temp`` to ``name`` in ``folder``, or the first ``name (2)``
    spelling free, never over a file: ``set -C`` makes the shell's ``>``
    refuse one that exists, in the one open that creates it. A file there
    with the very same bytes is taken as it: the same file sent twice, or a
    try whose end was never recorded. Prints the name taken; exits 4 with
    every name tried taken, 5 when the folder took no new file or not all
    its bytes, leaving nothing of them."""
    stem, ext = posixpath.splitext(name)
    if not stem:
        stem, ext = name, ""
    q = shlex.quote
    return (
        f"cd {q(folder)} || exit 3; set -C; i=1; "
        f"while [ $i -le {_SAVE_TRIES} ]; do "
        f'if [ $i -eq 1 ]; then f={q(name)}; else f={q(stem)}" ($i)"{q(ext)}; fi; '
        f'if [ -f "$f" ] && [ ! -L "$f" ] && cmp -s {q(temp)} "$f" 2>/dev/null; then '
        f'rm -f {q(temp)}; printf %s "$f"; exit 0; fi; '
        f'if [ ! -e "$f" ] && [ ! -L "$f" ] && ( : > "$f" ) 2>/dev/null; then '
        f'if cat {q(temp)} >| "$f"; then rm -f {q(temp)}; printf %s "$f"; exit 0; fi; '
        f'rm -f "$f" {q(temp)}; exit 5; fi; '
        # A free name that cannot be made is the folder's trouble, not a name taken.
        f'if [ ! -e "$f" ] && [ ! -L "$f" ]; then rm -f {q(temp)}; exit 5; fi; '
        f'i=$((i+1)); done; '
        f"rm -f {q(temp)}; exit 4"
    )


def _save_name(name: str) -> str:
    """The file's name as a file in the folder takes it: one part, no
    leading dot, which would hide it."""
    base = posixpath.basename(name.replace("\\", "/")).replace("\x00", "").strip()
    base = base.lstrip(".") or "file"
    return base[:200]


async def put_in_folder(workspace_id: str, user_id: str, row: Mapping[str, Any]) -> str:
    """Write a post's file into the workspace's folder as ``user_id``, who
    reaches it, under its own name or the first numbered one free, and
    record it; the path it took. 409 with the upload's own refusal while
    the computer is not running."""
    workspace, _ = await reached_workspace_on_computer(workspace_id, user_id)
    if served_from_mirror(workspace.get("status")):
        raise not_running_for_upload(workspace)
    name = _save_name(str(row["name"]))
    if is_always_hidden_path(name) or route_for(name) is not None:
        raise HTTPException(
            status_code=409,
            detail={
                "type": "name_not_allowed",
                "message": "A file of that name cannot be saved here. Download it instead.",
            },
        )
    async with held_bytes_budget().hold(int(row["size"])):
        content = await read_whole(row)
        async with acquire_sandbox_to_change(workspace_id, user_id, "upload") as (sandbox, held):
            work_dir = owner_work_dir(held)
            # One part of a name in the folder itself; the script writes no
            # name that exists, a symlink out of the folder included.
            folder = work_dir.rstrip("/")
            temp = posixpath.join(folder, f".{uuid.uuid4().hex}.saving")
            if not await sandbox.aupload_file_bytes(temp, content):
                raise HTTPException(status_code=500, detail="Saving the file failed")
            result = await sandbox.execute_bash_command(
                _save_script(temp, folder, name), timeout=60
            )
            taken = (result.get("stdout") or "").strip() if result.get("success") else ""
            if not taken and result.get("exit_code") != 4:
                raise HTTPException(status_code=500, detail="Saving the file failed")
            if not taken:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "type": "name_taken",
                        "message": "Files of that name fill the folder already. Rename one and "
                        "save again.",
                    },
                )
            path = to_client_path(sandbox, posixpath.join(folder, taken), work_dir)
    await files_db.set_placed(str(row["file_id"]), path)
    record_fs_bytes("upload", len(content))
    keep_updated_after_change(workspace_id=workspace_id, user_id=user_id)
    return path


async def announce(
    *,
    thread_id: str,
    workspace_id: str,
    org_id: Optional[str],
    post_id: str,
    parent_id: Optional[str],
    file_id: str,
    path: str,
) -> None:
    """Tell whoever reaches the chat where the file is now
    (``thread_post_file``), so an open chat and file list show it."""
    event = build_lifecycle_event(
        type="thread_post_file", thread_id=thread_id, workspace_id=workspace_id
    )
    event |= {
        "group_chat": True,
        "post_id": post_id,
        "parent_id": parent_id,
        "file_id": file_id,
        "workspace_path": path,
    }
    await publish_user_event(None, event, shared_org=org_id)


def _final(e: Exception) -> bool:
    return (
        isinstance(e, HTTPException)
        and isinstance(e.detail, dict)
        and e.detail.get("type") in _FINAL
    )


async def _place(row: Mapping[str, Any]) -> None:
    """One claimed file: placed, or given back to be tried again later, a
    little longer each time, and never again after a refusal no try
    changes or its last try (``files_db.PLACE_ATTEMPTS_MAX``)."""
    file_id = str(row["file_id"])
    try:
        async with asyncio.timeout(_PLACE_TIMEOUT_S):
            path = await put_in_folder(str(row["workspace_id"]), str(row["holder_id"]), row)
    except asyncio.CancelledError:
        with anyio.CancelScope(shield=True):
            await files_db.retry_unplaced(file_id, timedelta(0), refund=True)
        raise
    except Exception as e:
        tried = int(row["place_attempts"])
        why = e.detail if isinstance(e, HTTPException) else single_line(str(e))
        logger.warning(
            "[thread_posts] file=%s not put in workspace=%s (try %d): %s: %s",
            file_id, row["workspace_id"], tried, type(e).__name__, why,
        )
        if _final(e) or tried >= files_db.PLACE_ATTEMPTS_MAX:
            await files_db.retry_unplaced(file_id, None)
        else:
            await files_db.retry_unplaced(
                file_id, min(_RETRY_STEP * 2 ** min(tried - 1, 10), _RETRY_MAX)
            )
        return
    await announce(
        thread_id=str(row["thread_id"]),
        workspace_id=str(row["workspace_id"]),
        org_id=row["org_id"],
        post_id=str(row["post_id"]),
        parent_id=row["parent_id"],
        file_id=file_id,
        path=path,
    )


async def place_post(post_id: Optional[str] = None) -> None:
    """Put the files owed in their folders, those of one post with
    ``post_id``, one at a time and each claimed as its turn comes, so a
    slow one holds no claim on the next."""
    for _ in range(_SWEEP_LIMIT):
        row = await files_db.claim_unplaced(_LEASE, post_id=post_id)
        if row is None:
            return
        await _place(row)


def place_soon(post: ThreadPost) -> None:
    """Start putting a new post's files in the folder, behind the request."""
    if any(f.workspace_path is None for f in post.files):
        schedule_start(f"thread-post-files:{post.post_id}", lambda: place_post(post.post_id))


class PostFilePlacer(JitteredSweeper):
    name = "PostFilePlacer"
    interval = 30.0

    async def sweep_once(self) -> None:
        await place_post()
