"""The versions nobody asks for: a record that follows its files (a Dashboard
kept for its owner, a shared link kept updated) cut again after a turn in its
workspace or a change outside one. A change in the Drive starts its own pass
(``drive_links.follow_change``) over the same cut and the same claim.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta

from src.server.database import artifacts as artifacts_db
from src.server.database.artifacts import Artifact, FileReplaced, SharingChanged
from src.server.database.artifacts.versions import LeftOutChanged, ReadBasis, VersionMoved
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.services.artifacts import dashboards
from src.server.services.artifacts.events import publish_artifact_change
from src.server.services.artifacts.reader import ReadMode
from src.server.services.artifacts.snapshot import (
    Listed,
    SnapshotRefused,
    SnapshotUnavailable,
    Walked,
    announce,
    capture,
    frozen_list,
    store_blobs,
)

logger = logging.getLogger(__name__)


async def keep_updated_after_turn(*, workspace_id: str, user_id: str) -> None:
    """Cut a version of each artifact in the workspace that follows turns
    (``Artifact.follows_turns``) whose files changed. Never raises.

    Reads only a session this worker holds: a stored copy can lag the
    computer, and a version cut from it could undo the one before. No warm
    session means no check this turn; the next turn's end looks again.

    ``user_id`` is whoever's turn or change it follows. The records, their
    blobs and versions are the workspace owner's, which in a shared workspace
    is its holder, not the member who acted, so the pass works as the owner.
    """
    try:
        kept = await artifacts_db.list_kept_updated(workspace_id)
        if not kept:
            return
        workspace = await db_get_workspace(workspace_id)
        if not workspace or not workspace.get("user_id"):
            return
        owner_id = str(workspace["user_id"])
        kept = await _release_unlisted(kept, workspace_id=workspace_id, user_id=owner_id)
        if not kept or workspace.get("status") != "running":
            return
        for artifact in kept:
            await keep_one(artifact, owner_id)
    except Exception:
        logger.warning(
            "Keeping artifacts updated in workspace %s failed",
            workspace_id,
            exc_info=True,
        )


#: How long a keep, and the owner's last write to their preferences, is left
#: alone before a record kept off the Dashboard list is let go: far past the
#: moment between a pin's keep and its listing, and the removal's undo window.
KEPT_RELEASE_GRACE = timedelta(minutes=10)


async def _release_unlisted(
    kept: list[Artifact], *, workspace_id: str, user_id: str
) -> list[Artifact]:
    """Let go of the records kept for a Dashboard the owner no longer lists,
    here, where keeping them costs a read and a version: the web's release
    after a removal is lost with a tab closed inside its undo window or a
    request that failed. A list that cannot be read lets go of nothing.
    Returns the records that still follow turns."""
    cutoff = datetime.now(UTC) - KEPT_RELEASE_GRACE
    if not any(a.kept_at is not None and a.kept_at < cutoff for a in kept):
        return kept
    listed = await dashboards.listed_pages(user_id)
    if listed is None:
        return kept
    if all(a.artifact_id in listed for a in kept if a.kept):
        return kept
    released = await artifacts_db.release_unlisted(
        user_id=user_id,
        workspace_id=workspace_id,
        listed=listed,
        grace=KEPT_RELEASE_GRACE,
    )
    if not released:
        return kept
    now = {a.artifact_id: a for a in released}
    for artifact in released:
        logger.info(
            "Artifact %s no longer kept: not on its owner's Dashboard list",
            artifact.artifact_id,
        )
        await publish_artifact_change(user_id, artifact)
    after = (now.get(a.artifact_id, a) for a in kept)
    return [a for a in after if a.follows_turns]


#: A burst of saves (an editor autosaving) waits this long and is read once.
_CHANGE_SETTLE_S = 5.0


def _change_pass_key(workspace_id: str) -> str:
    return f"artifacts:keep-pass:{workspace_id}"


def keep_updated_after_change(*, workspace_id: str, user_id: str) -> None:
    """Run the turn's-end pass after the owner changed the workspace's files
    outside a turn (the file panel's write, upload, delete), in the background,
    so a Dashboard follows an edit now rather than at the next turn's end."""
    from src.server.services.runs.coordinator import spawn_protected

    spawn_protected(
        _after_change(workspace_id, user_id),
        f"artifacts-keep-updated-change-{workspace_id}",
    )


async def _after_change(workspace_id: str, user_id: str) -> None:
    try:
        if not await artifacts_db.list_kept_updated(workspace_id):
            return
        if not await claim_change_pass(workspace_id):
            return
    except Exception:
        logger.warning(
            "Scheduling a keep-updated pass in workspace %s failed",
            workspace_id,
            exc_info=True,
        )
        return
    await settle_change_pass()
    await keep_updated_after_turn(workspace_id=workspace_id, user_id=user_id)


async def settle_change_pass() -> None:
    """Wait past the claim's expiry, so a save landing once this pass may
    already be reading claims a pass of its own."""
    await asyncio.sleep(_CHANGE_SETTLE_S + 0.1)


async def claim_change_pass(workspace_id: str) -> bool:
    """Whether this change starts a pass: the first in the window of the
    workspace or Drive space ``workspace_id`` names, on any worker, claims it,
    and the others' changes are read by that pass, which reads after the
    window ends. The pass runs on the worker that took
    the first change, which holds the warm session the read needs. Without
    Redis every change runs its own pass, which costs reads, never a wrong
    version: each cut is checked under the record's row lock."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        return True
    try:
        return bool(
            await cache.client.set(
                _change_pass_key(workspace_id),
                1,
                nx=True,
                px=int(_CHANGE_SETTLE_S * 1000),
            )
        )
    except Exception:
        logger.debug("Claiming a keep-updated pass failed", exc_info=True)
        return True


async def keep_one(artifact: Artifact, user_id: str) -> None:
    """Refresh one record that follows its files, ``user_id``'s. Never raises,
    so one that cannot be read keeps no other from being."""
    try:
        try:
            await _cut_after_turn(artifact, user_id)
        except VersionMoved:
            # The version that landed during the read may hold files read before
            # these (another turn's end that began earlier and finished first), so
            # it is looked at once more, on the record as it now stands.
            fresh = await (
                artifacts_db.find_drive_link(artifact_id=artifact.artifact_id)
                if artifact.space_id is not None
                else artifacts_db.get_artifact(artifact.artifact_id, user_id=user_id)
            )
            if fresh and fresh.follows_turns:
                await _cut_after_turn(fresh, user_id)
    except VersionMoved:
        logger.info("Not refreshing artifact %s: VersionMoved", artifact.artifact_id)
    except Exception:
        logger.warning("Refreshing artifact %s failed", artifact.artifact_id, exc_info=True)


async def _cut_after_turn(artifact: Artifact, user_id: str) -> None:
    """One read and cut. ``VersionMoved`` is the caller's to act on."""
    # A kept record is walked again, since the owner's Dashboard follows the
    # newest copy: a data file the page starts reading joins the next version
    # without a review, and visitors follow only a version of the list they
    # were given (``visitors_follow_turn``). A shared one not kept keeps to
    # its list.
    walk = artifact.kept
    carried = reviewed = None
    if artifact.space_id is not None:
        carried = await artifacts_db.carried_now(artifact.artifact_id, artifact.shared_seq)
        reviewed = frozenset(carried)
    try:
        snapshot = await capture(
            artifact,
            user_id=user_id,
            mode=ReadMode.WARM_ONLY,
            # A listed file gone, maybe only while a rebuild runs, refuses the
            # read: a version without it would stay without it, since the list
            # never widens on its own. The link keeps its last version until
            # the file is back or the owner's Update.
            source=Walked() if walk else Listed(frozen_list(artifact), whole=True, entry_ids=reviewed),
        )
    except (SnapshotRefused, SnapshotUnavailable) as e:
        logger.info("Not refreshing artifact %s: %s", artifact.artifact_id, e)
        if carried and isinstance(e, SnapshotRefused):
            # The same files are refused the same way every time.
            await artifacts_db.looked_at(artifact, carried)
        return
    left_out = [e.path for e in snapshot.left_out]
    # A file the last version held that the page still names and is not there,
    # maybe only while a rebuild runs or a failed turn left it half written:
    # the walk drops it without a word, and the Dashboard would show the page
    # without it. A file the page stopped naming may go.
    if walk and snapshot.absent & set(
        await artifacts_db.get_held_files(artifact.artifact_id, artifact.latest_seq)
    ):
        logger.info(
            "Not refreshing artifact %s: a file its last version held is gone",
            artifact.artifact_id,
        )
        return
    # A share or unshare, or a file left out during the read, changes what
    # these bytes may give visitors; the next turn's end looks again.
    try:
        await store_blobs(user_id, snapshot)
        result = await artifacts_db.turn_version(
            user_id=user_id,
            artifact_id=artifact.artifact_id,
            read=ReadBasis.of(artifact),
            files=snapshot.files,
            title=snapshot.title,
            left_out=left_out,
            secrets_of=snapshot.secrets_of,
        )
    except (SnapshotUnavailable, FileReplaced, LeftOutChanged, SharingChanged) as e:
        logger.info(
            "Not refreshing artifact %s: %s",
            artifact.artifact_id,
            type(e).__name__,
        )
        return
    await announce(user_id, snapshot, result)
