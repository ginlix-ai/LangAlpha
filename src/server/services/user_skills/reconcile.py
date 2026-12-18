"""Two-way reconciler between a workspace sandbox and its ``user_skills`` rows.

Git model: the sandbox skill dir is the working copy, the workspace-tier DB row
is the remote, and the ledger entry's ``sync`` block is the tracking ref. Each
side is compared only against its own recorded base (``syncedTreeHash`` for the
tree, ``syncedDbHash`` for the row), so drift is detected without any
cross-environment hash. One pass runs under the workspace's SKILL_SYNC advisory
lock: a single sandbox report, per-name decisions (pull-up, push-down,
import, arbitrate, delete), then one batched apply exec. Every crash window
converges on the next pass — the apply script writes the ledger once at the
end, so a mid-apply death leaves either the old ledger (state re-detected) or
the full new one.

Invariants: content beats deletion (a dirty tree survives its row's deletion
by re-import; a dirty row survives its dir's deletion by re-push); conflicts
resolve sandbox-wins, and where object storage backs the archive the displaced
row content is retained under its own content-addressed key (a deployment
storing archives inline has nowhere to keep it, so the losing side is gone and
the conflict log says so); equal content on both sides heals a stale tracking
ref without data movement.
Deterministic failures (validation, reserved names, transfer bounds) are
recorded as ``lastFailedSync`` keyed on the exact (treeHash, dbHash) state so
they retry only when either side actually changes. A failure whose cause lies
outside that pair -- the per-user caps, a sibling's alias, whether object
storage is configured -- is never suppressed: the fingerprint could not see
the remedy, so suppressing it would wedge the skill permanently.
"""

from __future__ import annotations

import asyncio
import logging
import posixpath
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime, timezone
from hashlib import sha256
from typing import TYPE_CHECKING, Any

from harness.agent.middleware.skills.lock import MANAGED_SOURCE_TYPE
from harness.core.paths import WorkspaceLayout
from harness.core.project_context import ProjectContext, current_project
from harness.core.sandbox import skill_sync

from src.server.ports.workspace_layout import (
    WorkspaceLayoutUnavailable,
    resolve_workspace_layout,
)
from src.server.database.workspace import files_restore_incomplete
from src.server.database.home_workspace import acting_for
from src.server.database.user_skills import (
    SkillSyncLockBusy,
    create_user_skill,
    delete_user_skill_cas,
    get_user_skill_by_id,
    list_user_skills,
    hold_workspace_skill_sync,
    update_user_skill_content_cas,
    workspace_skill_sync_lock,
)
from src.server.services import skill_archive_storage
from src.server.services.features import get_skill_command_overrides
from src.server.services.org_catalog.delivery import catalog_delivery
from src.server.services.user_skills.audience import workspace_skill_exclusions
from src.server.services.user_skills.commands import free_seed
from src.server.services.user_skills.limits import (
    MAX_SKILL_FILES,
    MAX_SKILL_INLINE_BLOB_BYTES,
    MAX_SKILL_SINGLE_FILE_BYTES,
    MAX_SKILL_UNCOMPRESSED_BYTES,
)
from src.server.services.user_skills.materialize import (
    drop_archive_if_unused,
    fetch_skill_archive,
)
from src.server.services.user_skills.validate import (
    SkillNamesUnavailable,
    SkillValidationError,
    ValidatedSkill,
    archive_entries,
    reserved_for_a_command_only,
    reserved_skill_names,
    validate_skill_archive,
)

if TYPE_CHECKING:
    from harness.core.sandbox import Sandbox

logger = logging.getLogger(__name__)

# download_tree failure codes that depend only on the tree's content, so a
# retry without a tree change can never succeed and suppression is safe.
# Stamped by the sandbox script's fail(); carried on SkillSyncError.code.
_DETERMINISTIC_DOWNLOAD = frozenset(
    {"too_many_files", "tree_too_large", "file_too_large", "unsyncable"}
)

# A pass is bounded by the caps it enforces, so overrunning this means the
# sandbox stopped answering rather than that the tree got big. Generous enough
# for a full-cap tree over a slow link; the point is that the advisory lock is
# released instead of pinning the workspace behind a dead sandbox.
RECONCILE_TIMEOUT_SECONDS = 120


@dataclass
class ReconcileStats:
    """One pass's outcome counts, for the summary log line and tests."""

    pulled: int = 0
    pushed: int = 0
    imported: int = 0
    adopted: int = 0
    healed: int = 0
    conflicts: int = 0
    row_deletes: int = 0
    dir_deletes: int = 0
    skipped: int = 0
    failures: int = 0
    drifts: int = 0
    #: Links into the computer's shared tier created/repointed and removed.
    linked: int = 0
    unlinked: int = 0
    #: The link step raised, so the folder may still lack its shared skills.
    link_failed: bool = False
    #: Names an organization's skill takes whose workspace folder could not
    #: be withdrawn, so the folder still serves the workspace's own copy.
    blocked: list[str] = field(default_factory=list)
    #: The pass ran before this folder's restore finished, so it held back
    #: whatever reads the tree; a pass after the restore still has work.
    restore_incomplete: bool = False
    #: Edits a delivery set aside in the computer's shared tier, waiting for
    #: ``kept_edits.adopt_kept_edits``.
    kept_edits: int = 0

    @property
    def changed(self) -> bool:
        return bool(
            self.pulled
            or self.pushed
            or self.imported
            or self.adopted
            or self.healed
            or self.conflicts
            or self.row_deletes
            or self.dir_deletes
            or self.linked
            or self.unlinked
        )


@dataclass(frozen=True)
class SkillSaved:
    """What saving one skill folder on request came to
    (:func:`save_workspace_skill`)."""

    saved: bool
    #: Whether this call wrote the skill; False for a folder already saved as
    #: it stands.
    changed: bool = False
    #: Why it was not saved, worded for whoever asked.
    reason: str | None = None


@dataclass
class _Watch:
    """One skill's path through a pass, for a caller that answers for it."""

    name: str
    rep: dict[str, Any] | None = None
    row: dict[str, Any] | None = None
    #: The account's own skill of this name, which a workspace reaches
    #: through a link rather than a folder.
    user_row: dict[str, Any] | None = None
    restore_incomplete: bool = False
    failure: str | None = None
    apply_failure: str | None = None


class _SyncFailure(Exception):
    """A per-skill step failed; ``suppress`` marks deterministic failures that
    should not retry until either side's content changes."""

    def __init__(self, kind: str, reason: str, *, suppress: bool):
        super().__init__(reason)
        self.kind = kind
        self.reason = reason
        self.suppress = suppress


@dataclass
class _Pass:
    sandbox: "Sandbox"
    user_id: str
    workspace_id: str
    #: Whose rows this pass reads and writes: the workspace itself, or Home
    #: when the folder is Home's stand-in. The ledger and the restore flag stay
    #: on ``workspace_id``, the folder's own id.
    scope_id: str
    report: dict[str, Any]
    ws_rows: dict[str, dict[str, Any]]
    user_rows: dict[str, dict[str, Any]]
    #: This workspace's own skill directory, the only tier the pass writes.
    base: str
    #: A restore of this workspace has not finished, so the tree may still
    #: lack files it will bring back. Its state is not news for the DB until
    #: then: no pull-up, import or deletion reads it.
    restore_incomplete: bool = False
    #: Names an organization catalog skill takes in this workspace: a
    #: workspace row of one is withdrawn from the folder as a disabled row is,
    #: and the shared skill is linked in its place.
    withdrawn: frozenset[str] = frozenset()
    stats: ReconcileStats = field(default_factory=ReconcileStats)
    actions: list[dict[str, Any]] = field(default_factory=list)


async def _resolve_layout(
    sandbox: "Sandbox",
    workspace_id: str,
    project: ProjectContext | None,
) -> WorkspaceLayout:
    """Which folder on the computer this pass materialises.

    The caller's project first, then the turn's bound project when it is this
    workspace, then the workspace row. Bringup paths run outside any turn, so
    the row is not a fallback but the normal answer there.

    Raises ``WorkspaceLayoutUnavailable`` when none of the three can name a
    folder. The pass writes skill directories and prunes the ones it does not
    recognise, so a guess at the computer root would prune every sibling's.
    """
    if project is not None:
        return sandbox.workspace(project)
    bound = current_project()
    if bound is not None and bound.workspace_id == workspace_id:
        return sandbox.workspace(bound)
    return await resolve_workspace_layout(workspace_id, root=sandbox.working_dir)


async def reconcile_workspace_skills(
    sandbox: "Sandbox | None",
    *,
    user_id: str,
    workspace_id: str,
    source: str = "",
    project: ProjectContext | None = None,
) -> ReconcileStats | None:
    """Run one reconcile pass; never raises — callers are turn/bringup paths
    that must not fail on sync trouble. Returns None when the sandbox isn't
    usable or the pass aborted before producing a report.

    ``project`` names the workspace folder to materialise; omitted, it is
    resolved per :func:`_resolve_layout`. Never off the sandbox, which serves
    every workspace on the computer at once.
    """
    if sandbox is None or getattr(sandbox, "runtime", None) is None:
        return None
    try:
        resolved = await _resolve_layout(sandbox, workspace_id, project)
        # Both ids, one lock each: the rows' id serializes against API writers
        # of those rows, the folder's own id against a restore of this folder.
        # Sorted so two passes that share an id never wait on each other in
        # opposite orders; each lock stays try-only.
        scope = acting_for(user_id, workspace_id)
        async with AsyncExitStack() as locks:
            for lock_id in sorted({workspace_id, scope}):
                await locks.enter_async_context(workspace_skill_sync_lock(lock_id))
            # Inside the locks on purpose. wait_for cancels only the inner
            # coroutine, so the lock's finally closes its session on a live,
            # uncancelled task instead of absorbing the cancellation.
            return await asyncio.wait_for(
                _run_pass(sandbox, user_id, workspace_id, source, resolved),
                timeout=RECONCILE_TIMEOUT_SECONDS,
            )
    except TimeoutError:
        logger.warning(
            "[skill_sync] pass timed out after %ss (ws=%s source=%s)",
            RECONCILE_TIMEOUT_SECONDS,
            workspace_id,
            source,
        )
        return None
    except WorkspaceLayoutUnavailable as e:
        # Nothing at all rather than a pass over the wrong directory: this one
        # deletes the skill dirs it does not recognise, and every sibling's
        # looks unrecognised from the computer root.
        logger.warning(
            "[skill_sync] pass skipped, no workspace folder (ws=%s source=%s): %s",
            workspace_id,
            source,
            e,
        )
        return None
    except SkillSyncLockBusy:
        # Another worker is mid-pass on this workspace; it sees the same state.
        logger.debug(
            "[skill_sync] pass skipped, lock held elsewhere (ws=%s source=%s)",
            workspace_id,
            source,
        )
        return None
    except Exception:
        logger.exception(
            "[skill_sync] reconcile pass failed (ws=%s source=%s)",
            workspace_id,
            source,
        )
        return None


async def _run_pass(
    sandbox: "Sandbox",
    user_id: str,
    workspace_id: str,
    source: str,
    layout: WorkspaceLayout,
    watch: _Watch | None = None,
) -> ReconcileStats:
    base = layout.skills
    scope_id = acting_for(user_id, workspace_id)
    # The scan counts the edits set aside in the shared tier on the way, so
    # the caller learns of them at no extra round trip.
    report, kept_edits = await skill_sync.scan(
        sandbox, base=base, shared=skill_sync.skills_base(sandbox)
    )
    catalog, ws_list, user_list = await asyncio.gather(
        catalog_delivery(user_id),
        list_user_skills(user_id, workspace_id=scope_id),
        list_user_skills(user_id),
    )
    ws_rows = {r["name"]: r for r in ws_list}
    user_rows = {r["name"]: r for r in user_list}
    ctx = _Pass(
        sandbox=sandbox,
        base=base,
        user_id=user_id,
        workspace_id=workspace_id,
        scope_id=scope_id,
        report=report,
        ws_rows=ws_rows,
        user_rows=user_rows,
        # Read after the report. A restore holds this pass's lock while it
        # fills the folder, so none changes the tree under the report; one
        # waiting on the lock has already raised the flag, and the tree the
        # report read is about to be replaced.
        restore_incomplete=await files_restore_incomplete(workspace_id),
        withdrawn=catalog.names,
    )
    ctx.stats.restore_incomplete = ctx.restore_incomplete
    ctx.stats.kept_edits = kept_edits
    if watch is not None:
        watch.rep = report.get(watch.name)
        watch.row = ws_rows.get(watch.name)
        watch.user_row = user_rows.get(watch.name)
        watch.restore_incomplete = ctx.restore_incomplete

    for name in sorted(set(report) | set(ws_rows)):
        try:
            await _decide(ctx, name)
        except _SyncFailure as f:
            ctx.stats.failures += 1
            if watch is not None and name == watch.name:
                watch.failure = f.reason
            logger.warning(
                "[skill_sync] %s failed for %r (ws=%s): %s",
                f.kind,
                name,
                workspace_id,
                f.reason,
            )
            if f.suppress:
                _record_failure(ctx, name, f)
        except Exception:
            ctx.stats.failures += 1
            if watch is not None and name == watch.name:
                watch.failure = "the save did not finish; run it again"
            logger.exception(
                "[skill_sync] reconcile failed for %r (ws=%s)", name, workspace_id
            )

    if ctx.actions:
        results = await skill_sync.apply_actions(sandbox, ctx.actions, base=base)
        for res in results:
            if res.get("ok"):
                continue
            if res.get("op") == "delete_dir":
                _blocks(
                    ctx,
                    res.get("name"),
                    "it changed since it was read"
                    if res.get("drift")
                    else str(res.get("error") or "it could not be deleted"),
                )
            if watch is not None and res.get("name") == watch.name:
                watch.apply_failure = (
                    "the folder changed while it was being saved; run it again"
                    if res.get("drift")
                    else str(res.get("error") or "the computer refused the write")
                )
            if res.get("drift"):
                # The agent wrote between report and apply; the guarded op
                # aborted and the next pass re-decides from fresh state.
                ctx.stats.drifts += 1
                logger.info(
                    "[skill_sync] drift aborted %s on %r (ws=%s)",
                    res.get("op"),
                    res.get("name"),
                    workspace_id,
                )
            else:
                ctx.stats.failures += 1
                logger.warning(
                    "[skill_sync] apply op %s failed on %r (ws=%s): %s",
                    res.get("op"),
                    res.get("name"),
                    workspace_id,
                    res.get("error"),
                )

    # Last, so the links land over the tier's settled contents: a name this
    # pass just pushed down is a real dir and must not also be linked.
    await _link_shared(ctx)

    stats = ctx.stats
    if stats.changed or stats.failures or stats.drifts:
        logger.info(
            "[skill_sync] reconcile ws=%s source=%s pulled=%d pushed=%d "
            "imported=%d adopted=%d healed=%d conflicts=%d row_deletes=%d "
            "dir_deletes=%d skipped=%d failures=%d drifts=%d linked=%d "
            "unlinked=%d",
            workspace_id,
            source,
            stats.pulled,
            stats.pushed,
            stats.imported,
            stats.adopted,
            stats.healed,
            stats.conflicts,
            stats.row_deletes,
            stats.dir_deletes,
            stats.skipped,
            stats.failures,
            stats.drifts,
            stats.linked,
            stats.unlinked,
        )
    return stats


#: How long a save waits for a pass already running on the workspace.
SAVE_LOCK_WAIT_SECONDS = 20.0


async def save_workspace_skill(
    sandbox: "Sandbox",
    *,
    user_id: str,
    workspace_id: str,
    name: str,
    project: ProjectContext | None = None,
) -> SkillSaved:
    """Save the folder ``name`` in the workspace's skill directory now, and
    say what came of it.

    The same pass a turn's end runs, so one set of rules decides what a skill
    folder becomes; this one waits for a pass in flight instead of yielding
    to it, and answers for the one folder, where a pass only leaves a refusal
    in the ledger for the next reader. Never raises: a computer that cannot
    be read is an answer too, for a caller that can only run it again.
    """
    watch = _Watch(name)
    scope = acting_for(user_id, workspace_id)
    try:
        resolved = await _resolve_layout(sandbox, workspace_id, project)
        async with AsyncExitStack() as locks:
            for lock_id in sorted({workspace_id, scope}):
                await locks.enter_async_context(
                    hold_workspace_skill_sync(lock_id, wait_s=SAVE_LOCK_WAIT_SECONDS)
                )
            await asyncio.wait_for(
                _run_pass(sandbox, user_id, workspace_id, "save", resolved, watch),
                timeout=RECONCILE_TIMEOUT_SECONDS,
            )
            rows = await list_user_skills(user_id, workspace_id=scope)
    except TimeoutError:
        return SkillSaved(False, reason="saving took too long; run it again")
    except WorkspaceLayoutUnavailable:
        return SkillSaved(False, reason="this workspace has no folder on the computer yet")
    except SkillSyncLockBusy:
        return SkillSaved(
            False, reason="this workspace's skills are being synced; run it again in a moment"
        )
    except Exception:
        logger.exception("[skill_sync] save of %r failed (ws=%s)", name, workspace_id)
        return SkillSaved(False, reason="the computer could not be read; run it again")
    saved = next((r for r in rows if r["name"] == name), None)
    return _saved(watch, saved, where=f"{resolved.skills.rstrip('/')}/{name}")


def _built_in(name: str) -> bool:
    try:
        return name in reserved_skill_names()
    except SkillNamesUnavailable:
        return False


def _saved(watch: _Watch, row: dict[str, Any] | None, *, where: str) -> SkillSaved:
    """The answer for one folder, from what the pass saw and left."""
    rep = watch.rep or {}
    entry = rep.get("entry") or {}
    if entry.get("owner") == "platform" or _built_in(watch.name):
        # Checked before the folder: a built-in reaches a workspace as a
        # link, which the report does not count as a folder of its own.
        taken = (
            f"`{watch.name}` is the name of a platform skill or command, so nothing "
            "is saved under it. "
        )
        rename = (
            "Rename the folder to a name no skill has, set `name:` in its "
            "SKILL.md to the new folder name, and save that"
        )
        if reserved_for_a_command_only(watch.name):
            advice = rename if rep.get("present") else "Use a name no skill has"
        elif rep.get("present"):
            advice = rename + "; the platform skill of this name is linked again by that save"
        else:
            advice = (
                "To change it, copy it to a name no skill has (`cp -rL`, which "
                "resolves the link), set `name:` in the copy's SKILL.md to the new "
                "folder name, and save that"
            )
        return SkillSaved(False, reason=taken + advice)
    if not rep.get("present"):
        if watch.user_row is not None:
            return SkillSaved(
                False,
                reason=(
                    f"`{watch.name}` is one of the account's skills, shared by every "
                    "workspace, and not a folder of this workspace's own. To change "
                    f"it for this workspace only, put a copy in place of the link at {where} "
                    "(`cp -rL`), change the copy, and save that"
                ),
            )
        return SkillSaved(False, reason=f"there is no {where}/SKILL.md")
    if not rep.get("syncable"):
        return SkillSaved(
            False, reason=f"the folder holds what a skill cannot carry: {rep.get('reason')}"
        )
    if not rep.get("wellFormed"):
        return SkillSaved(
            False,
            reason=(
                "SKILL.md must open with frontmatter that has a description and "
                f"`name: {watch.name}`, the folder's own name"
            ),
        )
    if watch.restore_incomplete:
        return SkillSaved(
            False, reason="this workspace's files are still being restored; run it again shortly"
        )
    if watch.failure or watch.apply_failure:
        return SkillSaved(False, reason=watch.failure or watch.apply_failure)
    if _suppressed(rep, watch.row):
        refused = (entry.get("sync") or {}).get("lastFailedSync") or {}
        return SkillSaved(
            False,
            reason=str(refused.get("reason") or "it was refused before and has not changed"),
        )
    if row is None:
        if watch.user_row is not None:
            # A copy equal to the account's skill is that skill's delivered
            # copy to the pass, which puts the link back in its place.
            return SkillSaved(
                False,
                reason=(
                    f"the folder was the same as the account's skill `{watch.name}`, so "
                    "there was nothing of this workspace's own to save and the link is "
                    "back in its place. Change the copy before you save it"
                ),
            )
        return SkillSaved(False, reason="it is not a skill of this workspace's own")
    if not row["enabled"]:
        return SkillSaved(False, reason="this skill is turned off for this workspace")
    before = (watch.row or {}).get("content_hash")
    return SkillSaved(True, changed=before != row.get("content_hash"))


async def _link_shared(ctx: _Pass) -> None:
    """Point the workspace tier at the shared skills it may use.

    The workspace's disables are applied here rather than on the shared
    directory: that directory serves every workspace on the computer, so
    pruning it for one would take the skill from its siblings.
    """
    user_base = skill_sync.skills_base(ctx.sandbox)
    if ctx.base.rstrip("/") == user_base.rstrip("/"):
        return
    try:
        disabled, withheld = await workspace_skill_exclusions(ctx.scope_id)
        result = await skill_sync.link_shared_skills(
            ctx.sandbox,
            base=ctx.base,
            user_base=user_base,
            disabled=disabled,
            withheld=withheld,
            # A folder a catalog skill takes but the pass left in place stays
            # the skill sync's: the link step must not hand it back either.
            own=[
                name
                for name in ctx.ws_rows
                if name not in ctx.withdrawn or name in ctx.stats.blocked
            ],
        )
    except Exception:
        ctx.stats.failures += 1
        ctx.stats.link_failed = True
        logger.exception(
            "[skill_sync] shared link pass failed (ws=%s)", ctx.workspace_id
        )
        return
    ctx.stats.linked = len(result["linked"]) + len(result["relinked"])
    ctx.stats.unlinked = len(result["pruned"])
    if result["unpinned"]:
        logger.info(
            "[skill_sync] handed back to the shared tier (ws=%s): %s",
            ctx.workspace_id,
            ", ".join(result["unpinned"]),
        )
    if result["blocked"]:
        logger.warning(
            "[skill_sync] shared skills blocked by a non-directory (ws=%s): %s",
            ctx.workspace_id,
            ", ".join(result["blocked"]),
        )


# --- Decision matrix ---


async def _decide(ctx: _Pass, name: str) -> None:
    rep = ctx.report.get(name) or {"present": False, "entry": None}
    entry = rep.get("entry")
    row = ctx.ws_rows.get(name)

    if entry and entry.get("owner") == "platform":
        return  # platform skills belong to the generic delivery path

    sync = (entry or {}).get("sync") or {}
    if row is not None and (not row["enabled"] or name in ctx.withdrawn):
        await _withdraw(ctx, name, rep, entry, sync, row)
        return

    if sync.get("linkedSkillId"):
        await _decide_linked(ctx, name, rep, sync, row)
    elif entry and entry.get("sourceType") == MANAGED_SOURCE_TYPE:
        await _decide_managed(ctx, name, rep, row)
    elif rep.get("present"):
        await _decide_unlinked_dir(ctx, name, rep, row)
    elif entry is not None:
        # Agent-installed entry whose dir is gone — same cleanup the old
        # lock sync performed.
        ctx.actions.append({"op": "remove_entry", "name": name})
    elif row is not None:
        # Row with no sandbox trace at all: never delivered here. A deletion
        # would have left a linked entry behind, so absence of one is the
        # difference between "push it" and "propagate a deletion".
        await _push_down(ctx, name, rep, row)
        ctx.stats.pushed += 1


async def _decide_linked(
    ctx: _Pass,
    name: str,
    rep: dict[str, Any],
    sync: dict[str, Any],
    row: dict[str, Any] | None,
) -> None:
    skill_id = sync["linkedSkillId"]
    present = bool(rep.get("present"))

    if row is not None and row["user_skill_id"] != skill_id:
        # The name maps to a different row now (deleted and re-created via
        # the API while this sandbox slept). Re-link through the arbiter.
        if present:
            if not rep.get("syncable"):
                ctx.stats.skipped += 1
                return
            if _suppressed(rep, row):
                ctx.stats.skipped += 1
                return
            await _pull_up(ctx, name, row, conflict=True)
        else:
            await _push_down(ctx, name, rep, row)
            ctx.stats.pushed += 1
        return

    if present and row is not None:
        if not rep.get("syncable"):
            logger.info(
                "[skill_sync] %r unsyncable, skipped (ws=%s): %s",
                name,
                ctx.workspace_id,
                rep.get("reason"),
            )
            ctx.stats.skipped += 1
            return
        tree_dirty = rep.get("treeHash") != sync.get("syncedTreeHash")
        db_dirty = row["content_hash"] != sync.get("syncedDbHash")
        if not tree_dirty and not db_dirty:
            return
        if _suppressed(rep, row):
            ctx.stats.skipped += 1
            return
        if tree_dirty and not db_dirty:
            await _pull_up(ctx, name, row, conflict=False)
        elif db_dirty and not tree_dirty:
            await _push_down(ctx, name, rep, row)
            ctx.stats.pushed += 1
        else:
            # Both moved: the arbiter compares actual content — equal hashes
            # heal the ref; a true conflict resolves sandbox-wins.
            await _pull_up(ctx, name, row, conflict=True)
        return

    if present:
        # Dir exists, row-by-name gone. The row UUID tells a move from a
        # deletion.
        moved = await get_user_skill_by_id(ctx.user_id, skill_id)
        if (
            moved is not None
            and moved["name"] == name
            and moved["workspace_id"] is None
        ):
            # Promoted to the user tier: the generic managed path owns the
            # bytes from here on. Keep the files, drop the link.
            if rep.get("treeHash") != sync.get("syncedTreeHash"):
                logger.warning(
                    "[skill_sync] unpulled sandbox edits on %r superseded by "
                    "its move to the user tier (ws=%s)",
                    name,
                    ctx.workspace_id,
                )
            ctx.actions.append({"op": "update_sync", "name": name, "sync": None})
            ctx.stats.healed += 1
            return
        # Moved to another workspace, renamed, or deleted: this copy is
        # orphaned here.
        if not rep.get("syncable"):
            # Can't round-trip special files; keep the content as an
            # agent-installed entry so nothing ever prunes it.
            ctx.actions.append(
                {"op": "set_entry", "name": name, "entry": _local_entry(name, rep)}
            )
            return
        if rep.get("treeHash") != sync.get("syncedTreeHash"):
            # Content beats deletion: the edited tree survives as a new row.
            if _suppressed(rep, None):
                ctx.stats.skipped += 1
                return
            await _import_new(ctx, name)
        else:
            ctx.actions.append(
                {
                    "op": "delete_dir",
                    "name": name,
                    "expectTreeHash": sync.get("syncedTreeHash"),
                }
            )
            ctx.stats.dir_deletes += 1
        return

    # Dir gone, entry remains.
    if row is not None:
        if row["content_hash"] != sync.get("syncedDbHash"):
            # The row moved since last sync: dirty survivor wins, re-deliver.
            await _push_down(ctx, name, rep, row)
            ctx.stats.pushed += 1
        elif ctx.restore_incomplete:
            ctx.stats.skipped += 1
        else:
            deleted = await delete_user_skill_cas(
                ctx.user_id, skill_id, sync.get("syncedDbHash") or ""
            )
            if deleted is not None:
                ctx.stats.row_deletes += 1
                await drop_archive_if_unused(ctx.user_id, deleted.get("archive_key"))
            # CAS-lost means the row changed concurrently; removing the entry
            # is still right — next pass sees row-without-trace and pushes.
            ctx.actions.append({"op": "remove_entry", "name": name})
    else:
        ctx.actions.append({"op": "remove_entry", "name": name})


async def _withdraw(
    ctx: _Pass,
    name: str,
    rep: dict[str, Any],
    entry: dict[str, Any] | None,
    sync: dict[str, Any],
    row: dict[str, Any],
) -> None:
    """A disabled row, or one a catalog skill takes, keeps its content but
    must not stay on disk.

    Only the sandbox copy goes; the row survives and re-enabling re-pushes it.
    Unpulled edits are pulled up first so disabling never destroys work — the
    dir is removed on the pass after, once it is clean.
    """
    if not rep.get("present"):
        if entry is not None:
            ctx.actions.append({"op": "remove_entry", "name": name})
        return
    if not rep.get("syncable"):
        _left_in_place(ctx, name, rep.get("reason") or "it cannot sync")
        return
    synced = sync.get("syncedTreeHash")
    if (
        not sync.get("linkedSkillId")
        and (entry or {}).get("sourceType") == MANAGED_SOURCE_TYPE
    ):
        # A pre-two-way-sync managed delivery (``_decide_managed``): its bytes
        # are the server's, so any difference is delivery lag, never an edit
        # to pull up over the row. Withdrawn as they stand, under the hash the
        # report read, so an agent write since then still stops the delete.
        ctx.actions.append(
            {"op": "delete_dir", "name": name, "expectTreeHash": rep.get("treeHash")}
        )
        ctx.stats.dir_deletes += 1
        return
    if rep.get("treeHash") != synced:
        if _suppressed(rep, row):
            _left_in_place(ctx, name, "its edits were refused before and have not changed")
            return
        # No tracking ref means the dir was never this row's copy, so the
        # displaced row content is retained the way any conflict is.
        try:
            await _pull_up(ctx, name, row, conflict=synced is None)
        except Exception:
            _blocks(ctx, name, "its edits could not be saved")
            raise
        return
    ctx.actions.append({"op": "delete_dir", "name": name, "expectTreeHash": synced})
    ctx.stats.dir_deletes += 1


def _left_in_place(ctx: _Pass, name: str, reason: str) -> None:
    """A folder ``_withdraw`` cannot take: it stays, and outranks any shared
    skill of the name, so one a catalog skill takes is reported as blocking
    it rather than left for the link pass to skip unsaid."""
    ctx.stats.skipped += 1
    _blocks(ctx, name, reason)


def _blocks(ctx: _Pass, name: str, reason: str) -> None:
    """Report a folder left in place where a catalog skill takes the name."""
    if name in ctx.withdrawn and name not in ctx.stats.blocked:
        ctx.stats.blocked.append(name)
        logger.warning(
            "[skill_sync] this workspace's folder %r stays, so the organization's "
            "skill of the name is not linked here (ws=%s): %s",
            name,
            ctx.workspace_id,
            reason,
        )


async def _decide_managed(
    ctx: _Pass, name: str, rep: dict[str, Any], row: dict[str, Any] | None
) -> None:
    if row is None:
        # User-tier delivery or an orphan — the generic managed path owns
        # both (delivery for the former, prune for the latter).
        return
    # A pre-two-way-sync managed delivery of a workspace row: adopt it by
    # re-pushing the DB bytes with a link. Managed bytes are server-owned, so
    # any difference is delivery lag, not an agent edit — DB wins, and one
    # redundant push per adoption buys never having to diff here.
    await _push_down(ctx, name, rep, row)
    ctx.stats.adopted += 1


async def _decide_unlinked_dir(
    ctx: _Pass, name: str, rep: dict[str, Any], row: dict[str, Any] | None
) -> None:
    entry = rep.get("entry")
    if not rep.get("syncable") or not rep.get("wellFormed"):
        # Not importable — keep it visible in the ledger exactly like the old
        # lock sync did, and leave the files alone.
        if entry is None:
            ctx.actions.append(
                {"op": "set_entry", "name": name, "entry": _local_entry(name, rep)}
            )
        ctx.stats.skipped += 1
        return
    if _suppressed(rep, row):
        ctx.stats.skipped += 1
        return
    if row is not None:
        # Same name already lives as a workspace row: equal content adopts the
        # link, differing content is a conflict (sandbox wins).
        await _pull_up(ctx, name, row, conflict=True)
        return
    user_row = ctx.user_rows.get(name)
    if user_row is not None:
        await _absorb_user_shadow(ctx, name, user_row)
        return
    await _import_new(ctx, name)


# --- Operations ---


async def _pull_up(
    ctx: _Pass, name: str, row: dict[str, Any], *, conflict: bool
) -> None:
    """Sandbox → DB: validate the tree and CAS it over the observed row
    content. ``conflict`` marks the arbiter path, where the displaced row
    content is deliberately retained in object storage."""
    if ctx.restore_incomplete:
        ctx.stats.skipped += 1
        return
    validated, tree_hash = await _download_validated(ctx, name)
    link_id = row["user_skill_id"]
    stamp = {
        "op": "update_sync",
        "name": name,
        "expectTreeHash": tree_hash,
        "sync": {
            "linkedSkillId": link_id,
            "syncedTreeHash": tree_hash,
            "syncedDbHash": validated.content_hash,
        },
    }
    if validated.content_hash == row["content_hash"]:
        # Both sides already agree; only the tracking ref was stale.
        ctx.stats.healed += 1
        ctx.actions.append(stamp)
        return

    key, blob = await _store(ctx, validated)
    try:
        updated, superseded = await update_user_skill_content_cas(
            ctx.user_id,
            link_id,
            row["content_hash"],
            description=validated.description,
            license=validated.license,
            frontmatter=validated.frontmatter,
            allowed_tools=validated.allowed_tools,
            content_hash=validated.content_hash,
            archive_key=key,
            archive_blob=blob,
            archive_bytes=len(validated.canonical_zip),
            file_count=validated.file_count,
        )
    except ValueError as e:
        # Not suppressible: every ValueError the writers raise reads other
        # rows (the per-user caps, a sibling's alias), so the fingerprint --
        # this tree's hash and this row's hash -- cannot see the remedy. Freeing
        # quota would otherwise leave the skill wedged for the life of the
        # sandbox, silently, with the cap message telling the user to do the
        # one thing that does not help.
        await drop_archive_if_unused(ctx.user_id, key)
        raise _SyncFailure("caps", str(e), suppress=False) from e
    except BaseException:
        await drop_archive_if_unused(ctx.user_id, key)
        raise
    if updated is None:
        # CAS lost — the row changed under us; next pass re-decides.
        await drop_archive_if_unused(ctx.user_id, key)
        return
    if conflict:
        ctx.stats.conflicts += 1
        if superseded:
            logger.warning(
                "[skill_sync] conflict on %r (ws=%s): sandbox content kept, "
                "displaced row content retained at %s",
                name,
                ctx.workspace_id,
                superseded,
            )
        else:
            # No object storage: the row carried its bytes inline and the CAS
            # overwrote them in place, so there is nothing left to point at.
            logger.warning(
                "[skill_sync] conflict on %r (ws=%s): sandbox content kept, "
                "displaced row content was inline and is gone",
                name,
                ctx.workspace_id,
            )
    else:
        ctx.stats.pulled += 1
        if superseded:
            await drop_archive_if_unused(ctx.user_id, superseded)
    ctx.actions.append(stamp)


async def _push_down(
    ctx: _Pass, name: str, rep: dict[str, Any], row: dict[str, Any]
) -> None:
    """DB → sandbox: stage the row's archive beside the live dir and swap it
    in atomically. Callers count the stat (pushed/adopted).

    The swap carries the state ``rep`` observed, so an agent that creates or
    edits the dir between report and apply aborts the swap instead of losing
    the write.
    """
    try:
        raw = await fetch_skill_archive(ctx.user_id, row)
    except Exception as e:
        raise _SyncFailure("fetch", str(e), suppress=False) from e
    try:
        files = await asyncio.to_thread(archive_entries, raw)
    except SkillValidationError as e:
        raise _SyncFailure("unpack", str(e), suppress=True) from e
    staged = await skill_sync.stage_skill_files(ctx.sandbox, files, base=ctx.base)
    entry = _entry_from_row(row, files)
    entry["sync"] = {
        "linkedSkillId": row["user_skill_id"],
        "syncedDbHash": row["content_hash"],
        # syncedTreeHash + statCache are stamped by the swap op itself, from
        # the exact tree it just renamed into place.
    }
    action = {"op": "swap_staged", "name": name, "staged": staged, "entry": entry}
    if not rep.get("present"):
        action["expectAbsent"] = True
    elif rep.get("treeHash"):
        action["expectTreeHash"] = rep["treeHash"]
    # A present-but-unsyncable dir gets no guard: the only caller that reaches
    # it is the managed adoption below, where the bytes are server-owned and
    # DB-wins is the rule.
    ctx.actions.append(action)


async def _import_new(ctx: _Pass, name: str) -> None:
    """Sandbox-only tree → new workspace row (auto-import)."""
    if ctx.restore_incomplete:
        ctx.stats.skipped += 1
        return
    if name in reserved_skill_names():
        raise _SyncFailure(
            "reserved", "name is reserved by a platform skill", suppress=True
        )
    validated, tree_hash = await _download_validated(ctx, name)
    await _create_linked_row(ctx, name, validated, tree_hash)


async def _absorb_user_shadow(
    ctx: _Pass, name: str, user_row: dict[str, Any]
) -> None:
    """An unlinked dir whose name matches a user-tier row: equal content means
    it's simply that row's delivered copy (relink managed); different content
    becomes a workspace shadow row so the sandbox's version wins here."""
    if ctx.restore_incomplete:
        ctx.stats.skipped += 1
        return
    validated, tree_hash = await _download_validated(ctx, name)
    if validated.content_hash == user_row["content_hash"]:
        ctx.actions.append(
            {
                "op": "set_entry",
                "name": name,
                "entry": _entry_from_validated(name, validated),
            }
        )
        ctx.stats.healed += 1
        return
    await _create_linked_row(ctx, name, validated, tree_hash)


async def _create_linked_row(
    ctx: _Pass, name: str, validated: ValidatedSkill, tree_hash: str
) -> None:
    command = None
    if validated.command:
        # Frontmatter seed on sandbox import: same free_seed policy as upload.
        command = free_seed(
            validated,
            [*ctx.ws_rows.values(), *ctx.user_rows.values()],
            await get_skill_command_overrides(ctx.user_id),
            held=ctx.withdrawn,
        )
    key, blob = await _store(ctx, validated)
    try:
        row = await create_user_skill(
            ctx.user_id,
            name,
            workspace_id=ctx.scope_id,
            command=command,
            description=validated.description,
            license=validated.license,
            frontmatter=validated.frontmatter,
            allowed_tools=validated.allowed_tools,
            confirmed=True,
            content_hash=validated.content_hash,
            archive_key=key,
            archive_blob=blob,
            archive_bytes=len(validated.canonical_zip),
            file_count=validated.file_count,
        )
    except ValueError as e:
        # Caps, or a name that collides with a sibling row's slash alias --
        # both about other rows, so not suppressible for the same reason as
        # the pull-up path above.
        await drop_archive_if_unused(ctx.user_id, key)
        raise _SyncFailure("insert", str(e), suppress=False) from e
    except BaseException:
        await drop_archive_if_unused(ctx.user_id, key)
        raise
    if row is None:
        # Name got taken between our list and the insert; next pass sees the
        # new row and arbitrates.
        await drop_archive_if_unused(ctx.user_id, key)
        return
    # Later names in this same pass seed their trigger against ctx.ws_rows.
    # Without this the snapshot is stale, so two sandbox skills declaring one
    # `command:` both seed it and the second insert dies on the command index
    # instead of installing name-triggered the way free_seed promises.
    ctx.ws_rows[name] = row
    ctx.stats.imported += 1
    entry = _entry_from_validated(name, validated)
    entry["sync"] = {
        "linkedSkillId": row["user_skill_id"],
        "syncedTreeHash": tree_hash,
        "syncedDbHash": validated.content_hash,
    }
    ctx.actions.append({"op": "set_entry", "name": name, "entry": entry})


# --- Helpers ---


async def download_folder(
    sandbox: Sandbox, folder: str, *, skip_links: bool = False
) -> bytes:
    """The skill folder at the absolute path ``folder`` on the computer,
    zipped as a person's upload carries it, under the caps a pull-up has.
    Raises ``SkillSyncError``: ``code`` names a defect of the folder's own
    (``missing``, ``unsyncable`` for a link or any file that is not a plain
    one, ``unreadable`` for a folder or file in it the computer's user cannot
    read, ``too_many_files``, ``tree_too_large``, ``file_too_large``); None
    for the computer failing to answer. ``skip_links`` leaves out a link or
    special file inside the folder rather than refusing it."""
    base, name = posixpath.split(folder.rstrip("/"))
    raw, _ = await skill_sync.download_tree(
        sandbox,
        name,
        max_files=MAX_SKILL_FILES,
        max_file_bytes=MAX_SKILL_SINGLE_FILE_BYTES,
        max_total_bytes=MAX_SKILL_UNCOMPRESSED_BYTES,
        base=base,
        upload=True,
        skip_links=skip_links,
    )
    return raw


async def _download_validated(
    ctx: _Pass, name: str
) -> tuple[ValidatedSkill, str]:
    try:
        raw, tree_hash = await skill_sync.download_tree(
            ctx.sandbox,
            name,
            max_files=MAX_SKILL_FILES,
            max_file_bytes=MAX_SKILL_SINGLE_FILE_BYTES,
            max_total_bytes=MAX_SKILL_UNCOMPRESSED_BYTES,
            base=ctx.base,
        )
    except skill_sync.SkillSyncError as e:
        deterministic = e.code in _DETERMINISTIC_DOWNLOAD
        raise _SyncFailure("download", str(e), suppress=deterministic) from e
    try:
        validated = await asyncio.to_thread(validate_skill_archive, raw)
    except SkillValidationError as e:
        raise _SyncFailure("validate", str(e), suppress=True) from e
    if validated.name != name:
        # The archive is rooted at the declared name, so storing it under this
        # row would leave the row with no files and extract over the skill
        # that does carry that name.
        raise _SyncFailure(
            "validate",
            f"SKILL.md declares name {validated.name!r} but the directory "
            f"is {name!r}; they must match",
            suppress=True,
        )
    return validated, tree_hash


async def _store(
    ctx: _Pass, validated: ValidatedSkill
) -> tuple[str | None, bytes | None]:
    """Same storage posture as the upload endpoint: object storage when
    configured, bounded inline blob otherwise."""
    key = None
    if skill_archive_storage.is_configured():
        try:
            key = await skill_archive_storage.store_archive(
                user_id=ctx.user_id,
                content=validated.canonical_zip,
                content_hash=validated.content_hash,
            )
        except skill_archive_storage.SkillArchiveStorageError as e:
            raise _SyncFailure("store", str(e), suppress=False) from e
    if key is not None:
        return key, None
    if len(validated.canonical_zip) > MAX_SKILL_INLINE_BLOB_BYTES:
        # Also not suppressible: the blocker is whether object storage is
        # configured, which no fingerprint over the tree and the row can see.
        raise _SyncFailure(
            "store",
            "archive exceeds the inline fallback limit and object storage "
            "is unavailable",
            suppress=False,
        )
    return None, validated.canonical_zip


def _suppressed(rep: dict[str, Any], row: dict[str, Any] | None) -> bool:
    lf = ((rep.get("entry") or {}).get("sync") or {}).get("lastFailedSync")
    if not lf:
        return False
    return lf.get("treeHash") == rep.get("treeHash") and lf.get("dbHash") == (
        (row or {}).get("content_hash")
    )


def _record_failure(ctx: _Pass, name: str, f: _SyncFailure) -> None:
    rep = ctx.report.get(name) or {}
    row = ctx.ws_rows.get(name)
    lf = {
        "treeHash": rep.get("treeHash"),
        "dbHash": (row or {}).get("content_hash"),
        "kind": f.kind,
        "reason": f.reason[:200],
    }
    if rep.get("entry") is not None:
        new_sync = dict(rep["entry"].get("sync") or {})
        new_sync["lastFailedSync"] = lf
        ctx.actions.append({"op": "update_sync", "name": name, "sync": new_sync})
    elif rep.get("present"):
        entry = _local_entry(name, rep)
        entry["sync"] = {"lastFailedSync": lf}
        ctx.actions.append({"op": "set_entry", "name": name, "entry": entry})


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _entry_base(
    name: str,
    *,
    description: str,
    license: str | None,
    frontmatter: dict[str, Any],
    allowed_tools: list[str],
    confirmed: bool,
    skill_md: bytes,
) -> dict[str, Any]:
    now = _now()
    return {
        "name": name,
        "description": description,
        "owner": "user",
        "source": f"user:{name}",
        "sourceType": MANAGED_SOURCE_TYPE,
        "computedHash": "sha256:" + sha256(skill_md).hexdigest(),
        "confirmed": confirmed,
        "license": license,
        "metadata": dict(frontmatter.get("metadata") or {}),
        "allowed_tools": list(allowed_tools),
        "installedAt": now,
        "updatedAt": now,
    }


def _entry_from_validated(name: str, validated: ValidatedSkill) -> dict[str, Any]:
    return _entry_base(
        name,
        description=validated.description,
        license=validated.license,
        frontmatter=validated.frontmatter,
        allowed_tools=validated.allowed_tools,
        confirmed=True,
        skill_md=validated.skill_md.encode(),
    )


def _entry_from_row(
    row: dict[str, Any], files: list[tuple[str, bytes, bool]]
) -> dict[str, Any]:
    skill_md = next((c for rel, c, _ in files if rel == "SKILL.md"), b"")
    return _entry_base(
        row["name"],
        description=row.get("description") or "",
        license=row.get("license"),
        frontmatter=row.get("frontmatter") or {},
        allowed_tools=row.get("allowed_tools") or [],
        confirmed=bool(row.get("confirmed")),
        skill_md=skill_md,
    )


def _local_entry(name: str, rep: dict[str, Any]) -> dict[str, Any]:
    """The old lock-sync shape for a sandbox-only skill the reconciler can't
    or won't import: agent-installed, so prune never touches it."""
    fm = rep.get("frontmatter") or {}
    description = fm.get("description") or ""
    now = _now()
    return {
        "name": name,
        "description": description,
        "owner": "user",
        "source": "local",
        "sourceType": "local",
        "computedHash": "",
        "confirmed": bool(description),
        "license": None,
        "metadata": {},
        "allowed_tools": [],
        "installedAt": now,
        "updatedAt": now,
    }
