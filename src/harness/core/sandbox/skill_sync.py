"""Host side of the skill sync: one exec of ``_skill_sync_script.py`` per call.

The server-side reconciler (``src/server/services/user_skills/reconcile.py``)
drives the workspace tiers through these, and the asset sync the shared one;
every ledger mutation happens in the script, flock-serialized on the computer,
so concurrent runs (two workers, or a reconcile racing a manual refresh) can
never interleave a read-modify-write of the lock file.

Every operation is aimed at one tier by its ``base``: the computer's shared
directory (:func:`skills_base`, platform and user-tier skills) or a
workspace's own (``WorkspaceLayout.skills``). Each tier keeps its own ledger
and its own flock, so two workspaces reconciling at once never share a lock
file.

The reconciler's operations:

- :func:`report` — scan every skill dir and ledger entry, compute content
  tree hashes (with a git-index-style stat cache so unchanged trees cost one
  ``lstat`` per file), and return the full picture for the server's decision
  matrix. Read-only except the stat cache, janitorial GC of orphaned
  staging/trash dirs, and finishing a delete in place cut short.
- :func:`apply_actions` — the write phase. Ledger stamps are guarded by
  ``expectTreeHash`` (stamp-if-unchanged), directory deletes re-verify the
  tree hash first (content beats deletion), and push-down lands as an atomic
  rename swap of a pre-staged dir.
- :func:`download_tree` — bounded, no-follow, regular-files-only zip of one
  skill dir for pull-up validation on the server, or of any folder as a
  person's upload would carry it.
- :func:`link_shared_skills` — point a workspace tier at the shared skills it
  should see, and prune the links it should not. First it drops the tier's
  own copies of skills the shared tier serves, with no tree-hash guard: those
  bytes are server-owned, so a copy can only be older.

The asset sync writes the shared tier through :func:`install_staged_skills`,
which swaps pre-staged dirs into place and merges its ledger entries in one
flock hold, and a link pass reads the shared tier under that flock, so it
never sees a shared skill missing mid-swap. It removes what it no longer
serves through :func:`prune_delivered_skills`. Both keep an agent's edit: the
ledger records each delivered tree's hash, and a folder that no longer
matches it (and does not match what arrives) is set aside whole as
``.kept-<name>-<tag>`` before it is replaced or removed. The computer only
sets it aside; the server adopts it as an account skill
(``src/server/services/user_skills/kept_edits.py``) through
:func:`claim_kept_edits` and :func:`settle_kept_edits`.

A tree hash covers exactly the validator/upload projection (``__pycache__``
dirs, ``LICENSE.txt`` and macOS litter excluded), so ignored files can never
produce a false-dirty loop, plus each executable file's bit.
"""

from __future__ import annotations

import json
import posixpath
import secrets
import shlex
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import anyio
import structlog

from harness.agent.middleware.skills.lock import (
    LOCK_FILE_VERSION,
    MANAGED_SOURCE_TYPE,
)

from ..paths import SandboxLayout
from ._skill_sync_script import ARGS_ENV, ARGS_FILE_ENV
from .files import FileOverCap
from .retry import RetryPolicy
from .tree_upload import upload_tree

if TYPE_CHECKING:
    from .sandbox import Sandbox

logger = structlog.get_logger(__name__)

# How long an abandoned staging/trash dir lives before the next report GCs it.
# Generous on purpose: a dir younger than this may belong to an in-flight
# push from another worker.
ORPHAN_TTL_SECONDS = 3600
_CLEANUP_TIMEOUT_SECONDS = 5

#: The script, run whole with every call as the glob runtime is: a fixed
#: size well under the per-string limit, so nothing is installed on the
#: computer for code there to replace, and a call is one exec. Only the
#: arguments, which grow with the ledger, stay out of the command.
_SCRIPT = Path(__file__).with_name("_skill_sync_script.py").read_text(encoding="utf-8")
_COMMAND = "python3 -I -c " + shlex.quote(_SCRIPT)
_ARGS_ENV = ARGS_ENV
_ARGS_FILE_ENV = ARGS_FILE_ENV
# One environment string must fit the kernel's per-string limit (128 KiB on
# Linux); larger arguments go up as a file.
_MAX_ENV_ARGS = 96 * 1024


class SkillSyncError(Exception):
    """A sandbox-side sync primitive failed.

    ``code`` is the script's machine-readable classification (set for
    failures that depend only on the tree's content); the reconciler keys
    retry suppression on it rather than on message text.
    """

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.code = code


def skills_base(sandbox: "Sandbox") -> str:
    """The computer's shared skill directory: platform and user-tier skills."""
    return SandboxLayout(sandbox._work_dir).skills


def shared_link_target(base: str, user_base: str) -> str:
    """The relative target a workspace-tier link uses for a shared skill dir.

    Relative rather than absolute so the link survives a computer whose root
    moves, and so the tree it points into reads the same from either tier.
    """
    return posixpath.relpath(user_base.rstrip("/"), base.rstrip("/"))


async def _run(
    sandbox: "Sandbox", args: dict[str, Any], *, retry_policy: RetryPolicy
) -> dict[str, Any]:
    assert sandbox.runtime is not None
    internal = SandboxLayout(sandbox._work_dir).internal
    encoded = json.dumps(
        {
            "lockVersion": LOCK_FILE_VERSION,
            "managedSourceType": MANAGED_SOURCE_TYPE,
            "orphanTtl": ORPHAN_TTL_SECONDS,
            "internal": internal,
            **args,
        }
    )
    if len(encoded) <= _MAX_ENV_ARGS:
        result = await sandbox._exec_call(
            _COMMAND,
            env={ARGS_ENV: encoded},
            retry_policy=retry_policy,
        )
    else:
        args_file = f"{internal}/.skill-sync-args-{secrets.token_hex(8)}.json"
        try:
            await sandbox._upload_call(
                encoded.encode(),
                args_file,
                retry_policy=RetryPolicy.SAFE,
            )
            result = await sandbox._exec_call(
                _COMMAND,
                env={ARGS_FILE_ENV: args_file},
                retry_policy=retry_policy,
            )
        finally:
            with anyio.move_on_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
                try:
                    await sandbox._exec_call(
                        f"rm -f {shlex.quote(args_file)}",
                        retry_policy=RetryPolicy.SAFE,
                    )
                except Exception:
                    logger.debug("Could not remove skill-sync arguments", path=args_file)
    stdout = (getattr(result, "stdout", "") or "").strip()
    try:
        payload = json.loads(stdout.splitlines()[-1]) if stdout else {}
    except (json.JSONDecodeError, IndexError):
        raise SkillSyncError(f"unparsable skill-sync output: {stdout[:500]!r}")
    if payload.get("status") != "ok":
        raise SkillSyncError(
            payload.get("error") or "skill-sync script failed",
            code=payload.get("code"),
        )
    return payload


class TierReport(NamedTuple):
    """One tier's scan (:func:`scan`)."""

    #: ``{name: {present, wellFormed, syncable, treeHash, frontmatter,
    #: entry, ...}}`` for the union of skill dirs and ledger names.
    skills: dict[str, Any]
    #: Folders set aside in the shared tier, waiting for the server to adopt
    #: them; 0 unless the scan was asked about the shared tier.
    kept: int


async def scan(
    sandbox: "Sandbox", *, base: str | None = None, shared: str | None = None
) -> TierReport:
    """Scan one tier, and with ``shared`` count the edits set aside there.

    Links are not skill dirs here, so a workspace tier reports only the skills
    it owns and never the shared ones it points at.
    """
    args: dict[str, Any] = {"mode": "report", "base": base or skills_base(sandbox)}
    if shared:
        args["shared"] = shared
    payload = await _run(sandbox, args, retry_policy=RetryPolicy.SAFE)
    return TierReport(payload["skills"], int(payload.get("kept") or 0))


async def report(sandbox: "Sandbox", *, base: str | None = None) -> dict[str, Any]:
    """:func:`scan`'s skills alone."""
    return (await scan(sandbox, base=base)).skills


async def apply_actions(
    sandbox: "Sandbox",
    actions: list[dict[str, Any]],
    *,
    base: str | None = None,
) -> list[dict[str, Any]]:
    """Execute the write phase; returns per-action results (``ok``/``drift``)."""
    if not actions:
        return []
    payload = await _run(
        sandbox,
        {
            "mode": "apply",
            "base": base or skills_base(sandbox),
            "actions": actions,
        },
        retry_policy=RetryPolicy.UNSAFE,
    )
    return payload["results"]


#: What a delivery at a name was, read off the last sync's manifest for a
#: ledger entry from before the ledger recorded it: ``{"files": {relpath:
#: sha256}, "executable": [relpath]}`` per skill name.
ManifestBaselines = Mapping[str, Mapping[str, Any]]


def _log_kept(payload: dict[str, Any], op: str) -> None:
    if payload.get("kept"):
        logger.info(
            "Edited skills set aside for the server to adopt",
            op=op,
            kept=payload["kept"],
        )


async def install_staged_skills(
    sandbox: "Sandbox",
    staging: str,
    names: Iterable[str],
    entries: dict[str, Any],
    *,
    base: str | None = None,
    readonly: Iterable[str] = (),
    baselines: ManifestBaselines | None = None,
    incoming: ManifestBaselines | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Rename each of ``names`` from ``staging`` over its live dir, then fold
    the asset sync's authoritative ``entries`` into the live lock, all under
    the tier's flock.

    The asset sync's way to replace shared skills without ever leaving one
    missing for a link pass on another worker to prune against. A live dir
    holding an edit is set aside first (``.kept-``), never replaced; the
    script hashes the staged tree and records it as delivered. A name in
    ``readonly`` lands read-only. ``baselines`` stand in for a ledger entry
    with no record of what it delivered. ``incoming``, the manifest's record
    of what is staged, is what a retried exec records for a name an earlier
    attempt already swapped, whose live folder may hold an edit by then.

    Returns ``(merged_lock_file, skipped_names)``: the merged file is the
    post-write truth, read fresh rather than merged over the caller's stale
    snapshot; a skipped name was claimed agent-installed or linked since that
    snapshot, or holds an edit that could not be set aside, so neither its
    bytes nor its entry were replaced. Removes ``staging`` once it succeeds.
    """
    payload = await _run(
        sandbox,
        {
            "mode": "install",
            "base": base or skills_base(sandbox),
            "staging": staging,
            "names": sorted(names),
            "entries": entries,
            "readonly": sorted(readonly),
            "delivered": dict(baselines or {}),
            "incoming": dict(incoming or {}),
        },
        retry_policy=RetryPolicy.SAFE,
    )
    _log_kept(payload, "install")
    merged = {"version": LOCK_FILE_VERSION, "skills": payload["skills"]}
    return merged, payload.get("skipped", [])


async def prune_delivered_skills(
    sandbox: "Sandbox",
    names: Iterable[str],
    *,
    base: str | None = None,
    baselines: ManifestBaselines | None = None,
) -> tuple[list[str], list[str]]:
    """Delete delivered skills the server no longer serves, under the tier's
    flock, an edited one set aside instead, and drop their ledger entries. A
    name the ledger does not claim as delivered is left alone.

    Returns ``(removed, held)``: ``held`` folders could not be taken and keep
    their entries, so the next prune tries them again.
    """
    payload = await _run(
        sandbox,
        {
            "mode": "prune",
            "base": base or skills_base(sandbox),
            "names": sorted(names),
            "delivered": dict(baselines or {}),
        },
        retry_policy=RetryPolicy.SAFE,
    )
    _log_kept(payload, "prune")
    return payload.get("removed", []), payload.get("held", [])


class KeptEdit(NamedTuple):
    """A folder set aside in the shared tier, claimed for adoption."""

    #: Its name in the shared tier (``.adopting-<name>-<tag>``).
    dir: str
    #: The delivered skill it was; "" when its name carries none.
    name: str


async def claim_kept_edits(sandbox: "Sandbox") -> list[KeptEdit]:
    """Claim every edit set aside in the shared tier, one left claimed by a
    crashed adoption included. The caller holds the adoption's lock, so no
    other adoption holds a claim."""
    payload = await _run(
        sandbox,
        {"mode": "claim", "base": skills_base(sandbox)},
        retry_policy=RetryPolicy.SAFE,
    )
    return [KeptEdit(c["dir"], c.get("name") or "") for c in payload.get("claimed") or []]


async def count_kept_edits(sandbox: "Sandbox") -> int:
    """How many edits the shared tier holds set aside, claimed or not."""
    payload = await _run(
        sandbox,
        {"mode": "pending", "base": skills_base(sandbox)},
        retry_policy=RetryPolicy.SAFE,
    )
    return int(payload.get("kept") or 0)


class Settled(NamedTuple):
    removed: list[str]
    #: Claimed dir to where it now sits under the leftovers folder.
    moved: dict[str, str]
    #: Left claimed, for the next adoption.
    failed: list[str]


async def settle_kept_edits(
    sandbox: "Sandbox",
    *,
    remove: Sequence[str] = (),
    leftover: Mapping[str, str] | None = None,
) -> Settled:
    """Delete the claimed folders in ``remove``, and move each of ``leftover``
    (claimed dir to a name) into the computer's leftovers folder."""
    if not remove and not leftover:
        return Settled([], {}, [])
    layout = SandboxLayout(sandbox._work_dir)
    payload = await _run(
        sandbox,
        {
            "mode": "settle",
            "base": layout.skills,
            "remove": list(remove),
            "leftover": dict(leftover or {}),
            "leftovers": layout.join(SandboxLayout.LEFTOVERS_DIR),
        },
        retry_policy=RetryPolicy.SAFE,
    )
    return Settled(
        payload.get("removed") or [],
        payload.get("moved") or {},
        payload.get("failed") or [],
    )


async def link_shared_skills(
    sandbox: "Sandbox",
    *,
    base: str,
    user_base: str,
    disabled: Iterable[str] = (),
    withheld: Iterable[str] = (),
    own: Iterable[str] = (),
) -> dict[str, list[str]]:
    """Make ``base`` a complete view of the skills this workspace may use.

    Every shared skill the workspace has not disabled or shadowed gets a
    relative symlink rather than a copy, so the skill corpus's relative
    ``.agents/skills/<name>/...`` cross-references resolve from a workspace
    cwd exactly as they do from the computer root. Returns the names
    ``linked``, ``relinked``, ``pruned``, ``blocked`` (a non-directory
    already holds the name), and ``unpinned`` (a shared skill the tier's
    ledger still claimed, whose entry and any stale copy were dropped). A
    name in ``own``, the workspace's skill rows, is never unpinned or linked.
    ``withheld`` excludes bundled skills only. Explicit disables also cover
    user uploads with the same name.

    A no-op when the two tiers are the same directory, which is what a
    computer holding a single workspace at its root looks like.
    """
    empty: dict[str, list[str]] = {
        "linked": [],
        "relinked": [],
        "pruned": [],
        "blocked": [],
        "unpinned": [],
    }
    if base.rstrip("/") == user_base.rstrip("/"):
        return empty
    payload = await _run(
        sandbox,
        {
            "mode": "link",
            "base": base,
            "userBase": user_base,
            "targetPrefix": shared_link_target(base, user_base),
            "disabled": sorted(disabled),
            "withheld": sorted(withheld),
            "own": sorted(own),
        },
        retry_policy=RetryPolicy.SAFE,
    )
    return {key: payload.get(key) or [] for key in empty}


async def download_tree(
    sandbox: "Sandbox",
    name: str,
    *,
    max_files: int,
    max_file_bytes: int,
    max_total_bytes: int,
    base: str | None = None,
    upload: bool = False,
    skip_links: bool = False,
) -> tuple[bytes, str]:
    """Bounded zip of one skill dir → ``(zip_bytes, tree_hash)``.

    The hash is computed from the exact bytes zipped, so the caller can stamp
    the ledger against what it validated, not what a racing agent wrote since.
    ``upload`` zips it as a person's upload, for a folder outside the skill
    tiers: what that leaves out is skipped, a folder that is itself a link is
    refused, and the archive is staged in the shared tier's staging dir
    rather than beside the folder, where the person would see it.
    ``skip_links`` leaves out a link or special file inside it, and zips a
    hardlinked file by its bytes, instead of refusing the folder: the reading
    an edit check gave a set-aside folder.
    """
    base = base or skills_base(sandbox)
    token = secrets.token_hex(8)
    staging = skills_base(sandbox) if upload else base
    out = f"{staging}/.staging/download-{token}.zip"
    over = False
    try:
        payload = await _run(
            sandbox,
            {
                "mode": "download",
                "base": base,
                "name": name,
                "out": out,
                "maxFiles": max_files,
                "maxFileBytes": max_file_bytes,
                "maxTotalBytes": max_total_bytes,
                "upload": upload,
                "linksOk": skip_links,
            },
            retry_policy=RetryPolicy.SAFE,
        )
        assert sandbox.runtime is not None
        # Counted as the archive arrives: the script that bounded it ran in
        # the sandbox, whose word it is.
        ceiling = max_total_bytes + 1_048_576
        try:
            raw = await sandbox.adownload_file_bytes_capped(out, lambda _: ceiling)
        except FileOverCap:
            raw, over = None, True
    finally:
        # Whatever the script or the transfer did: a script that fails while
        # writing the archive leaves part of one. A leftover the report's GC
        # sweeps later.
        with anyio.move_on_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
            try:
                await sandbox._exec_call(
                    f"rm -f {shlex.quote(out)}",
                    retry_policy=RetryPolicy.SAFE,
                )
            except Exception:
                logger.debug("Could not remove a skill download", path=out)
    if over:
        raise SkillSyncError("downloaded archive exceeds the transfer ceiling")
    if raw is None:
        raise SkillSyncError("download produced no bytes")
    data = raw if isinstance(raw, bytes) else raw.encode()
    return data, payload["treeHash"]


async def stage_skill_files(
    sandbox: "Sandbox",
    files: Sequence[tuple[str, bytes, bool]],
    *,
    base: str | None = None,
) -> str:
    """Upload a skill's files into a fresh staging dir; returns its path.

    ``files`` are ``(relpath, content, executable)`` from the validated
    archive; an executable one lands 0755, the rest 0644. The subsequent
    ``swap_staged`` apply-op renames this dir into place atomically — the
    live dir is never rm -rf'd first.
    """
    assert sandbox.runtime is not None
    base = base or skills_base(sandbox)
    token = secrets.token_hex(8)
    staged = f"{base}/.staging/push-{token}"
    subdirs = {f"{staged}/{posixpath.dirname(rel)}" for rel, _, _ in files if "/" in rel}
    await upload_tree(
        sandbox,
        [
            (content, f"{staged}/{rel}", 0o755 if executable else 0o644)
            for rel, content, executable in files
        ],
        dirs=sorted({staged, *subdirs}),
    )
    return staged
