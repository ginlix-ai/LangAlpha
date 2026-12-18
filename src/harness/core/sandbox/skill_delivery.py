"""The skills half of the asset sync: the deployment's built-ins and one
user's own skills, delivered to the computer's shared tier.

``assets.sync_sandbox_assets`` decides whether the skills module changed;
from there this module computes the module's manifest, prunes what is no
longer served, stages and installs the rest (``skill_sync`` does each write
in one exec under the tier's flock), and stamps what it could not deliver so
the next sync tries again. Functions take the owning ``Sandbox`` first;
``Sandbox`` keeps same-name delegators, so call sites and patches are
unchanged.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import shlex
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from secrets import token_hex
from typing import TYPE_CHECKING, Any

import structlog

from harness.core.sandbox._shared import (
    _LOCK_VOLATILE_KEYS,
    SkillDelivery,
    _hash_dict,
    _sha256_file,
)
from harness.core.sandbox.retry import RetryPolicy

from ..paths import SandboxLayout
from .tree_upload import upload_tree

if TYPE_CHECKING:
    from harness.core.sandbox.sandbox import Sandbox

logger = structlog.get_logger(__name__)

_NO_SKILLS = SkillDelivery()


def _kept_skill_dirs(
    roots: list[str], disabled: frozenset[str], managed_root: str | None
) -> list[tuple[Path, bool]]:
    """The skill folders the sandbox keeps, in walk order, each with whether
    it came from ``managed_root``.

    A name appears once per root that holds it: a later root overriding an
    earlier one is the caller's to collapse. ``disabled`` (already resolved)
    takes a built-in, never a user's own skill in ``managed_root``. One
    filter for the manifest, the prune set and the upload, so they cannot
    disagree about what the sandbox keeps.
    """
    from harness.agent.middleware.skills import skills_outside_sandbox

    outside_sandbox = skills_outside_sandbox()
    kept: list[tuple[Path, bool]] = []
    for root_str in roots:
        root = Path(root_str).expanduser()
        if not root.exists():
            continue
        managed = managed_root is not None and root_str == managed_root
        for skill_dir in root.iterdir():
            if not skill_dir.is_dir() or not (skill_dir / "SKILL.md").exists():
                continue
            name = skill_dir.name
            if name in ("", ".", ".."):
                continue
            if (name in disabled and not managed) or name in outside_sandbox:
                continue
            kept.append((skill_dir, managed))
    return kept


def _skill_files(skill_dir: Path) -> list[Path]:
    """The files of a skill folder the sync delivers."""
    return [
        p
        for p in skill_dir.rglob("*")
        if p.is_file() and "__pycache__" not in p.parts and p.name != "LICENSE.txt"
    ]


async def _compute_skills_module(
    sandbox: "Sandbox",
    skill_roots: list[str],
    skills: SkillDelivery = _NO_SKILLS,
) -> dict[str, Any]:
    """Compute a skills module manifest with content-based SHA-256 hashing.

    ``skills.dir`` marks which root holds the server-managed user tier: its
    skills get ``owner:"user"`` / ``sourceType:MANAGED_SOURCE_TYPE`` lock
    entries so the sync may replace/prune them while the agent's own
    installs stay protected. ``skills.left_out`` built-ins leave the local
    set (and hence the sandbox); a user's own skill of that name stays, as
    the effective registry keeps it. ``skills.readonly`` names skills
    delivered read-only.

    Executable files and read-only skills fold into the version only when
    there are any, so a set with neither keeps the version it always had.
    """

    skills_base = SandboxLayout(sandbox._work_dir).skills
    disabled = skills.left_out

    def build() -> dict[str, Any]:
        from harness.agent.middleware.skills.discovery import (
            parse_skill_metadata,
        )
        from harness.agent.middleware.skills.lock import (
            MANAGED_SOURCE_TYPE,
            build_lock_entry,
        )

        files: dict[str, str] = {}  # rel_path → sha256
        executable: set[str] = set()
        skills_metadata: dict[str, dict[str, Any]] = {}
        seen_skill_names: set[str] = set()

        for skill_dir, is_managed_root in _kept_skill_dirs(
            skill_roots, disabled, skills.dir
        ):
            skill_name = skill_dir.name

            # Later sources override earlier ones
            if skill_name in seen_skill_names:
                prefix = f"{skill_name}/"
                files = {k: v for k, v in files.items() if not k.startswith(prefix)}
                executable = {k for k in executable if not k.startswith(prefix)}
            seen_skill_names.add(skill_name)

            for fp in _skill_files(skill_dir):
                rel = f"{skill_name}/{fp.relative_to(skill_dir).as_posix()}"
                files[rel] = _sha256_file(fp)
                if fp.stat().st_mode & 0o111:
                    executable.add(rel)

            # Parse SKILL.md frontmatter
            try:
                content = (skill_dir / "SKILL.md").read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError):
                continue
            sandbox_path = f"{skills_base}/{skill_name}/SKILL.md"
            meta = parse_skill_metadata(content, sandbox_path, skill_name)
            skills_metadata[skill_name] = dict(meta)

            # Build lock entry: platform, or server-managed user tier
            content_hash = f"sha256:{_sha256_file(skill_dir / 'SKILL.md')}"
            if is_managed_root:
                lock_entry = build_lock_entry(
                    meta,
                    owner="user",
                    source=f"user:{skill_name}",
                    source_type=MANAGED_SOURCE_TYPE,
                    content_hash=content_hash,
                )
            else:
                lock_entry = build_lock_entry(
                    meta,
                    owner="platform",
                    source="platform",
                    source_type="platform",
                    content_hash=content_hash,
                )
            skills_metadata[skill_name]["lock_entry"] = dict(lock_entry)

        version = _hash_dict(files)

        # Include lock entries in version hash so manifest detects ownership changes.
        # Exclude volatile timestamp fields (installedAt, updatedAt) — they change
        # on every manifest computation and would force a full skills re-upload
        # on every workspace restart even when no skill files changed.
        lock_hash_parts = []
        for name in sorted(skills_metadata):
            entry = skills_metadata[name].get("lock_entry")
            if entry:
                stable = {
                    k: v for k, v in entry.items() if k not in _LOCK_VOLATILE_KEYS
                }
                lock_hash_parts.append(f"{name}:{json.dumps(stable, sort_keys=True)}")
        if lock_hash_parts:
            lock_payload = "\n".join(lock_hash_parts)
            combined = f"{version}\n{lock_payload}"
            version = hashlib.sha256(combined.encode()).hexdigest()

        module: dict[str, Any] = {"version": version, "files": files, "skills": skills_metadata}
        ro = sorted(skills.readonly & skills_metadata.keys())
        if executable or ro:
            module["executable"] = sorted(executable)
            module["readonly"] = ro
            modes = json.dumps([module["executable"], ro])
            module["version"] = hashlib.sha256(f"{version}\nmodes:{modes}".encode()).hexdigest()
        return module

    return await asyncio.to_thread(build)


async def delivered_skill_names(sandbox: "Sandbox") -> set[str] | None:
    """The skills the last completed sync delivered to the shared tier.

    Read from the manifest, which a sync writes only once it finishes, not
    from the tier: a sync in flight deletes and re-uploads each skill it
    refreshes, and a failed one can leave the tier partial. A name a
    collision kept from upload was not delivered. None when the manifest
    cannot be read, or holds a shape no sync writes: the file sits where
    sandbox code can rewrite it.
    """
    manifest = await sandbox._read_unified_manifest()
    if manifest is None:
        return None
    # The reader vouches for the modules being mappings, not for their fields.
    skills = manifest.get("modules", {}).get("skills") or {}
    files = skills.get("files") or {}
    collisions = skills.get("collisions") or []
    if not isinstance(files, dict) or not (
        isinstance(collisions, list) and all(isinstance(c, str) for c in collisions)
    ):
        return None
    return {rel.partition("/")[0] for rel in files} - set(collisions)


async def _collect_local_skill_names(
    local_skill_roots: list[str], skills: SkillDelivery = _NO_SKILLS
) -> set[str]:
    """The skill names the sandbox keeps, as ``_compute_skills_module``
    reads them."""

    def build() -> set[str]:
        return {
            skill_dir.name
            for skill_dir, _ in _kept_skill_dirs(
                local_skill_roots, skills.left_out, skills.dir
            )
        }

    return await asyncio.to_thread(build)


def _held_by_another(lock: Mapping[str, Any], name: str) -> bool:
    """Whether the asset sync may not write over ``name``: the agent installed
    it, or the reconciler links it to a workspace's skill row."""
    from harness.agent.middleware.skills.lock import is_agent_installed, is_linked

    entry = lock.get(name)
    # The lock sits where sandbox code can rewrite it.
    return isinstance(entry, dict) and (is_agent_installed(entry) or is_linked(entry))


async def _carry_held_collisions(
    sandbox: "Sandbox",
    remote_manifest: dict[str, Any] | None,
    local_manifest: dict[str, Any],
) -> bool:
    """Carry the recorded collision stamp into ``local_manifest`` when the
    skills differ from the recorded ones only by it and the names held now
    are exactly the stamped ones; answers whether it did.

    An upload would then skip the same names and write the same stamp, at a
    full skills pass per start, forever. Carried, the delivered names still
    leave those out, and the upload runs again once a name frees, another
    is taken, or a skill changes. One lock read decides it. A name the stamp
    holds for a folder a prune could not take is never held by another, so
    that stamp is never carried: the next sync prunes again.
    """
    remote = ((remote_manifest or {}).get("modules") or {}).get("skills") or {}
    local = local_manifest["modules"]["skills"]
    collisions = remote.get("collisions")
    stamped = remote.get("version")
    # The manifest sits where sandbox code can rewrite it, and anything this
    # check cannot read means upload, never a failed sync.
    if (
        not isinstance(collisions, list)
        or not collisions
        or not all(isinstance(name, str) for name in collisions)
        or not isinstance(stamped, str)
        or remote.get("base_version") != local["version"]
    ):
        return False
    try:
        lock = await sandbox._download_skills_lock()
    except Exception:
        return False
    if not lock:
        return False
    held = {name for name in local.get("skills", {}) if _held_by_another(lock, name)}
    if held != set(collisions):
        return False
    local.update(version=stamped, base_version=local["version"], collisions=collisions)
    if sandbox._skills_manifest is None:
        # The upload this replaces folds the agent's own skills in from the
        # lock; this read has them, so nothing reads it twice.
        sandbox._build_complete_skills_cache(local, {"skills": lock})
    return True


def stamp_undelivered(local_manifest: dict[str, Any], names: set[str]) -> None:
    """Fold the names a skills pass left undelivered into the version it
    writes, so the next sync's freshly computed version (which never carries
    ``collisions``) differs and retries; ``_carry_held_collisions`` spares
    that retry while the only reason is a name another still holds."""
    if not names:
        return
    mod = local_manifest["modules"]["skills"]
    key = ",".join(sorted(names))
    mod["collisions"] = sorted(names)
    mod["base_version"] = mod["version"]
    mod["version"] = hashlib.sha256(f"{mod['version']}|collisions:{key}".encode()).hexdigest()


async def _download_skills_lock(sandbox: "Sandbox") -> dict[str, Any] | None:
    """Download and parse the existing skills-lock.json from sandbox.

    Returns parsed skill entries dict, or None if missing/corrupt.
    """
    from harness.agent.middleware.skills.lock import LOCK_FILENAME, parse_skills_lock

    lock_path = f"{sandbox.layout.skills}/{LOCK_FILENAME}"
    assert sandbox.runtime is not None
    try:
        raw = await sandbox.adownload_file_bytes(lock_path)
        if raw:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            return parse_skills_lock(text)
    except Exception:
        logger.debug("No existing skills-lock.json (fresh sandbox or error)")
    return None


def _build_complete_skills_cache(
    sandbox: "Sandbox",
    skills_mod: dict[str, Any],
    merged_lock: dict[str, Any],
) -> None:
    """Merge user-installed skills from lock file into the skills manifest cache.

    This ensures known_skills in agent.py includes both platform and
    user-installed skills, eliminating per-message downloads.
    """
    from harness.agent.middleware.skills.lock import lock_entry_to_skill_metadata

    all_skills = dict(skills_mod.get("skills", {}))

    skills_base = sandbox.layout.skills
    lock_skills = merged_lock.get("skills", {})
    for name, entry in lock_skills.items():
        if entry.get("owner") == "user" and name not in all_skills:
            skill_path = f"{skills_base}/{name}/SKILL.md"
            meta = lock_entry_to_skill_metadata(entry, skill_path)
            all_skills[name] = dict(meta)

    sandbox._skills_manifest = {**skills_mod, "skills": all_skills}


def _manifest_baselines(
    remote_manifest: dict[str, Any] | None, existing_lock: Mapping[str, Any] | None
) -> dict[str, dict[str, Any]]:
    """What the last sync's manifest says it delivered at each name whose
    ledger entry does not record it (an entry from before the ledger did):
    the file hashes and executable paths the computer hashes a baseline
    from, by its own rule."""
    remote = ((remote_manifest or {}).get("modules") or {}).get("skills") or {}
    lock = existing_lock or {}
    return {
        name: record
        for name, record in _skill_records(remote).items()
        if not (isinstance(lock.get(name), dict) and lock[name].get("deliveredTreeHash"))
    }


def _skill_records(module: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """A skills module's files by skill: ``{name: {"files": {relpath:
    sha256}, "executable": [relpath]}}``, the record the computer hashes a
    delivered tree from. The computer's copy of the manifest is any code's
    to write: one whose modes are not a list of paths gives no records, as
    a sync that raised on it would never write the file again. One from
    before modes were recorded has no ``executable`` and none executable."""
    files = module.get("files")
    if not isinstance(files, dict):
        return {}
    executable = module.get("executable", [])
    if not isinstance(executable, list) or not all(isinstance(p, str) for p in executable):
        return {}
    executable = set(executable)
    out: dict[str, dict[str, Any]] = {}
    for path, sha in files.items():
        name, _, rel = str(path).partition("/")
        if not rel or not isinstance(sha, str):
            continue
        record = out.setdefault(name, {"files": {}, "executable": []})
        record["files"][rel] = sha
        if path in executable:
            record["executable"].append(rel)
    return out


async def deliver_skills(
    sandbox: "Sandbox",
    skill_roots: list[str],
    *,
    module: dict[str, Any],
    remote_manifest: dict[str, Any] | None,
    skills: SkillDelivery,
) -> set[str]:
    """The skills pass: prune what is no longer served, then upload and
    install ``module``. Returns the names it left undelivered, for
    :func:`stamp_undelivered`."""
    local_skill_names = await _collect_local_skill_names(skill_roots, skills)
    # One lock read, shared by the prune and the upload.
    existing_lock = await sandbox._download_skills_lock()
    baselines = _manifest_baselines(remote_manifest, existing_lock)
    held = await sandbox._prune_remote_skills(
        local_skill_names, existing_lock=existing_lock, baselines=baselines
    )
    undelivered = set(held or ())
    if module.get("files"):
        merged_lock, collisions = await sandbox._upload_skills(
            skill_roots,
            manifest=module,
            existing_lock=existing_lock,
            skills=skills,
            baselines=baselines,
        )
        undelivered |= collisions
        if merged_lock:
            sandbox._build_complete_skills_cache(module, merged_lock)
    return undelivered


async def _prune_remote_skills(
    sandbox: "Sandbox",
    local_skill_names: set[str],
    *,
    existing_lock: dict[str, Any] | None = None,
    baselines: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Prune stale server-authoritative skills, protecting agent-installed ones.

    Safe default: if lock is unavailable or a skill has no lock entry,
    it is preserved to prevent data loss on transient failures. The delete
    runs in one script under the tier's flock, which checks the ledger again
    and sets an edited skill aside before it goes. Returns the names whose
    folders could not be taken, which keep their entries.
    """
    from harness.agent.middleware.skills.lock import is_agent_installed, is_linked

    if existing_lock is None:
        # Every entry would be preserved below, so the listing buys nothing;
        # on a new sandbox this is the usual case.
        return []
    assert sandbox.runtime is not None
    skills_base = sandbox.layout.skills
    entries = await sandbox.als_directory(skills_base)
    if not entries:
        return []

    names_to_remove: list[str] = []
    for entry in entries:
        name = entry.get("name")
        if not name:
            continue
        if not entry.get("is_dir", False):
            continue
        if name in local_skill_names:
            continue  # Current platform skill — will be re-uploaded

        # Unknown skill — check lock for ownership
        lock_entry = existing_lock.get(name)
        if lock_entry is None:
            # Not in lock — unknown origin, preserve (safe default)
            continue
        if is_agent_installed(lock_entry):
            # Agent-installed — no server-side source of truth, never prune
            logger.debug("Preserving agent-installed skill", skill=name)
            continue
        if is_linked(lock_entry):
            # Two-way synced workspace skill — the reconciler is its sole
            # writer/pruner; a disabled linked row keeps its files on purpose.
            logger.debug("Preserving linked workspace skill", skill=name)
            continue
        # Platform or server-managed skill no longer in local set — stale
        # (deleted or disabled server-side), prune it
        names_to_remove.append(name)

    if not names_to_remove:
        return []

    # Inline: skill_sync imports the skills lock module, whose package imports
    # Sandbox, which imports this module.
    from .skill_sync import prune_delivered_skills

    removed, held = await prune_delivered_skills(
        sandbox, names_to_remove, base=skills_base, baselines=baselines
    )
    logger.info(
        "Pruned stale platform skills from sandbox",
        removed=len(removed),
        sandbox_root=skills_base,
    )
    if held:
        logger.warning("Stale skills could not be pruned; the next sync retries", skills=held)
    return held


async def _upload_skills(
    sandbox: "Sandbox",
    local_skills_dirs: list[str],
    *,
    manifest: dict[str, Any] | None = None,
    existing_lock: dict[str, Any] | None = None,
    skills: SkillDelivery = _NO_SKILLS,
    baselines: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[dict[str, Any] | None, set[str]]:
    """Upload skill files from local filesystem to sandbox.

    Uses a two-pass approach to fix override precedence:
    - Pass 1 (local I/O only): Walk all sources, later sources overwrite earlier
      ones for the same skill_name — each skill appears exactly once.
    - Pass 2 (sandbox I/O): one archive unpacked into a staging dir, then one
      exec that swaps each staged dir into place and merges the lock.

    Args:
        local_skills_dirs: Host directories, in precedence order. Every one
            lands in the sandbox's skills folder.
        manifest: Pre-computed skills manifest. If None, computed from local_skills_dirs.
        existing_lock: Previously downloaded lock entries, or None for fresh sandbox.
        skills: The user's part of the delivery.
        baselines: What the last manifest delivered, for ledger entries with
            no record of it (``skill_sync.install_staged_skills``).

    A file the manifest names ``executable`` lands 0755, every other 0644; a
    skill it names ``readonly`` lands read-only.

    Returns:
        ``(merged_lock_or_None, collisions)`` — the merged lock file dict if
        lock entries were written, plus the names skipped because
        agent-installed or two-way-synced content occupies them (the caller
        folds these into the module version so the skipped upload retries).
    """

    assert sandbox.runtime is not None

    if manifest is None:
        manifest = await sandbox._compute_skills_module(list(local_skills_dirs), skills)

    if not manifest.get("files"):
        logger.debug("No skills found; skipping upload")
        return None, set()

    # ── Pass 1: Planning (local I/O only) ──
    # For each skill, the files of the *last* source that provides it, the
    # one the manifest hashed, with the modes it recorded.
    @dataclass
    class _SkillPlan:
        files: list[tuple[Path, str, int]] = field(default_factory=list)
        subdirs: set[str] = field(default_factory=set)

    final_skills: dict[str, _SkillPlan] = {}
    executable = set(manifest.get("executable") or ())

    def _plan_all() -> None:
        for skill_dir, _ in _kept_skill_dirs(local_skills_dirs, skills.left_out, skills.dir):
            plan = _SkillPlan()
            for fp in _skill_files(skill_dir):
                rel = fp.relative_to(skill_dir)
                mode = 0o755 if f"{skill_dir.name}/{rel.as_posix()}" in executable else 0o644
                plan.files.append((fp, rel.as_posix(), mode))
                if len(rel.parts) > 1:
                    plan.subdirs.add(rel.parent.as_posix())
            # Later source overwrites earlier for same skill_name
            final_skills[skill_dir.name] = plan

    await asyncio.to_thread(_plan_all)
    # Every source lands in the one shared folder; planning above already
    # collapsed a name to a single source on that assumption.
    sandbox_base = sandbox.layout.skills

    # Never write over content this path does not own: a planned skill whose
    # name an agent-installed or reconciler-linked skill already occupies is
    # skipped this cycle (the caller version-stamps the collision so it
    # retries once the name frees up). Same predicate pair as the prune side.
    if existing_lock:
        collisions = {
            name for name in final_skills if _held_by_another(existing_lock, name)
        }
    else:
        # No lock means either a fresh sandbox or a failed read, and the two
        # are indistinguishable here. Ownership is unknowable, so every name
        # already on disk is treated as owned by someone else. A fresh sandbox
        # has no dirs and uploads everything; a failed read defers to the next
        # pass rather than writing over an agent's files. Prune takes the same
        # posture on the same signal.
        #
        # The trade is deliberate: a sandbox whose lock was deleted outright
        # stops refreshing its platform skills until it is recreated, because
        # every name it holds now reads as foreign. Stale skills that log a
        # warning every pass beat silently overwriting an agent's own files on
        # a transient download failure.
        existing_dirs = {
            e.get("name")
            for e in (await sandbox.als_directory(sandbox_base) or [])
            if e.get("is_dir")
        }
        collisions = {name for name in final_skills if name in existing_dirs}
    if collisions:
        for name in collisions:
            del final_skills[name]
        # One line, not one per name: an unreadable lock makes every skill on
        # disk collide at once, and thirty identical warnings bury the flag
        # that says which of the two branches produced them.
        logger.warning(
            "Skill upload skipped: the names are occupied by content this path "
            "cannot prove it owns",
            skills=sorted(collisions),
            count=len(collisions),
            lock_read=bool(existing_lock),
        )

    if not final_skills:
        logger.debug("No skills to upload after planning")
        return None, collisions

    # Authoritative lock entries (platform + managed) from the manifest.
    # Collision-skipped names stay OUT: their files are not written, so the
    # lock must keep claiming the agent-installed entry, not the server one.
    platform_entries = {}
    for skill_name, skill_meta in manifest.get("skills", {}).items():
        if skill_name in collisions:
            continue
        lock_entry = skill_meta.get("lock_entry")
        if lock_entry:
            platform_entries[skill_name] = lock_entry

    # ── Pass 2: Execute (minimal sandbox I/O) ──
    # Stage, then swap. A workspace link pass, on any worker, prunes every
    # link the shared folder does not serve, so clearing a live dir before
    # its upload would cost every workspace its link to that skill for the
    # seconds the upload takes. The new bytes land in a hidden staging dir on
    # the same filesystem and replace the live ones by rename. Every
    # surviving name is either lock-verified as ours or absent from the
    # sandbox, so the swap only ever displaces a dir this path is rewriting.

    # Inline for the reason _prune_remote_skills gives.
    from .skill_sync import install_staged_skills

    staging = f"{sandbox_base}/.staging/sync-{token_hex(8)}"
    try:
        # 1. Every staged skill dir and file in one archive upload and one
        # unpack: no race, since planning collapsed duplicates
        staged_dirs: set[str] = set()
        for name, plan in final_skills.items():
            staged_dirs.add(f"{staging}/{name}")
            staged_dirs.update(f"{staging}/{name}/{d}" for d in plan.subdirs)
        await upload_tree(
            sandbox,
            [
                (fp, f"{staging}/{name}/{rel}", mode)
                for name, plan in final_skills.items()
                for fp, rel, mode in plan.files
            ],
            dirs=sorted(staged_dirs),
        )

        # 2. One exec swaps every staged dir into place and merges the lock,
        # both under the same .skills-sync.flock the reconciler holds for its
        # passes. The merge is a fresh read-merge-write inside the sandbox: a
        # host-side merge over `existing_lock` would be a snapshot taken
        # before the multi-second prune/upload above, and writing it blind
        # would silently drop anything the reconciler committed in between
        # (whose next prune pass could then delete content the lock should
        # have protected).
        merged, lock_skipped = await install_staged_skills(
            sandbox,
            staging,
            final_skills,
            platform_entries,
            base=sandbox_base,
            readonly=manifest.get("readonly") or (),
            baselines={n: b for n, b in (baselines or {}).items() if n in final_skills},
            incoming={
                n: r for n, r in _skill_records(manifest).items() if n in final_skills
            },
        )
    except Exception:
        # The install removes its staging dir itself; this covers a failure
        # before or during it. A leftover is swept once it is an hour old.
        try:
            await sandbox._exec_call(
                f"rm -rf {shlex.quote(staging)}",
                retry_policy=RetryPolicy.SAFE,
            )
        except Exception:
            logger.debug("Could not remove skill staging dir", staging=staging)
        raise

    if lock_skipped:
        # Claimed agent/linked since the collision check, or an edit that
        # could not be set aside: the claim keeps its bytes and its entry.
        # Folded into the collisions so the caller's version stamp retries
        # the name.
        logger.warning(
            "Skill upload ceded to concurrent claims or unkept edits",
            skills=sorted(lock_skipped),
        )
        collisions = collisions | set(lock_skipped)

    logger.debug(
        "Uploaded skills to sandbox",
        skill_count=len(final_skills),
        file_count=len(manifest.get("files", {})),
        platform_count=len(platform_entries),
        user_count=sum(
            1 for e in merged["skills"].values() if e.get("owner") == "user"
        ),
    )
    return dict(merged), collisions
