"""Standalone workspace overlay reconciliation, also run on remote computers."""

import errno
import fcntl
import hashlib
import json
import os
import shutil
import sys
import time
import uuid
from pathlib import Path
from typing import Optional, TypedDict


class OverlayArgs(TypedDict):
    ledger: str
    lock: str
    claim: str
    toolVersion: Optional[str]
    expectedPublication: Optional[str]
    root: str
    dirName: str
    servers: dict
    serverFiles: Optional[list[str]]
    held: list[str]
    unionTools: str
    unionDocs: str
    wsTools: str
    wsDocs: Optional[str]
    wsKeep: list[str]
    wsDocsKeep: list[str]
    wsConfigPath: str
    wsConfig: dict
    expectedDocs: dict[str, list[str]]
    readOnlyHints: dict[str, list[str]]
    renderedHints: dict[str, list[str]]
    links: list[list[str]]
    legacyClient: str


def fail(msg):
    print(json.dumps({"status": "error", "error": msg}))
    sys.exit(1)


def acquire_flock(lock, *, settle_until=None):
    # Reconnect skips initial directory setup. The first upload may still
    # be staged when we take the lock that protects publication.
    parent = Path(lock).parent
    if parent.is_symlink() or parent.parent.is_symlink() or Path(lock).is_symlink():
        raise ValueError("Invalid tool lock path")
    parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock, "a")
    deadline = settle_until if settle_until is not None else time.monotonic() + 30
    while True:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except BlockingIOError:
            if time.monotonic() > deadline:
                fh.close()
                if settle_until is not None:
                    fail("Publication outcome unknown after waiting for the original install")
                fail("union flock timeout")
            time.sleep(0.2)


def read_ledger(path):
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"Invalid tool ledger at {path}")
    return data


def write_json(path, data, *, private=False):
    tmp = Path(f"{path}.{uuid.uuid4().hex}.tmp")
    try:
        with tmp.open("x", encoding="utf-8") as fh:
            if private:
                os.fchmod(fh.fileno(), 0o600)
            json.dump(data, fh, sort_keys=True)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def dead_claims(dirs, root, current):
    """Claims whose workspace folder is gone from this computer.

    A deleted project takes its folder with it, so the folder is the only
    liveness signal available in here -- and without one a claim outlives every
    workspace that could retract it, because a sync can only speak for itself.
    A claim with no recorded folder predates this key and is kept: unknowable
    is not the same as dead. The worst case of a false positive is a sibling
    re-adding its own claim on its next sync.
    """
    dead = set()
    for claim, dir_name in dirs.items():
        if claim == current or not dir_name:
            continue
        if not os.path.isdir(os.path.join(root, dir_name)):
            dead.add(claim)
    return dead


def merge_ledger(ledger, *, root, claim, dir_name, servers, held):
    """Fold this workspace's server set into the computer's union.

    The claim list is what makes the union safe to sweep: a workspace syncing
    its own set must not delete wrappers a sibling still imports, and a server
    the user removed must not linger forever either. Each entry carries the
    server's client config so the union client keeps one for a sibling's
    server between syncs.
    """
    old_claims = {}
    for name, holders in (ledger.get("claims") or {}).items():
        if isinstance(holders, list):
            old_claims[name] = [c for c in holders if isinstance(c, str)]
    old_entries = {}
    for name, entry in (ledger.get("servers") or {}).items():
        if isinstance(entry, dict):
            old_entries[name] = entry
    old_dirs = {}
    for owner, folder in (ledger.get("dirs") or {}).items():
        if isinstance(folder, str):
            old_dirs[owner] = folder
    dirs = dict(old_dirs)
    dirs[claim] = dir_name
    retracted = dead_claims(dirs, root, claim) | {claim}
    claims = {}
    for name, holders in old_claims.items():
        # A held server keeps this workspace's claim, and so the wrapper and
        # entry a worker that reached it installed.
        kept = sorted(
            set(holders) - (retracted - {claim} if name in held else retracted)
        )
        if kept:
            claims[name] = kept
    for name in servers:
        claims[name] = sorted(set(claims.get(name, ())) | {claim})
    orphaned = sorted(set(old_claims) - set(claims))
    entries = {}
    for name in sorted(claims):
        entries[name] = servers.get(name) or old_entries.get(name) or {}
    executable_keys = (
        "command",
        "args",
        "env",
        "env_keys",
        "url",
        "headers",
        "transport",
        "untrusted",
        "relay_bound",
        "relay_timeout",
        "credential_files",
        "auth",
        "concurrent_calls",
    )
    old_executable = {
        name: {key: entry.get(key) for key in executable_keys if key in entry}
        for name, entry in old_entries.items()
    }
    executable = {
        name: {key: entry.get(key) for key in executable_keys if key in entry}
        for name, entry in entries.items()
    }
    holders = set()
    for owners in claims.values():
        holders.update(owners)
    dirs = {claim: dirs[claim] for claim in sorted(holders) if claim in dirs}
    version = int(ledger.get("union_version") or 0)
    if claims != old_claims or entries != old_entries or dirs != old_dirs:
        version += 1
    if "config_version" in ledger:
        config_version = int(ledger.get("config_version") or 0)
    else:
        config_version = int(ledger.get("union_version") or 0)
    if executable != old_executable:
        config_version += 1
    merged = {
        "schema_version": 1,
        "union_version": version,
        "config_version": config_version,
        "claims": {name: claims[name] for name in sorted(claims)},
        "dirs": dirs,
        "servers": entries,
        "tool_versions": {
            claim: version
            for claim, version in (ledger.get("tool_versions") or {}).items()
            if claim in dirs
        },
    }
    return merged, orphaned


def remove(path):
    """Delete a file, a link or a whole tree; True when something went.

    Another writer on the computer can take the path first (ENOENT) or drop a
    file into a tree mid-delete (ENOTEMPTY). Neither is this pass failing, so
    both report what is on disk instead of ending the sync.
    """
    try:
        if os.path.islink(path) or os.path.isfile(path):
            os.unlink(path)
            return True
        if os.path.isdir(path):
            shutil.rmtree(path)
            return True
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ENOTEMPTY):
            return not os.path.lexists(path)
        fail("cannot remove %s: %s" % (path, exc))
    return False


def listdir(path):
    try:
        return sorted(os.listdir(path))
    except FileNotFoundError:
        return []
    except OSError as exc:
        fail("cannot list %s: %s" % (path, exc))


def prune_server_files(args, ledger):
    """Retire old launchers under the same lock as the replacement config."""
    names = args.get("serverFiles")
    if names is None:
        return
    folder = Path(args["root"], "mcp_servers")
    if folder.is_symlink():
        raise ValueError("Invalid MCP server directory")
    keep = set(names) | {".mcp_manifest.json", ".sandbox_manifest.json"}
    # An older entry point still claimed by a sibling may import shared
    # runtime modules even when this workspace no longer ships any.
    retained = {
        Path(arg).name
        for entry in ledger["servers"].values()
        for arg in entry.get("args") or ()
        if isinstance(arg, str) and Path(arg).parent == folder
    } - keep
    for name in listdir(folder):
        if retained and (name in retained or name.startswith("_")):
            continue
        path = folder / name
        if name not in keep and (path.is_symlink() or path.is_file()):
            path.unlink(missing_ok=True)


def prune_union(orphaned, *, union_tools, union_docs, expected, legacy_client):
    """Drop what lost its last claim, plus docs for tools no longer exposed."""
    gone = []
    for name in orphaned:
        paths = [os.path.join(union_docs, name)]
        if name.casefold() != "__init__":
            paths.append(os.path.join(union_tools, name + ".py"))
        for path in paths:
            if remove(path):
                gone.append(path)
    # Inside a server this workspace does own, capability consent can withdraw
    # individual tools. The wrapper module is rewritten whole, the doc
    # directory is not, and the tool guide sends the agent here to find out
    # what a server can do -- so a doc left behind is the agent reading that it
    # can place live orders and telling the user so, on a connection whose
    # owner declined exactly that.
    for name, docs in expected.items():
        server_docs = os.path.join(union_docs, name)
        keep = set(docs)
        for entry in listdir(server_docs):
            if entry.endswith(".md") and entry not in keep:
                path = os.path.join(server_docs, entry)
                if remove(path):
                    gone.append(path)
    # The client moved to _internal/src so the wrappers can import it by an
    # absolute name; the copy beside them is unreachable.
    if remove(legacy_client):
        gone.append(legacy_client)
    # _internal/vaults, the per-workspace vault files of the version before
    # every workspace read the root one, stays: that version keeps serving
    # this computer until its last turn drains, and reads them. The release
    # after this one removes the directory here.
    return gone


def sweep_overlay(args, held):
    """Withdraw from this workspace what it no longer enables.

    The enforcing half: a server this workspace stopped enabling loses its
    symlink and its docs here even though the union keeps them for a sibling.
    """
    keep = set(args["wsKeep"]) | {name + ".py" for name in held}
    docs_keep = set(args["wsDocsKeep"]) | held
    gone = []
    entries = listdir(args["wsTools"])
    for entry in entries:
        # A case-preserving volume may keep the old link's spelling when
        # __init__.py replaces it. A distinct Linux wrapper still goes.
        if entry in keep or (
            entry.casefold() == "__init__.py" and "__init__.py" not in entries
        ):
            continue
        path = os.path.join(args["wsTools"], entry)
        if remove(path):
            gone.append(path)
    if args["wsDocs"]:
        for entry in listdir(args["wsDocs"]):
            if entry in docs_keep:
                continue
            path = os.path.join(args["wsDocs"], entry)
            if remove(path):
                gone.append(path)
    return gone


def held_view(path, held):
    """What this workspace's config already enables among the held servers."""
    try:
        with open(path, encoding="utf-8") as fh:
            servers = json.load(fh).get("servers")
    except (OSError, ValueError, AttributeError):
        return {}
    if not isinstance(servers, dict):
        return {}
    return {name: servers[name] for name in held if name in servers}


def link_overlay(ws_docs, links):
    """Point this workspace's tool package at the union's wrappers and docs."""
    if ws_docs:
        os.makedirs(ws_docs, exist_ok=True)
    for link, target in links:
        # A symlink planted over a real directory of the same name lands
        # inside it, so an older overlay's copied doc tree has to go first.
        remove(link)
        try:
            os.symlink(target, link)
        except OSError as exc:
            fail("cannot link %s -> %s: %s" % (link, target, exc))
    return len(links)


def unclaimed_files(args, claims, files, deferred, track):
    """Remember additions that a failed first install has no claim to retract."""
    pending = {name: dict(entries) for name, entries in deferred.items()}
    for name, docs in args["expectedDocs"].items():
        if name in claims:
            continue
        paths = [Path(args["unionTools"], name + ".py")]
        paths.extend(Path(args["unionDocs"], name, doc) for doc in docs)
        for path in paths:
            # The journal can outlive a crash before the first rename. Matching
            # bytes on a pre-existing path are no proof we created that file.
            relative = str(path.relative_to(args["root"]))
            digest = files[relative][0]
            records = pending.setdefault(name, {}).setdefault(path.name, [])
            record = track(relative, digest)
            if record not in records:
                records.append(record)
    return pending


def pending_regular_file(root, path):
    # Inspect ancestors from the root down. Never stat a link's target.
    current = root
    for part in path.relative_to(root).parts:
        current /= part
        if current.is_symlink():
            return False
    return current.is_file()


def discard_unclaimed(args, previous):
    """Never remove a sibling's wrapper or unrelated files in its docs folder."""
    deferred = {}
    for name, files in previous.get("pending_files", {}).items():
        if name in previous.get("claims", {}):
            continue
        if not name or name in (".", "..") or "/" in name:
            raise ValueError("Invalid pending server")
        for filename, records in files.items():
            if isinstance(records, str):  # Older ledgers recorded a single hash.
                records = [records]
            if not isinstance(records, list):
                continue
            if filename == name + ".py":
                path = Path(args["unionTools"], filename)
            elif "/" not in filename and filename.endswith(".md"):
                path = Path(args["unionDocs"], name, filename)
            else:
                raise ValueError("Invalid pending tool file")
            try:
                if not pending_regular_file(Path(args["root"]), path):
                    continue
                info = path.lstat()
                records = [
                    item
                    for item in records
                    if isinstance(item, str)
                    or (
                        isinstance(item, list)
                        and len(item) == 4
                        and isinstance(item[3], str)
                        and item[:3] == [info.st_dev, info.st_ino, info.st_mtime_ns]
                    )
                ]
                if not records:
                    continue
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                if any(digest == (r if isinstance(r, str) else r[3]) for r in records):
                    path.unlink()
            except FileNotFoundError:
                continue
            except OSError as exc:
                if not isinstance(exc, PermissionError) and exc.errno != errno.EROFS:
                    raise
                # Retry cleanup on a later install with the original digest.
                deferred.setdefault(name, {})[filename] = records
    return deferred


def wrapper_links(args, ledger, servers, *, require_target=False):
    """Legacy workers relink a server only after rebuilding its wrapper and docs.

    A held server keeps the same link. A newer ledger or a workspace version
    alone cannot distinguish that case from an actual repair.
    """
    root = Path(args["root"])
    tools = Path(args["wsTools"]).relative_to(root / args["dirName"])
    result = {}
    for name in servers:
        links = result[name] = {}
        if not name or "/" in name or name in (".", ".."):
            continue
        for claim in ledger.get("claims", {}).get(name, ()):
            folder = ledger.get("dirs", {}).get(claim)
            if not isinstance(folder, str) or "/" in folder or folder in (".", ".."):
                continue
            link = root / folder / tools / (name + ".py")
            target = Path(args["unionTools"], name + ".py")
            try:
                info = link.lstat()
                if os.readlink(link) == os.path.relpath(target, link.parent) and (
                    not require_target or target.is_file()
                ):
                    if require_target and folder:
                        # A legacy rebuild replaces the wrapper before the docs
                        # link. A sibling can advance the ledger after a crash
                        # between those operations.
                        docs = Path(args["unionDocs"], name)
                        view = root / folder / docs.relative_to(root)
                        if os.readlink(view) != os.path.relpath(docs, view.parent):
                            continue
                        if not docs.is_dir():
                            continue
                    links[claim] = [info.st_dev, info.st_ino, info.st_ctime_ns]
            except OSError:
                continue
    return result


def recover_pending(args, previous, journal):
    # A legacy writer drops our extra keys even when updating an unrelated
    # workspace. A legacy rebuild writes the link, then commits the claim's
    # version in the ledger. A crash between the two is not a repair.
    backup = read_ledger(journal)
    # The rename that commits the ledger consumes its staged file. This
    # evidence survives a legacy writer dropping all our publication fields.
    if "committed" in backup:
        try:
            journal.with_suffix(".next").lstat()
        except FileNotFoundError:
            backup = backup["committed"]
    if "pending_files" in backup:
        previous.setdefault("pending_files", backup["pending_files"])
    pending = backup.get("pending_servers", ())
    if not pending or "pending_servers" in previous:
        return
    before = backup.get("links", {})
    current = wrapper_links(args, previous, pending, require_target=True)
    versions = previous.get("tool_versions", {})
    committed_at = os.stat(args["ledger"]).st_mtime_ns if versions else 0
    previous["pending_servers"] = [
        name
        for name in pending
        if name not in before
        or not any(
            claim != backup.get("relinking")
            and versions.get(claim)
            and identity[2] <= committed_at
            and before[name].get(claim) != identity
            for claim, identity in current[name].items()
        )
    ]
    # A legacy writer can stamp even a held workspace. Do not let a sibling
    # skip reconciliation after this pass restores the publication field.
    for name in previous["pending_servers"]:
        for claim in previous.get("claims", {}).get(name, ()):
            versions.pop(claim, None)


def commit_tools(args, ledger, journal, recovery, remaining):
    # Record both outcomes before the atomic rename. A crash on
    # either side must leave an unambiguous journal for a downgrade.
    committed = {}
    if remaining or ledger.get("pending_files"):
        committed = {
            "pending_files": ledger.get("pending_files", {}),
            "pending_servers": sorted(remaining),
            "links": wrapper_links(args, ledger, remaining),
        }
    staged = journal.with_suffix(".next")
    write_json(staged, ledger, private=True)
    write_json(journal, dict(recovery, committed=committed))
    os.replace(staged, args["ledger"])
    try:
        if committed:
            write_json(journal, committed)
        else:
            journal.unlink(missing_ok=True)
    except OSError as exc:
        print(f"Could not update tool recovery journal: {exc}", file=sys.stderr)


def owner_hints(previous, name, owners, claim, updates):
    """A claim made before hints were recorded endorses no examples."""
    prior = previous.get("read_only_hints", {}).get(name, {})
    current = {owner: prior.get(owner, []) for owner in owners}
    if name in updates:
        current[claim] = updates[name]
    return current


def shared_hints(by_owner):
    """Only publish examples endorsed by every snapshot sharing the files."""
    return set.intersection(*(set(names) for names in by_owner.values())) if by_owner else set()


def record_guidance(args, previous, ledger):
    """Validate staged examples under the union lock before replacing any file."""
    claim = args["claim"]
    versions = ledger["tool_versions"]
    prior = previous.get("rendered_hints", {})
    withdrawn = {}
    hints = {}
    published = {}
    for name, owners in ledger["claims"].items():
        current = owner_hints(previous, name, owners, claim, args.get("readOnlyHints", {}))
        hints[name] = current
        allowed = shared_hints(current)
        if name in args["renderedHints"]:
            rendered = args["renderedHints"][name]
            if rejected := set(rendered) - allowed:
                withdrawn[name] = sorted(rejected)
            published[name] = rendered
        elif name in prior:
            # A held server still serves the last successful render.
            published[name] = prior[name]

        # A receipt covers the workspace's discovery and the shared example
        # selection. Different cached descriptions cannot repair each other.
        if published.get(name) != sorted(allowed):
            for owner in owners:
                versions.pop(owner, None)
        elif published[name] != prior.get(name):
            for owner in owners:
                if owner != claim:
                    versions.pop(owner, None)
    ledger["rendered_hints"] = published
    ledger["read_only_hints"] = hints
    return withdrawn


def sibling_receipts(receipts, root, folder):
    """Keep receipts for the root and sibling folders still on this computer."""
    return {
        key: value
        for key, value in receipts.items()
        if key != folder and (not key or ("/" not in key and os.path.isdir(os.path.join(root, key))))
    }


def reconcile(
    args: OverlayArgs, *, consume=None, publish=None, track=None, files=None, publication=None
):
    """Commit the files, claims and workspace view under the same lock."""
    claim = args["claim"]
    held = set(args["held"])
    with acquire_flock(args["lock"]):
        if consume is not None:
            consume()
        previous = read_ledger(args["ledger"])
        if publish is not None:
            # Fence only this workspace. A sibling may commit independently.
            # Keep a receipt even when the last server was removed.
            folder = args["dirName"]
            publications = previous.get("publications", {})
            if publications.get(folder) != args.get("expectedPublication"):
                fail("Tool installation superseded by another sync")
            refusals = sibling_receipts(previous.get("hint_refusals", {}), args["root"], folder)
        journal = Path(args["ledger"] + ".pending")
        if publish is not None and "publication" not in previous:
            recover_pending(args, previous, journal)
        # A failed refresh can leave a new wrapper with old docs. Withdraw
        # this workspace's view of such a server if discovery cannot rebuild
        # it. A sibling's claim keeps the pending marker until it too syncs.
        interrupted = set(previous.get("pending_servers", ()))
        unavailable = interrupted & held
        held -= unavailable
        ledger, orphaned = merge_ledger(
            previous,
            root=args["root"],
            claim=claim,
            dir_name=args["dirName"],
            servers=args["servers"],
            held=held,
        )
        if args.get("toolVersion") and not unavailable:
            ledger["tool_versions"][claim] = args["toolVersion"]
        else:
            ledger["tool_versions"].pop(claim, None)
        if withdrawn := record_guidance(args, previous, ledger):
            # The archive has been consumed. Record only the latest refusal
            # per folder so a lost reply can recover the exact omissions.
            # Leave the committed publication and workspace fence intact.
            if publish is not None:
                refusals[folder] = {"id": publication, "withdrawn": withdrawn}
                write_json(args["ledger"], dict(previous, hint_refusals=refusals), private=True)
            return {"status": "hints_changed", "withdrawn": withdrawn}
        if publish is not None:
            if refusals:
                ledger["hint_refusals"] = refusals
            # Fence stale writers immediately, but never acknowledge an
            # interrupted publication when a sibling later commits.
            previous["publications"] = sibling_receipts(publications, args["root"], folder)
            previous["publications"][folder] = ":" + publication
            # An interrupted first install may have linked a server just
            # before committing its claim. Keep a held view only if this
            # workspace actually completed the install.
            held = {name for name in held if claim in ledger["claims"].get(name, ())}
            deferred = discard_unclaimed(args, previous)
            pending = unclaimed_files(args, previous.get("claims", {}), files, deferred, track)
            for name, digests in deferred.items():
                if name not in ledger["claims"]:
                    ledger.setdefault("pending_files", {})[name] = digests
            # Any workspace may import a shared wrapper. Only a completed
            # pass can restore the other workspaces' versions.
            refreshed = args["expectedDocs"].keys()
            touched = (refreshed & previous.get("claims", {}).keys()) | set(orphaned)
            inflight = {
                "pending_files": pending,
                "pending_servers": sorted(interrupted | touched),
            }
            recovery = dict(
                inflight,
                links=wrapper_links(args, previous, inflight["pending_servers"]),
            )

            def save_pending():
                write_json(
                    args["ledger"],
                    dict(previous, publication=None, tool_versions={}, **inflight),
                )
                write_json(journal, recovery)

            save_pending()
            ledger["publication"] = publication
            ledger["publications"] = {**previous["publications"], folder: publication}
            remaining = (interrupted - refreshed) & ledger["claims"].keys()
            if remaining:
                ledger["pending_servers"] = sorted(remaining)
            publish(save_pending)

        path = args["wsConfigPath"]
        config = dict(args["wsConfig"])
        config["servers"] = {**held_view(path, held), **(config.get("servers") or {})}
        config["computer_config_version"] = ledger["config_version"]
        write_json(path, config)
        prune_server_files(args, ledger)
        pruned = prune_union(
            orphaned,
            union_tools=args["unionTools"],
            union_docs=args["unionDocs"],
            expected=args["expectedDocs"],
            legacy_client=args["legacyClient"],
        )
        swept = sweep_overlay(args, held)
        if publish is not None and args["links"] and recovery["pending_servers"]:
            # Until the ledger commits, a changed link in this workspace
            # might be our own. Only a sibling can prove a legacy repair.
            recovery["relinking"] = claim
            write_json(journal, recovery)
        linked = link_overlay(args["wsDocs"], args["links"])
        if publish is None:
            write_json(args["ledger"], ledger)
        else:
            commit_tools(args, ledger, journal, recovery, remaining)

    return {
        "status": "ok",
        "unionVersion": ledger["union_version"],
        "configVersion": ledger["config_version"],
        "unionServers": sorted(ledger["claims"]),
        "orphaned": orphaned,
        "pruned": pruned,
        "swept": swept,
        "linked": linked,
    }
