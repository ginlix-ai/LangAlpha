"""Setting right the disk an earlier move kept, before a backup is laid on it.

What that move left behind is on this disk alone, so nothing here removes it,
and every step can run again after a try cut short.

One file of the ComputerManager split; see the package __init__.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Collection, Mapping
from typing import Any, Optional

from src.server.database.workspace_file import get_file_metadata_for_sync
from src.server.services.persistence.repos import repo_of
from src.server.services.persistence.transfer import (
    DEFERRED_LEDGER,
    DEFERRED_MARKER,
    SYNC_MARKER_NAME,
    ScanEntry,
    is_deferred,
    scan_workspace,
)

# Where a folder waits while the names are set right.
_ASIDE = "_internal/move-back"
# What a file left behind is called where the backup holds an older one.
_KEPT_SUFFIX = ".kept"
_RM_BATCH = 200


# ``$a`` is where folders wait. ``$1`` is a workspace, ``$2`` its folder when the
# earlier move left the disk and ``$3`` its folder now, each empty where it had
# or has none. ``<workspace>.at`` says where a try has put its folder since.
_PUT_FOLDERS = r"""
where() { if [ -e "$a/$1.at" ]; then cat "$a/$1.at"; else printf %s "$2"; fi; }
lift() {
  f=$(where "$1" "$2")
  [ -e "$a/$1" ] || [ "$f" = "$3" ] || [ -z "$f" ] || [ ! -e "./$f" ] || mv "./$f" "$a/$1"
}
put() {
  if [ ! -e "$a/$1" ] && [ "$(where "$1" "$2")" = "$3" ]; then return 0; fi
  if [ -n "$3" ] && [ -e "./$3" ]; then
    w="$a/$1.was"; while [ -e "$w" ]; do w="$w.1"; done
    mv "./$3" "$w"
  fi
  printf %s "$3" > "$a/$1.at"
  if [ -n "$3" ] && [ -e "$a/$1" ]; then mv "$a/$1" "./$3"; fi
}
"""


async def set_kept_folders(
    runtime: Any, root: str, then: Mapping[str, str], now: Mapping[str, str], *, since: str
) -> None:
    """Give each folder on a kept disk its workspace's present name. One
    whose workspace has gone stays aside, so no other reads it as its own.
    What else is under a workspace's name is no workspace's and in no backup,
    and goes aside too. ``mv`` copies where the disk cannot rename.

    A try cut short is carried on from where it got, under the names of the
    day: every folder is lifted out of the way before any is put down, and
    where it goes is written first. The record is this kept disk's own
    (``since``).
    """
    aside = f"{root}/{_ASIDE}/{re.sub(r'[^0-9A-Za-z]', '', since)}"
    folders = [
        " ".join(shlex.quote(v) for v in (ws, then.get(ws, ""), now.get(ws, "")))
        for ws in dict.fromkeys((*then, *now))
    ]
    script = "\n".join([
        f"set -e; cd {shlex.quote(root)}; a={shlex.quote(aside)}; mkdir -p \"$a\"",
        _PUT_FOLDERS,
        *(f"lift {f}" for f in folders),
        *(f"put {f}" for f in folders),
    ])
    result = await runtime.exec(script, timeout=600)
    if result.exit_code != 0:
        raise RuntimeError(f"could not rename the kept folders: {result.stderr or result.stdout}")


def _with_folders(path: str) -> list[str]:
    """``path`` and every folder it is in."""
    parts = path.split("/")
    return ["/".join(parts[: i + 1]) for i in range(len(parts))]


def _within(path: str, kept: Collection[str]) -> bool:
    return any(p in kept for p in _with_folders(path))


async def clear_old_files(
    sandbox: Any, layout: Any, workspace_id: str, keep: set[str],
    *, unread_since: Optional[float] = None,
) -> None:
    """Remove what the kept folder holds and its workspace's backup does
    not, and what says a restore was done, without which it lays every file.
    What the earlier move left behind stays: beside the backup's, under a name
    of its own, where that holds an older one from before it could not be
    saved; a folder keeps all that is in it. ``unread_since`` is when the
    backup was made that the earlier move went from without reading this disk:
    whatever changed here after it, or is not what the backup has, was left
    behind too."""
    backed_up = await get_file_metadata_for_sync(workspace_id)
    scan = await scan_workspace(
        sandbox, {}, max_file_bytes=None, layout=layout, hash_files=False, max_history_bytes=None
    )
    # A repository is laid whole, so its files are never weighed one by one.
    entries = [e for e in scan.entries if repo_of(e.path) is None]
    there = {e.path: e for e in entries if e.kind != "dir"}
    repos = {repo for p in backed_up if (repo := repo_of(p))}
    repos_here = {repo for e in scan.entries if (repo := repo_of(e.path))}

    def as_backed_up(e: ScanEntry) -> bool:
        return e.path in backed_up and backed_up[e.path]["kind"] == e.kind

    if unread_since is not None:
        # A file grown past what a backup takes keeps its old row there, so
        # the backup's own time says nothing of it, and its size does.
        keep = keep | repos | repos_here | {
            p for p, e in there.items()
            if not as_backed_up(e)
            or e.mtime_ns / 1e9 > unread_since
            or (e.kind == "file" and e.size != backed_up[p]["file_size"])
        }

    laid = {folder for p in backed_up for folder in _with_folders(p)}
    taken = [p for p in laid if _KEPT_SUFFIX in p]

    async def set_beside(path: str) -> None:
        beside = f"{path}{_KEPT_SUFFIX}"
        # Clear of the longer names the script goes on to as well.
        while any(p == beside or p.startswith(f"{beside}.") for p in taken):
            beside += ".1"
        at, to = shlex.quote(layout.join(path)), shlex.quote(layout.join(beside))
        result = await sandbox.runtime.exec(
            f"[ -e {at} ] || [ -L {at} ] || exit 0; to={to}; "
            f'while [ -e "$to" ]; do to="$to.1"; done; mv {at} "$to"',
            timeout=300,
        )
        if result.exit_code != 0:
            raise RuntimeError(f"could not keep {path!r}: {result.stderr or result.stdout}")

    async def on_each(command: str, paths: list[str]) -> None:
        for i in range(0, len(paths), _RM_BATCH):
            named = " ".join(shlex.quote(layout.join(p)) for p in paths[i : i + _RM_BATCH])
            result = await sandbox.runtime.exec(command.format(named), timeout=300)
            if result.exit_code != 0:
                raise RuntimeError(f"could not clear old files: {result.stderr or result.stdout}")

    for path in sorted(keep & laid):
        await set_beside(path)
    # An earlier try may have moved over the folder it is in.
    beside = tuple(f"{folder}{_KEPT_SUFFIX}" for p in keep for folder in _with_folders(p))
    # The pass that brings evicted results and scratchpads back leaves alone
    # any path that is there, so an older one has to go first.
    old = [
        p for p, e in there.items()
        if (not as_backed_up(e) or is_deferred(p))
        and not _within(p, keep) and not (beside and p.startswith(beside))
    ]
    # Whole: a branch or an object gone since would otherwise stand beside the
    # newer ones, and so would the history of a project deleted since.
    old += sorted(
        r for r in repos | repos_here
        if not _within(r, keep) and not (beside and r.startswith(beside))
    )
    await on_each("rm -rf -- {}", [*old, DEFERRED_LEDGER, DEFERRED_MARKER, SYNC_MARKER_NAME])
    # A folder that is gone since, or is a file now, goes once it is empty.
    # One that still holds something, and stands where a file goes, moves over.
    gone = [
        e.path for e in entries
        if e.kind == "dir" and not as_backed_up(e) and not _within(e.path, keep)
    ]
    await on_each("rmdir -- {} 2>/dev/null || :", sorted(gone, key=len, reverse=True))
    for path in gone:
        if path in backed_up:
            await set_beside(path)
