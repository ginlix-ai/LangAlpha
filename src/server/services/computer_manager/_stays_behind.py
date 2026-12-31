"""What a move leaves on a computer because no backup holds it.

Files outside the workspaces and whatever was installed are found by when they
appeared: everything the image came with is older than the sandbox. The time
is the server's record of when this sandbox first ran, not a file on it, since
the image's own files were written at many different times.

One file of the ComputerManager split; see the package __init__.
"""

from __future__ import annotations

import json
import logging
import shlex
from collections.abc import Collection
from typing import Any, Optional

from harness.core.paths import LEGACY_ROOT_DIRS, SandboxLayout

from src.server.services.persistence.transfer import EXCLUDE_DIR_NAMES

logger = logging.getLogger(__name__)

_TIMEOUT_S = 60
#: Names kept of each sort; a client shows a few and counts the others.
_KEPT = 1000
# Caches a tool makes again on its own, which nobody would miss.
_UNREMARKABLE = frozenset({"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"})

# What the server lays outside the workspaces.
_OURS = frozenset(
    {
        path.split("/")[0]
        for name, path in vars(SandboxLayout).items()
        if name.isupper() and isinstance(path, str)
    }
    | set(LEGACY_ROOT_DIRS)
)

_SCRIPT = r"""
import glob, json, os, sys
arg = json.loads(sys.argv[1])
since, root, folders = arg["since"], arg["root"], arg["folders"]
home = os.path.expanduser("~")

def newer(path):
    try:
        return since is not None and os.lstat(path).st_mtime > since
    except OSError:
        return False

def names(path):
    try:
        return sorted(os.listdir(path))
    except OSError:
        return []

packages = set()
if since is not None:
    auto = set()
    try:
        name = None
        for line in open("/var/lib/apt/extended_states"):
            if line.startswith("Package:"):
                name = line.split()[1]
            elif line.startswith("Auto-Installed: 1"):
                auto.add(name)
    except OSError:
        pass
    for path in glob.glob("/var/lib/dpkg/info/*.list"):
        name = os.path.basename(path)[:-5].split(":")[0]
        if name not in auto and newer(path):
            packages.add(name)
    sites = set(p for p in sys.path if p.endswith("-packages"))
    for pattern in ("/usr/lib/python3*/*-packages", "/usr/local/lib/python3*/*-packages",
                    home + "/.local/lib/python3*/*-packages"):
        sites.update(glob.glob(pattern))
    for site in sites:
        for info in glob.glob(glob.escape(site) + "/*.dist-info"):
            # REQUESTED marks what was asked for by name, not pulled in by it.
            if newer(info) and os.path.exists(info + "/REQUESTED"):
                packages.add(os.path.basename(info)[:-10].split("-")[0])
    for tree in ("/usr/lib/node_modules", "/usr/local/lib/node_modules",
                 home + "/.npm-global/lib/node_modules"):
        for name in names(tree):
            if name.startswith("@"):
                packages.update(name + "/" + n for n in names(tree + "/" + name) if newer(tree + "/" + name + "/" + n))
            elif not name.startswith(".") and newer(tree + "/" + name):
                packages.add(name)

outside = []
if since is not None:
    skip = set(arg["skip"])
    for base in dict.fromkeys((home, root, "/opt", "/srv", "/data")):
        for name in names(base):
            path = base + "/" + name
            if name in skip or path == root or (base == root and name in folders):
                continue
            if name in (".config", ".local"):
                outside.extend(path + "/" + n for n in names(path) if n not in skip and newer(path + "/" + n))
            elif newer(path):
                outside.append(path)

left_out = set()
for folder in folders:
    top = root + "/" + folder
    for at, dirs, _ in os.walk(top):
        found = [d for d in dirs if d in arg["left_out"]]
        left_out.update(found)
        deep = at.count("/") - top.count("/") >= 5
        dirs[:] = [] if deep else [d for d in dirs if d not in found and d != ".git"]

print(json.dumps({
    "packages": sorted(packages, key=str.lower),
    "outside": [("~" + p[len(home):]) if p.startswith(home + "/") else p for p in outside],
    "left_out": sorted(left_out),
}))
"""


async def list_what_stays(
    runtime: Any, *, root: str, folders: Collection[str], since: Optional[float]
) -> dict[str, list[str]]:
    """Installed packages, files outside the workspaces and folders a backup
    leaves out, by name. Best effort: a list that could not be made says
    nothing rather than stop a move. ``since`` is None on a machine its owner
    brought, where only the last is looked for: the rest was never a
    workspace's."""
    arg = json.dumps({
        "since": since, "root": root.rstrip("/"), "folders": sorted(folders),
        # A cache is made again wherever it is missed.
        "skip": sorted(_OURS | EXCLUDE_DIR_NAMES), "left_out": sorted(EXCLUDE_DIR_NAMES - _UNREMARKABLE),
    })
    try:
        result = await runtime.exec(
            f"python3 -c {shlex.quote(_SCRIPT)} {shlex.quote(arg)}", timeout=_TIMEOUT_S
        )
        found = json.loads(result.stdout.strip().splitlines()[-1])
        return {k: [str(n) for n in found[k]][:_KEPT] for k in ("packages", "outside", "left_out")}
    except Exception as e:  # noqa: BLE001 - see above
        logger.warning("Could not list what a move leaves behind: %r", e)
        return {}
