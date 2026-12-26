"""Whether the disk can take a runtime install, asked before anything downloads."""

from __future__ import annotations

import re
import shlex
from typing import TYPE_CHECKING

from src.config.ssh_release import RuntimeBundle
from . import _ssh_bootstrap as bootstrap
from ._ssh_shortfall import InstallShort, Shortfall
from ._ssh_transport import Link

if TYPE_CHECKING:
    from .ssh_runtime import SSHRuntime

# What an install takes at its peak beyond its download, in multiples of the
# packed size: a full one on x86_64 measured 4.4 times, or 6.8 where the venv
# may not share uv's copies.
_UNPACKED, _COPIED = 5.0, 7.5
_LOCK_WAIT_S = 60


def room_needed(plan: RuntimeBundle, download: int) -> int:
    packed = sum(
        sum(w.size for w in plan.wheels[a.digest].values()) if a.digest == plan.partial else a.size
        for a in plan.archives
    )
    return download + int(packed * (_COPIED if plan.reuse else _UNPACKED))


# In every split release. Their copies side by side in one index, none from a
# server, are a bundle's: nobody else installs all of these from a folder.
_BUNDLE_MARKS = ("mcp", "httpx", "requests", "tzdata", "pyyaml", "aiohttp")


def room_script(computer: str, need: int) -> str:
    """Prints ``short <free KiB>`` when the disk lacks *need* bytes, after
    giving back what earlier installs left there.

    One that was killed left its unpublished runtime. Every one before the
    bundle had a cache of its own left uv's copy of each wheel in the shared
    one, by the path of a folder long gone. Those copies stay where any
    runtime is linked to the cache by symlinks, which need them.
    """
    marks = " && ".join(f'[ -d "${{x}}{name}" ]' for name in _BUNDLE_MARKS)
    return f"""L="$HOME/{bootstrap.STATE_DIR}"; D="$HOME/{bootstrap.COMPUTERS}/"{shlex.quote(computer)}
mkdir -p "$L"
exec 9>"$L/{bootstrap.LOCK_FILE}"
{bootstrap.LOCK_SH}{bootstrap.TRASH_SH}{bootstrap.GC_SH}
# Another install is using room it will give back, and may be this very one.
lock {_LOCK_WAIT_S} || exit 0
rm -rf "$L"/runtime/*/.install.*
# One prepared for this computer that a failed carry spoiled is no use to it.
# Only the folder goes: whoever prepares next knows the record by its date.
c=; {{ read -r c < "$D/{bootstrap.RUNTIME_RECORD}.full"; }} 2>/dev/null || :
if [ -n "$c" ] && la_ours "$L/runtime/$c" && [ -e "$L/runtime/$c/{bootstrap.CARRY_PENDING}" ] &&
   [ "$(grep -hsxF "$c" "$L"/computers/*/{bootstrap.RUNTIME_RECORD} "$L"/computers/*/{bootstrap.RUNTIME_RECORD}.full | grep -c .)" = 1 ] &&
   ! grep -qsxF "from=$L/runtime/$c" "$L"/runtime/*/{bootstrap.STAMP_FILE}.layers; then
  drop "$L/runtime/$c" || :
fi
la_gc "$L" || :
r=; {{ read -r r < "$D/{bootstrap.RUNTIME_RECORD}"; }} 2>/dev/null || :
uv="$L/runtime/$r/bin/uv"
if [ -n "$r" ] && [ -x "$uv" ] &&
   [ -z "$(find "$L"/venv/lib/python3*/site-packages "$L"/runtime/*/venv/lib/python3*/site-packages -type l -print 2>/dev/null | head -n 1)" ]; then
  old=
  for x in "$L"/cache/uv/wheels-v*/index/*/; do
    {marks} && [ -z "$(find "$x" -name '*.http' 2>/dev/null | head -n 1)" ] || continue
    rm -rf -- "$x"; old=1
  done
  if [ -n "$old" ]; then
    UV_CACHE_DIR="$L/cache/uv" UV_NO_CONFIG=1 timeout 120 "$uv" cache prune >/dev/null 2>&1 || :
  fi
fi
# Others may install while what was collected is still being deleted.
exec 9>&-
wait
free=$(df -Pk "$L" 2>/dev/null | awk 'NR == 2 {{ print $4 }}')
case "$free" in ""|*[!0-9]*) exit 0 ;; esac
[ "$free" -ge {need // 1024} ] || echo "short $free"
"""


async def check_room(runtime: SSHRuntime, link: Link, plan: RuntimeBundle, download: int, timeout: int) -> None:
    """Raises:
    InstallShort: the disk cannot take the install.
    """
    need = room_needed(plan, download)
    out = await runtime._run_transfer(link, room_script(runtime.id, need), timeout=min(timeout, 300))
    if short := re.fullmatch(r"short (\d+)", out.strip()):
        free = int(short[1]) * 1024
        raise InstallShort(Shortfall(
            "space",
            f"Not enough free space on the disk: setting up Python needs about "
            f"{need / 1e9:.1f} GB, and {free / 1e9:.1f} GB is free.",
        ))
