"""Estimate and verify the same release inventory over an existing SSH link."""

from __future__ import annotations

import json
import shlex
from importlib.resources import files

from src.config.ssh_release import (
    LinuxRelease,
    RuntimeBundle,
    RuntimeChoice,
    runtime_release,
)
from ._ssh_transport import TRANSPORT_ERRORS

SYSTEM_PYTHON = """
if /usr/bin/python3.12 -I -S -B -c 'import sys, ssl, sqlite3, ctypes; assert sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 12)' 2>/dev/null; then echo yes; fi
"""


def inventory_script(plan: RuntimeBundle, *, stage: bool, details: bool = False) -> str:
    request = {
        "stage": stage,
        "details": details,
        "reuse": plan.reuse,
        "archives": {a.digest: a.size for a in plan.archives},
        "wheels": {
            name: (a.digest, a.size, a.identity, pack)
            for pack, wheels in plan.wheels.items()
            for name, a in wheels.items()
        },
    }
    program = files("src.config").joinpath("ssh_wheels.py").read_text()
    # A machine without Python can still install entire archives. Each
    # transfer checks its destination again before going to the network.
    return f"""umask 077
for python in /usr/bin/python3 "$HOME"/.langalpha/python/cpython-3.12*/bin/python3; do
  [ -x "$python" ] || continue
  "$python" -I -S -B -c {shlex.quote(program)} 2>/dev/null <<'INVENTORY' && break
{json.dumps(request)}
INVENTORY
done
:
"""


def inventory(output: str) -> set[str] | None:
    try:
        keys = json.loads(output)
    except ValueError:
        return None
    if isinstance(keys, list) and all(isinstance(k, str) for k in keys):
        return set(keys)
    return None


def estimate(release: LinuxRelease, found: set[str], system: bool) -> dict:
    result = {"system_python": system}
    for profile in ("full", "minimal"):
        sizes = {}
        for reuse, field in ((False, "download_bytes"), (True, "reuse_bytes")):
            bundle = release.plan(RuntimeChoice(profile, reuse), system_python=system)
            needed = bundle.transfers(found)
            stamp = bundle.fingerprint
            sizes[field] = 0 if stamp in found else needed.download_bytes
            if reuse:
                sizes["matches"] = needed.reused
        result[profile] = sizes
    return result


async def preflight(link, arch: str) -> dict | None:
    try:
        release = runtime_release(arch)
        if not release or not release.minimal:
            return None
        plan = release.plan(RuntimeChoice(reuse=True), system_python=False)
        result = await link.run(
            SYSTEM_PYTHON
            + """
for r in "$HOME"/.langalpha/runtime/???????? "$HOME"/.langalpha/runtime/prep-????????; do
  if [ -x "$r/venv/bin/python" ] && [ -f "$r/.bootstrap" ]; then head -c 17 "$r/.bootstrap"; fi
done
echo inventory
"""
            + inventory_script(plan, stage=False),
            timeout=2,
        )
        stamps, _, body = result.stdout.decode().partition("inventory\n")
        found = inventory(body)
        if result.exit_code == 0 and found is not None:
            return estimate(
                release, found.union(stamps.splitlines()), "yes" in stamps.splitlines()
            )
    except (OSError, ValueError, RuntimeError, *TRANSPORT_ERRORS):
        pass
    return None
