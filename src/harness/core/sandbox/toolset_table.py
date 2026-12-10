"""The toolset table this process ships: ``toolset_runtime/units.json`` with
the wheels the installed agent parts give (``parts.sandbox_wheels``) after
its own units, in name order, so two servers running the same parts ship
the same table whatever order their config lists the packs in.

A part's wheels keep the file's revision and move only the table's version.
The revision orders tables in time, and no set of parts is later than
another, so a machine never refuses a server's table for the parts it runs,
only for an older file. With no part giving a wheel the table is the file,
byte for byte, so its version, the image names and the package a machine
is shipped are the file's own.

Every reader goes through here: the image build, the asset sync and root's
package (``package``), the version stamped on a computer, and the snapshot
and template names (``table``).
"""

from __future__ import annotations

import json
import posixpath
from functools import lru_cache
from typing import TYPE_CHECKING

from harness.core.sandbox._shared import TOOLSET_SOURCE_DIR, package_files
from harness.core.sandbox.toolset_runtime import units

if TYPE_CHECKING:
    from harness.agent.parts import SandboxWheel, WheelRelease

#: The table's file in the runtime's folder, which a machine reads beside the
#: runtime.
TABLE_FILE = "units.json"


def table() -> units.Table:
    """The table every computer converges to."""
    return _composed(_wheels())[0]


def package() -> tuple[tuple[str, bytes], ...]:
    """The runtime's files as a machine is shipped them, by name: the one
    source of what the asset sync uploads and root runs, which must agree
    byte for byte."""
    return _package(_wheels())


def _wheels() -> tuple[SandboxWheel, ...]:
    from harness.agent.parts import sandbox_wheels

    wheels = sandbox_wheels()
    return tuple(wheels[name] for name in sorted(wheels))


@lru_cache(maxsize=8)
def _composed(wheels: tuple[SandboxWheel, ...]) -> tuple[units.Table, bytes | None]:
    """The table and, where the parts give wheels, the bytes it ships as."""
    base = units.load()
    if not wheels:
        return base, None
    own = {unit["name"] for unit in base.units}
    # A part's wheel goes where the table's own wheel goes.
    site = next((posixpath.dirname(u["expose"][0]) for u in base.units if u["kind"] == "wheel"), None)
    if site is None:
        raise ValueError("the toolset table has no wheel of its own to place the parts' wheels beside")
    added = []
    for wheel in wheels:
        if wheel.name in own:
            raise ValueError(f"an agent part gives the sandbox wheel {wheel.name!r}, which the toolset table already has")
        unit = _unit(wheel, site)
        try:
            units.check_unit(unit)
        except units.UnitsError as exc:
            raise ValueError(f"the sandbox wheel {wheel.name!r}: {exc}") from exc
        added.append(unit)
    composed = units.Table(base.revision, (*base.units, *added))
    raw = {"schema": units.SCHEMA, "revision": composed.revision, "units": list(composed.units)}
    # Written as scripts/gen_toolset_pins.py writes the file.
    return composed, (json.dumps(raw, indent=2) + "\n").encode("utf-8")


@lru_cache(maxsize=8)
def _package(wheels: tuple[SandboxWheel, ...]) -> tuple[tuple[str, bytes], ...]:
    made = _composed(wheels)[1]
    return tuple(
        (path.name, made if made is not None and path.name == TABLE_FILE else path.read_bytes())
        for path in package_files(TOOLSET_SOURCE_DIR)
    )


def _unit(wheel: SandboxWheel, site: str) -> units.Unit:
    """*wheel* as the table's unit, its ``.pth`` file named and placed by the
    base. Its releases are https: the runtime's file addresses serve tests
    and local mirrors."""
    return {
        "name": wheel.name,
        "version": wheel.version,
        "kind": "wheel",
        "file": f"{wheel.name}.pth",
        "expose": [f"{site}/langalpha-{wheel.name}.pth"],
        "platforms": {
            "linux-x64": _release(wheel.name, wheel.linux_x64),
            "linux-arm64": _release(wheel.name, wheel.linux_arm64),
        },
    }


def _release(name: str, release: WheelRelease) -> dict[str, object]:
    if not release.url.startswith("https://"):
        raise ValueError(f"the sandbox wheel {name!r}: {release.url} is not an https address")
    return {
        "url": release.url,
        "sha256": release.sha256,
        **({} if release.size is None else {"size": release.size}),
    }
