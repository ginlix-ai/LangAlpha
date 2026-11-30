"""Packs: the product areas a deployment is built with.

A pack is one product area in one folder. Its ``pack.py`` names what the area
adds, and the code that assembles the system asks the loaded packs for it
rather than naming a product area itself. Which packs run is the ``packs``
list in ``config.yaml``.

A pack's description is fixed for the life of the process and the same on
every worker. It is configuration, never something a request reads to learn
what is running.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import TYPE_CHECKING

from src.config.settings import get_packs

if TYPE_CHECKING:
    from fastapi import APIRouter


class PackError(RuntimeError):
    """A pack named in ``config.yaml`` cannot be loaded as written."""


@dataclass(frozen=True)
class ServerPart:
    """What a pack adds to the HTTP server.

    ``routers`` are included in the order given, after the server's own, so a
    pack's route never answers a request one of those matches.
    ``gzip_exempt_prefixes`` are path prefixes whose responses GZip leaves as
    they are.
    """

    routers: tuple[APIRouter, ...] = ()
    gzip_exempt_prefixes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Pack:
    """One product area, named after its folder under ``src/packs``.

    Each part is a function, not a value, so that loading a pack imports none
    of the code it adds: the server calls ``server`` once, where it registers
    its own routers, and code with no server beside it can still read the
    pack list.
    """

    name: str
    server: Callable[[], ServerPart] | None = None


@cache
def load_packs() -> tuple[Pack, ...]:
    """The packs this deployment runs, in the order ``config.yaml`` lists them.

    Read once: a list edited while the process runs takes effect at restart,
    since what the packs added is already wired in.
    """
    names = get_packs()
    packs: list[Pack] = []
    for name in names:
        if not name.isidentifier():
            raise PackError(
                f"config.yaml lists the pack {name!r}; a pack is named after "
                f"its folder under src/packs"
            )
        if names.count(name) > 1:
            raise PackError(f"config.yaml lists the pack {name!r} twice")
        module_name = f"{__name__}.{name}.pack"
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            # Only the pack's own module being absent means a wrong name; a
            # module the pack imports going missing is that pack's bug.
            if exc.name not in (module_name, f"{__name__}.{name}"):
                raise
            raise PackError(
                f"config.yaml lists the pack {name!r}, and there is no "
                f"src/packs/{name}/pack.py"
            ) from exc
        pack = getattr(module, "PACK", None)
        if not isinstance(pack, Pack):
            raise PackError(
                f"src/packs/{name}/pack.py has no PACK that is a src.packs.Pack"
            )
        if pack.name != name:
            raise PackError(f"src/packs/{name}/pack.py names its pack {pack.name!r}")
        packs.append(pack)
    return tuple(packs)
