"""Where packs are found: ``src/packs`` and each folder ``config.yaml``'s
``pack_roots`` names.

Read here, beside the product, rather than by ``src.packs``, so the agent's
plugin bundles can follow the same folders without the harness importing the
packs (``harness.config.plugins``). A test session sets the roots through this
module's ``pack_roots`` (``tests/conftest.py``), so every reader asks it at
call time.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import cache
from pathlib import Path
from typing import Any

from src.config.core import get_infrastructure_config

#: The repository, which a root in ``config.yaml`` is relative to.
REPOSITORY = Path(__file__).resolve().parents[2]
#: The root every deployment searches first.
DEFAULT_ROOT = REPOSITORY / "src" / "packs"


class PackRootsError(ValueError):
    """config.yaml's pack_roots is not a list of folders."""


@cache
def pack_roots() -> tuple[Path, ...]:
    """The folders packs are found in, ``src/packs`` first, read once: a list
    edited while the process runs takes effect at restart, as ``packs`` does."""
    return roots_listed(get_infrastructure_config().model_extra or {})


def roots_listed(config: Mapping[str, Any]) -> tuple[Path, ...]:
    """``src/packs`` and then the ``pack_roots`` of a config mapping, each
    relative to the repository, in the order listed and each once. Unset or
    empty is ``src/packs`` alone."""
    named = config.get("pack_roots") or []
    if not isinstance(named, list) or not all(
        isinstance(name, str) and name.strip() for name in named
    ):
        raise PackRootsError(
            f"config.yaml's pack_roots is a list of folders, not {named!r}"
        )
    return _ordered(REPOSITORY / name for name in named)


def roots_named(names: str) -> tuple[Path, ...]:
    """``src/packs`` and the comma-separated folders ``names`` lists, as
    ``pack_roots`` reads them, for a process told its roots by a variable
    rather than ``config.yaml``."""
    return _ordered(
        REPOSITORY / name.strip() for name in names.split(",") if name.strip()
    )


def _ordered(extra: Any) -> tuple[Path, ...]:
    roots = [DEFAULT_ROOT]
    for root in extra:
        root = root.resolve()
        if root not in roots:
            roots.append(root)
    return tuple(roots)


def shown(path: Path) -> str:
    """``path`` as an error names it: relative to the repository where it is
    inside it (``src/packs/finance``), and whole where it is not."""
    try:
        return path.relative_to(REPOSITORY).as_posix()
    except ValueError:
        return str(path)
