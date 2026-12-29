"""What the deployed prompt was made from.

A pinned thread keeps sending the static prompt its thinking was produced
under, and stores a digest of these sources beside it, so a later build tells
a deploy (the sources changed) from a per-turn input that changed only what
they rendered: a user toggle, a direct MCP server failing discovery, the
memory gate. Read once per process from the files the code shipped with, so
every worker on one deploy computes the same value and no state is shared.
"""

from __future__ import annotations

import functools
import hashlib
import sys
import sysconfig
from pathlib import Path
from typing import Any

import yaml

from harness.agent import parts as agent_parts
from harness.agent.parts import AgentPart
from harness.config.plugins import bundle_folders
from src.config import product
from src.config.features import feature_catalog, system_flag

_PROMPTS = Path(__file__).parent
_AGENT = _PROMPTS.parent


def _sources() -> list[Path]:
    """The files the static prompt is made from: the templates and
    prompts.yaml, and the Python that writes text into it with no user's
    input: the variables ``AgentBuilder._build_system_prompt`` passes, the
    built-in subagents' definitions (the templates and sections their own
    prompts are made from), the formatter of the direct tools, the built-in
    servers whose tools those lines describe, and the product's default
    identity, which opens the prompt."""
    return [
        *sorted((_PROMPTS / "templates").rglob("*.j2")),
        _PROMPTS / "config" / "prompts.yaml",
        *sorted(_PROMPTS.glob("*.py")),
        _AGENT / "agent.py",
        _AGENT / "subagents" / "builtins.py",
        _AGENT / "middleware" / "direct_mcp.py",
        *(path for folder in bundle_folders() for path in sorted(folder.rglob("*.py"))),
        Path(product.__file__),
    ]


def _part_sources(parts: tuple[AgentPart, ...]) -> list[Path]:
    """What each installed part contributes to the static prompt, in part
    order: its templates, its subagents' definitions and the code that
    computes its variables, none of which ``_sources`` reaches."""
    return [
        path
        for part in parts
        if part.prompt_sources is not None
        for path in sorted(part.prompt_sources())
    ]


def _label(path: Path) -> str:
    """The name a source is hashed under, the same on every machine: for an
    installed distribution's file, its path from the site directory (its
    module path); for the repository's own, its path from the repository
    root; else its path from the import path entry that holds it, and its
    bare name past all of these."""
    resolved = path.resolve()
    for site_dir in _site_dirs():
        if resolved.is_relative_to(site_dir):
            return resolved.relative_to(site_dir).as_posix()
    try:
        return path.relative_to(_AGENT.parents[2]).as_posix()
    except ValueError:
        pass
    for entry in sorted(
        {Path(entry).resolve() for entry in sys.path if entry},
        key=lambda entry: len(entry.parts),
        reverse=True,
    ):
        if resolved.is_relative_to(entry):
            return resolved.relative_to(entry).as_posix()
    return path.name


def _site_dirs() -> list[Path]:
    paths = sysconfig.get_paths()
    return [Path(paths[key]).resolve() for key in ("purelib", "platlib")]


def source_digest() -> str:
    """The deploy's digest: over every part the process installed, whatever
    turn's scope asks, so a bot's profile never reads as a deploy and a
    reader between turns, outside any scope, computes the turn's value."""
    return _source_digest(agent_parts.process_parts()[0])


def configuration() -> str:
    """The turn's configuration, which a pin records beside the digest: the
    names of the parts its scope keeps (None for every installed part), its
    tool ceiling's off lists and which memory its bot keeps. The same for
    every turn outside a bot's scope; a change is a deliberate one (a bot's
    profile or switches, a fork out of a bot's conversation), which rebuilds
    the prompt once at the next turn start (``frozen_prompt.reconfigured``)."""
    names = (
        tuple(part.name for part in agent_parts.installed()) if agent_parts.left_out() else None
    )
    ceiling = agent_parts.ceiling()
    words, switches = (
        (sorted(ceiling.words_off), sorted(ceiling.switches_off)) if ceiling is not None else ([], [])
    )
    if ceiling is not None and ceiling.saves_nothing:
        # Only here, so every other turn's configuration reads as it was stored.
        words = [*words, "saves_nothing"]
    if (own := agent_parts.bot_memory()) is not None:
        # Which memory its prompt describes: a conversation from before bots
        # had one of their own rebuilds once, rather than keep Home's.
        words = [*words, *(name for name, on in own.prompt_vars().items() if on), "bot_memory"]
    return _configuration(names, words, switches)


def _configuration(names: tuple[str, ...] | None, words: list[str], switches: list[str]) -> str:
    return hashlib.sha256(repr((names, words, switches)).encode()).hexdigest()[:16]


#: The configuration of every turn outside a bot's scope: every installed
#: part, no ceiling.
UNSCOPED = _configuration(None, [], [])


def configuration_of(stored: Any) -> str:
    """The configuration a pin or epoch was built under, from what it
    recorded: one that recorded none predates the record, when every turn
    ran with every installed part and no ceiling (``UNSCOPED``). So a thread
    that runs so still reads as unchanged, and a bot's thread whose profile
    was set since reads as changed."""
    return stored if isinstance(stored, str) else UNSCOPED


@functools.cache
def _source_digest(parts: tuple[AgentPart, ...]) -> str:
    """sha256 over ``_sources``, then the installed parts' sources, the
    feature catalog's defaults, which decide the static prompt for a user
    with no overrides, and the identity the deployment's product sets. Keyed
    on the parts, so a process works it out once and a test that swaps them
    reads their own.

    Broader than what the system template reaches (envelope rows, subagent
    prompts, every flag, whole modules), so most deploys count as a change of
    sources. That costs little: a pin whose content the build still composes
    takes the new digest on its next call, so only a thread already due can
    read it as a deploy, and a narrower hash would have to follow every
    include and every call that writes into the prompt."""
    digest = hashlib.sha256()
    for path in (*_sources(), *_part_sources(parts)):
        digest.update(_label(path).encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    # The catalog follows the scope it is read in; cached, the digest would
    # follow whichever turn computed it first.
    with agent_parts.scope(None):
        for key in sorted(feature_catalog()):
            digest.update(repr((key, *system_flag(key))).encode())
        digest.update(repr(("product.identity", product.get_product().identity)).encode())
    return digest.hexdigest()


@functools.cache
def _config() -> dict[str, Any]:
    return yaml.safe_load((_PROMPTS / "config" / "prompts.yaml").read_text()) or {}


def prompt_version() -> int:
    """The hand-set version of this build's prompt, which a pin records."""
    return int(_config().get("prompt_version") or 0)


def rebuild_before() -> int:
    """The least ``prompt_version`` a thread may keep: one pinned below it
    rebuilds at its next turn start, however small or warm. Never above this
    build's own version, which a rebuilt pin records: past it, a rebuilt
    thread would stay below it and be forced again on every due."""
    return min(int(_config().get("rebuild_before") or 0), prompt_version())
