"""The tool sets a subagent binds by word, and their order.

A user switches a subagent's tools by word, never by set. The agent owns the
order of both lists and the installed parts fill one place in each, so a
part's words and sets sit where its definition says and the agent's own
never move.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType

from harness.agent.parts import AgentPart, installed, merge_by_part

# The agent's own words, split where the parts' go.
_WORDS_BEFORE_PARTS = {"web": "web_search"}
_WORDS_AFTER_PARTS = {"code": "execute_code", "shell": "bash"}

# The agent's own sets in the order they bind, split where the parts' go.
# ``filesystem`` has no word: every subagent reads files.
_SETS_BEFORE_PARTS = ("execute_code", "filesystem", "bash")
_SETS_AFTER_PARTS = ("web_search",)


@dataclass(frozen=True)
class _Vocabulary:
    words: Mapping[str, str]
    switchable: frozenset[str]
    order: tuple[str, ...]


@lru_cache(maxsize=8)
def _vocabulary(parts: tuple[AgentPart, ...]) -> _Vocabulary:
    # Keyed on the parts themselves: every turn reads this, a process that
    # installs once works it out once, and a test that swaps them sees it.
    given = [
        (part.name, dict(part.tool_words()))
        for part in parts
        if part.tool_words is not None
    ]
    part_words = merge_by_part(
        "tool word",
        given,
        taken=dict.fromkeys({**_WORDS_BEFORE_PARTS, **_WORDS_AFTER_PARTS}, "the agent"),
    )
    # A set has one word, so a reader can name the set a switch binds.
    part_sets = merge_by_part(
        "tool set",
        ((name, {tool_set: None}) for name, words in given for tool_set in words.values()),
        taken=dict.fromkeys((*_SETS_BEFORE_PARTS, *_SETS_AFTER_PARTS), "the agent"),
    )
    words = {**_WORDS_BEFORE_PARTS, **part_words, **_WORDS_AFTER_PARTS}
    return _Vocabulary(
        words=MappingProxyType(words),
        switchable=frozenset(words.values()),
        order=(*_SETS_BEFORE_PARTS, *part_sets, *_SETS_AFTER_PARTS),
    )


def tool_word_sets() -> Mapping[str, str]:
    """Each word a user switches, in the order a reader lists them, with the
    tool set it binds. A user's ``tools`` replaces only these sets; every
    other set a base binds stays."""
    return _vocabulary(installed()).words


def switchable_tool_sets() -> frozenset[str]:
    return _vocabulary(installed()).switchable


def tool_words_of(parts: tuple[AgentPart, ...]) -> frozenset[str]:
    """Every word a user switches with ``parts`` installed: the agent's own
    and theirs. A bundled server names one of them to go off with it
    (``harness.config.plugins.server_tool_words``)."""
    return frozenset(_vocabulary(parts).words)


def own_tool_sets() -> tuple[str, ...]:
    """The agent's own sets, in the order they bind: every build binds them,
    ``web_search`` only where a part gives the web tools."""
    return (*_SETS_BEFORE_PARTS, *_SETS_AFTER_PARTS)


def tool_set_order(parts: tuple[AgentPart, ...] | None = None) -> tuple[str, ...]:
    """Every set a word binds, and ``filesystem``, in the order a subagent
    binds them, with ``parts`` installed (the installed ones by default).
    ``general-purpose`` binds them all, and a custom subagent binds its in
    this order, so one with every word on is handed ``general-purpose``'s
    tool list."""
    return _vocabulary(installed() if parts is None else parts).order


def default_custom_tools() -> tuple[str, ...]:
    """What a custom subagent saved without ``tools`` binds: the Analyst
    preset, which is every word."""
    return tuple(tool_word_sets())
