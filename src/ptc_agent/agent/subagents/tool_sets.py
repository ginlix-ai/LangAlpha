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

from ptc_agent.agent.parts import AgentPart, installed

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
    words = dict(_WORDS_BEFORE_PARTS)
    taken = {*_SETS_BEFORE_PARTS, *_SETS_AFTER_PARTS}
    part_sets: list[str] = []
    for part in parts:
        if part.tool_words is None:
            continue
        for word, tool_set in part.tool_words().items():
            if word in words or word in _WORDS_AFTER_PARTS:
                raise ValueError(
                    f"the {part.name!r} agent part names the tool word "
                    f"{word!r}, which is already taken"
                )
            if tool_set in taken:
                raise ValueError(
                    f"the {part.name!r} agent part names the tool set "
                    f"{tool_set!r}, which already has a word"
                )
            words[word] = tool_set
            taken.add(tool_set)
            part_sets.append(tool_set)
    words.update(_WORDS_AFTER_PARTS)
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


def tool_set_order() -> tuple[str, ...]:
    """Every set a word binds, and ``filesystem``, in the order a subagent
    binds them. ``general-purpose`` binds them all, and a custom subagent
    binds its in this order, so one with every word on is handed
    ``general-purpose``'s tool list."""
    return _vocabulary(installed()).order


def default_custom_tools() -> tuple[str, ...]:
    """What a custom subagent saved without ``tools`` binds: the Analyst
    preset, which is every word."""
    return tuple(tool_word_sets())
