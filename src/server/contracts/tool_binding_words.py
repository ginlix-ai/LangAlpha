"""How a tool's binding and a row's binding preset are spelled outside the process.

The code speaks ``computer`` (a tool the model calls from code it runs on the
computer) and ``computer_only`` (the preset sending every tool that way). Rows
of ``user_mcp_servers`` and the web's requests spell them ``ptc`` and
``ptc_only`` until a later release moves both, and the web deploys apart from
the backend, so a web of that release can send the code's words to this
backend. Every binding or preset that comes in is read here first, whichever
spelling it uses. A word that is neither spelling comes back as it is, so the
code that judges it does what it did: the resolver skips it, the write path
refuses or strips it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

_READ_BINDING = {"ptc": "computer"}
_READ_PRESET = {"ptc_only": "computer_only"}

# What rows and responses carry this release. The build and the web tab of the
# previous release take only these words: that build drops a binding it does
# not know from a row it saves and skips one when it resolves a tool, and that
# tab shows a preset it does not know as off. The next release migrates the
# rows and removes this half.
_CARRIED_BINDING = {current: earlier for earlier, current in _READ_BINDING.items()}
_CARRIED_PRESET = {current: earlier for earlier, current in _READ_PRESET.items()}


def _respell(table: Mapping[str, str], word: Any) -> Any:
    return table.get(word, word) if isinstance(word, str) else word


def read_binding(word: Any) -> Any:
    """A binding as the code names it."""
    return _respell(_READ_BINDING, word)


def read_bindings(overrides: Mapping[str, Any]) -> dict[str, Any]:
    """A per-tool binding map as the code names it."""
    return {tool: read_binding(word) for tool, word in overrides.items()}


def read_preset(word: Any) -> Any:
    """A binding preset as the code names it."""
    return _respell(_READ_PRESET, word)


def carried_binding(word: Any) -> Any:
    """A binding as a row or a response carries it."""
    return _respell(_CARRIED_BINDING, word)


def carried_bindings(overrides: Mapping[str, Any]) -> dict[str, Any]:
    """A per-tool binding map as a row or a response carries it."""
    return {tool: carried_binding(word) for tool, word in overrides.items()}


def carried_preset(word: Any) -> Any:
    """A binding preset as a row or a response carries it."""
    return _respell(_CARRIED_PRESET, word)
