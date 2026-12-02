"""Header lookup and tool-name folding, shared by the relay and the tool registry."""

import unicodedata
from collections.abc import Iterable, Mapping


def header(headers: Mapping[str, str] | None, name: str) -> str | None:
    """``name``'s value in a plain header mapping, matched without case."""
    name = name.lower()
    return next((v for k, v in (headers or {}).items() if k.lower() == name), None)


def fold_tool_name(name: str | None) -> str:
    """A tool name reduced to what two spellings of it have in common.

    The one comparison the denial is ever read with, shared so that the relay's
    refusal and the registry's filter cannot disagree about which tool a
    declined group named. A vendor that recases or pads a name would otherwise
    have it blocked per call while the prompt, the generated wrappers and the
    per-tool docs went on advertising it.

    Only ever used to compare names, never to build the denial or to rewrite
    what is forwarded -- the vendor still receives the exact bytes the sandbox
    sent.
    """
    return unicodedata.normalize("NFKC", name or "").strip().casefold()


def folded(names: Iterable[str | None] | None) -> frozenset[str]:
    return frozenset(fold_tool_name(name) for name in names or ())


def folded_contains(names: Iterable[str | None] | None, tool: str | None) -> bool:
    return fold_tool_name(tool) in folded(names)
