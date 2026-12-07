"""What the running packs add to a turn's user profile.

Read off the workspace's resolve and carried on its tool view, so the keys
follow the user's settings rather than what one turn managed to bind; the turn
merges them over the profile it read.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import src.packs as packs
from src.packs import PackError

if TYPE_CHECKING:
    from src.server.services.mcp_config import ResolvedMCP

NOTHING: Mapping[str, Any] = MappingProxyType({})


def pack_turn_profile(resolved: ResolvedMCP | None) -> Mapping[str, Any]:
    """Every running pack's keys for this resolve, in pack order."""
    merged: dict[str, Any] = {}
    given_by: dict[str, str] = {}
    for pack_name, read in packs.declared("turn_profile").running:
        for key, value in (read(resolved) or {}).items():
            # The later pack's value would silently replace the first's.
            if key in given_by:
                raise PackError(
                    f"the packs {given_by[key]!r} and {pack_name!r} both add "
                    f"the profile key {key!r}"
                )
            given_by[key] = pack_name
            merged[key] = value
    return MappingProxyType(merged) if merged else NOTHING


def with_pack_profile(
    user_profile: dict[str, Any] | None, additions: Mapping[str, Any] | None
) -> dict[str, Any] | None:
    """The profile the agent is built with; a copy when anything is added,
    since the cached profile is shared.

    Added even when the profile read did not answer, since the additions come
    from the resolve and not from that read. Copied deep because the view's
    mapping outlives the turn and the turn's profile is its own.
    """
    if not additions:
        return user_profile
    return {**(user_profile or {}), **copy.deepcopy(dict(additions))}
