"""How a comment's anchor reads in the message the agent gets.

An anchor says where on its file a comment sits, by a kind. The base words
its own kinds (``comments._RENDERERS``, and the generic renderer for the
rest of ``BASE_KINDS``); a pack words the kinds it owns
(``ServerPart.comment_anchors``) with the helpers here, so its lines escape
and name pictures as the base's do. Every pack on disk counts, running or
not: a stored comment keeps its anchor, and wording it is pure text, so a
comment made under a pack reads the same once the pack is off.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType
from typing import Any

import src.packs as packs
from src.packs import PackError
from src.server.models.chat import GuidancePart

#: The kinds the base words: its own renderers' and the generic renderer's.
BASE_KINDS = frozenset({"area", "cells", "region", "element", "text", "named", "block"})


@dataclass(frozen=True)
class FilePlace:
    """Where the turn's file tools reach a workspace's files: the path before
    a comment's own, and the computer to name when it is not Home's."""

    prefix: str
    computer: str | None = None


#: The guidance parts the tags written so far call for.
Parts = set[GuidancePart]

#: Words one anchor as the message's lines, ``[]`` for nothing to say. It
#: takes the file's place too, since a picture is named as its <file> is, and
#: adds to the parts the tags it writes call for.
AnchorRenderer = Callable[[dict[str, Any], FilePlace | None, Parts], list[str]]


def data(text: Any) -> str:
    """Text placed inside the message's blocks, unable to close one."""
    return str(text).replace("<", "&lt;")


def attr(text: str) -> str:
    return data(text).replace('"', "&quot;")


def picture_line(picture: str, place: FilePlace | None, parts: Parts) -> str:
    """A picture made for the agent, named under the place it is opened from
    (``comments._pictures_place``), as a ``<file>`` is under its workspace's
    folder."""
    prefix = place.prefix if place else ""
    parts.add("pictures")
    if place and place.computer:
        parts.add("computer")
        opening = f'<picture computer="{attr(place.computer)}">'
    else:
        opening = "<picture>"
    return f"{opening}{data(prefix + picture)}</picture>"


def renderer(kind: Any) -> AnchorRenderer | None:
    """The renderer of a kind a pack on disk words, running or not; None for
    any other kind."""
    return _registry(packs.declared("comment_anchors")).get(kind)


def registry() -> Mapping[str, AnchorRenderer]:
    """Every pack kind's renderer; the server reads it at boot so a clash
    stops the start rather than the first send."""
    return _registry(packs.declared("comment_anchors"))


@lru_cache(maxsize=8)
def _registry(declared: packs.Declared) -> Mapping[str, AnchorRenderer]:
    # Keyed on what the packs declare, so a test that runs other packs reads
    # its own kinds and nothing has to be reset.
    owner: dict[str, str] = {}
    renderers: dict[str, AnchorRenderer] = {}
    for pack_name, factory in declared.all:
        for kind, render in factory().items():
            # The base's wording would never be read for it.
            if kind in BASE_KINDS:
                raise PackError(
                    f"the pack {pack_name!r} words the comment anchor kind {kind!r}, "
                    f"which is a base kind"
                )
            # A stored anchor would read in whichever pack's words came first.
            if kind in owner:
                raise PackError(
                    f"the packs {owner[kind]!r} and {pack_name!r} both word the "
                    f"comment anchor kind {kind!r}"
                )
            owner[kind] = pack_name
            renderers[kind] = render
    return MappingProxyType(renderers)
