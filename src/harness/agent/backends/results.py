"""Shared result shapes the filesystem backends hand back to the tools."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, TypedDict


class EditTextResult(TypedDict, total=False):
    """What ``aedit_text`` reports back.

    ``size`` is the character count of the file after the edit. It is here so a
    caller that has to judge the edited file against a size cap does not read
    the file back through the backend it just wrote through.
    """

    success: bool
    error: str
    message: str
    occurrences: int
    size: int


class WriteTextResult(TypedDict, total=False):
    """What a route's ``awrite_text`` may report instead of a bare ``True``.

    A DB-backed file applies a write as changes to rows, and ``message`` says
    which ones (created, updated, deleted), so the agent learns the effect of
    its write without re-reading the file. The Write tool shows it in place
    of the byte count.
    """

    success: bool
    message: str


class GrepAnswer(list):
    """A Glob or Grep answer with ``notes`` for whoever reads it, each saying
    what the search left out, such as files a route stopped before. ``cut``:
    a search in it stopped before its end, so a count of its entries is a
    floor. A plain list answer has neither."""

    def __init__(
        self, entries: Iterable[Any] = (), notes: Iterable[str] = (), *, cut: bool = False
    ) -> None:
        super().__init__(entries)
        self.notes = tuple(notes)
        self.cut = cut


class RouteRefused(Exception):
    """A file call a route refused for a reason it words for the agent (the
    file is read-only, too large, holds what the store cannot, or failed a
    check), which the file tools answer as ``ERROR: <text>``."""


class RouteUnavailable(Exception):
    """A route that could not answer a Glob or Grep. The search answers with
    what the rest found and this as a note naming what it left out, rather
    than failing whole for one server-held folder."""
