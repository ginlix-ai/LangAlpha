"""The catalog's refusals, which its routes and the agent's tools each answer
in their own way."""

from __future__ import annotations

from typing import Any


class CatalogRefusal(Exception):
    """A rule of the catalog said no. The routes answer ``status`` with
    ``{"type": kind, "message": message, **extra}``; a ``plain`` refusal with
    the message alone, as a route that does not exist is answered (``not
    found``) or where a client reads no kind."""

    def __init__(
        self, status: int, kind: str, message: str, *, plain: bool = False, **extra: Any
    ) -> None:
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.message = message
        self.plain = plain
        self.extra = extra


def not_found() -> CatalogRefusal:
    """Something the caller may not see, answered as if it did not exist."""
    return CatalogRefusal(404, "not_found", "Not found", plain=True)


def no_version(message: str) -> CatalogRefusal:
    return CatalogRefusal(404, "no_version", message)


def storage_failed(verb: str) -> CatalogRefusal:
    return CatalogRefusal(502, "storage_failed", f"Could not {verb} the skill. Please retry.", plain=True)
