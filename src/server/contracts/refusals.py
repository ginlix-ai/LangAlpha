"""The refusals no retry or workaround can get past: a rule of the user's
policy, or an account whose access through its organization has ended. And
a pack's refusal, under a code of its own.

A pack's code is ``<pack>.<name>``. No code of the base has a dot, so the
namespace alone keeps a pack's codes from meeting the base's or another
pack's, and a client that does not know a code shows the message as sent.
"""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException

from src.server.contracts.pack_names import NAME_PART

#: The fields a client reads as a base refusal's: the code and message the
#: refusal sets, and the ``type`` and ``link`` the app's failure wording
#: branches on.
_RESERVED_FIELDS = frozenset({"code", "message", "type", "link"})


class Refusal(HTTPException):
    """Answered as any ``HTTPException`` is, and read as its message where it
    is not answered as a response: a turn's error frame or an agent's tool
    result."""

    def __str__(self) -> str:
        return str(self.detail["message"])


def pack_refusal(
    pack: str,
    name: str,
    message: str,
    /,
    *,
    status_code: int = 409,
    **fields: Any,
) -> Refusal:
    """A pack's refusal, coded ``<pack>.<name>``, whose ``detail`` carries
    the English ``message`` and ``fields`` the client's own words for the code
    may fill in. The first parameters are positional, so a field may be
    named ``pack`` or ``name``."""
    for what, value in (("pack", pack), ("code", name)):
        if not isinstance(value, str) or not NAME_PART.fullmatch(value):
            raise ValueError(
                f"a refusal's {what} name is a lower-case identifier, not {value!r}"
            )
    reserved = sorted(_RESERVED_FIELDS & set(fields))
    if reserved:
        raise ValueError(
            f"a pack's refusal cannot set {', '.join(reserved)} as a field: "
            "a client reads them as the base's"
        )
    return Refusal(
        status_code=status_code,
        detail={"code": f"{pack}.{name}", "message": message, **fields},
    )
