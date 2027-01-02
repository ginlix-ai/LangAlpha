"""How a page's read fails, in the words its code branches on."""

from __future__ import annotations

from typing import Literal

#: ``limit``: paid data stopped, at the page's own daily limit or the user's credits.
FailureCode = Literal[
    "reauth", "rate", "refused", "tool", "failed", "unavailable", "scope", "limit"
]


class ReadFailed(Exception):
    """A read that gave no data: a code for the page, a sentence for a person.
    ``sent`` is False when the call is known never to have reached its server."""

    def __init__(self, code: FailureCode, message: str, *, sent: bool = True) -> None:
        super().__init__(message)
        self.code: FailureCode = code
        self.sent = sent
