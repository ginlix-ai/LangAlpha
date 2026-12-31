"""Several slices of one file in one request.

A PDF viewer reads a small piece at every page before it shows the first, so a
request each costs a long document a round trip for every few pages.
"""

from __future__ import annotations

import re
import secrets
from collections.abc import Mapping, Sequence

from fastapi.responses import Response

#: The most slices one request takes: each costs a sandbox a process, and past
#: about a hundred some firewalls refuse the length of the query.
SLICES_MAX = 64
#: The most one ranged answer carries, in one slice or in several, so a range
#: of any width holds a bounded part in memory and a client loops on a short
#: answer. It also bounds a live read's exec output, so it must not pass
#: ``EXEC_READ_MAX_BYTES``, the most one exec read may carry.
RANGE_MAX_BYTES = 8 * 1024 * 1024
#: The parameter as the API's reference shows it.
SLICES_DESCRIPTION = (
    "Several slices in one answer, as `0-99,500-599`, sent beside a `Range` of the "
    "first. Answered as `multipart/byteranges`, or as that `Range` alone."
)
_SLICE = r"\d{1,18}-\d{1,18}"
_SLICES = re.compile(rf"{_SLICE}(?:,{_SLICE}){{1,{SLICES_MAX - 1}}}", re.ASCII)


def requested_slices(
    slices: str | None, first_range: tuple[int, int] | None
) -> list[tuple[int, int]] | None:
    """Every ``(first, last)`` a ``slices=0-99,500-599`` parameter asks for.

    A parameter, since firewalls refuse a ``Range`` of more than a few. It goes
    beside a ``Range`` of the first slice (``first_range``), which is what an
    older server answers, and what this one does when None here says the
    parameter cannot be served: the client then goes on a slice at a time.
    """
    if not slices or first_range is None or _SLICES.fullmatch(slices) is None:
        return None
    spans: list[tuple[int, int]] = []
    for part in slices.split(","):
        first, last = part.split("-")
        spans.append((int(first), int(last)))
    if spans[0] != first_range or any(last < first for first, last in spans):
        return None
    if sum(last - first + 1 for first, last in spans) > RANGE_MAX_BYTES:
        return None
    return spans


def slices_response(
    parts: Sequence[tuple[int, bytes]], *, size: int, mime: str, headers: Mapping[str, str]
) -> Response:
    """A 206 of each ``(first, bytes)``, as ``multipart/byteranges`` in order."""
    boundary = secrets.token_hex(16)
    body: list[bytes] = []
    for first, data in parts:
        body.append(
            f"\r\n--{boundary}\r\nContent-Type: {mime}\r\n"
            f"Content-Range: bytes {first}-{first + len(data) - 1}/{size}\r\n\r\n".encode()
        )
        body.append(data)
    body.append(f"\r\n--{boundary}--\r\n".encode())
    return Response(
        content=b"".join(body),
        status_code=206,
        media_type=f"multipart/byteranges; boundary={boundary}",
        headers=dict(headers),
    )
