"""Reads the ``multipart/byteranges`` answers the file routes give."""

from __future__ import annotations

from fastapi.responses import Response


def slices_of(response: Response) -> list[tuple[str, bytes]]:
    """Each part's ``Content-Range`` and bytes, split as the boundary says."""
    kind, boundary = response.headers["content-type"].split("; boundary=")
    assert response.status_code == 206
    assert kind == "multipart/byteranges"
    assert "content-range" not in response.headers
    assert response.headers["content-length"] == str(len(response.body))
    preamble, *parts, closing = bytes(response.body).split(f"\r\n--{boundary}".encode())
    assert (preamble, closing) == (b"", b"--\r\n")
    found = []
    for part in parts:
        head, data = part.split(b"\r\n\r\n", 1)
        headers = dict(line.split(": ", 1) for line in head.decode().strip().split("\r\n"))
        found.append((headers["Content-Range"], data))
    return found
