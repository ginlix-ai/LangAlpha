"""A bot photo upload's body is read only once the caller, the feature, the
storage and the bot all allow it, and never past what a photo's form can be:
the route reads the stream itself rather than take an ``UploadFile``, which
FastAPI spools whole before any dependency runs."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.app import bots as bots_routes
from src.server.services.bots import avatar as bot_avatar
from tests.conftest import create_test_app
from tests.unit.server.app.test_bots_routes import BOT_ID, SERVICE, _bot_row

PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 32
BOUNDARY = "photo-boundary"
CHUNK = 64 * 1024
#: A photo and its form's overhead, as the route caps it.
_CAP = bot_avatar.MAX_BYTES + 64 * 1024


def _form(data: bytes) -> bytes:
    return (
        f"--{BOUNDARY}\r\n"
        'Content-Disposition: form-data; name="file"; filename="a.png"\r\n'
        "Content-Type: image/png\r\n\r\n"
    ).encode() + data + f"\r\n--{BOUNDARY}--\r\n".encode()


async def _post(app, body: bytes, *, declare_length: bool = True, cut: bool = False):
    """POST ``body`` in ``CHUNK``-sized messages straight to the ASGI app;
    answers the status, the response body and how many body bytes the app
    asked for. ``cut``: the client leaves after the last chunk, which says
    more was coming."""
    chunks = [body[i : i + CHUNK] for i in range(0, len(body), CHUNK)] or [b""]
    read = {"bytes": 0}
    sent: list[dict] = []

    async def receive():
        if not chunks:
            return {"type": "http.disconnect"}
        chunk = chunks.pop(0)
        read["bytes"] += len(chunk)
        return {"type": "http.request", "body": chunk, "more_body": bool(chunks) or cut}

    async def send(message):
        sent.append(message)

    headers = [(b"content-type", f"multipart/form-data; boundary={BOUNDARY}".encode())]
    if declare_length:
        headers.append((b"content-length", str(len(body)).encode()))
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": f"/api/v1/bots/{BOT_ID}/avatar",
        "raw_path": f"/api/v1/bots/{BOT_ID}/avatar".encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 1),
        "server": ("test", 80),
    }
    await app(scope, receive, send)
    status = next(m["status"] for m in sent if m["type"] == "http.response.start")
    payload = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    return status, payload, read["bytes"]


def _app():
    return create_test_app(bots_routes.router)


@contextmanager
def _stored():
    with ExitStack() as stack:
        for p in (
                patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=True)),
                patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
                patch("src.server.services.bots.avatar.storage.upload_bytes", MagicMock(return_value=True)),
                patch("src.server.services.bots.avatar.storage.get_public_url", return_value="https://cdn/p.png"),
                patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
                patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(return_value=_bot_row())),
                patch("src.server.app.bots.seats.with_seats", new=AsyncMock(side_effect=lambda u, rows: rows)),
        ):
            stack.enter_context(p)
        yield


@pytest.mark.asyncio
async def test_a_caller_without_a_session_is_refused_before_any_body_is_read():
    from src.server.utils.api import get_current_user_id

    app = _app()

    def no_session():
        raise HTTPException(status_code=401, detail="Not signed in")

    app.dependency_overrides[get_current_user_id] = no_session
    status, _, read = await _post(app, _form(PNG + b"\0" * (3 * CHUNK)))
    assert status == 401
    assert read == 0


@pytest.mark.asyncio
async def test_a_bot_not_the_callers_or_bots_off_reads_no_body():
    with patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=False)):
        status, _, read = await _post(_app(), _form(PNG))
    assert (status, read) == (404, 0)

    with (
        patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=True)),
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=None)),
    ):
        status, _, read = await _post(_app(), _form(PNG))
    assert (status, read) == (404, 0)

    with (
        patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=True)),
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=False),
    ):
        status, _, read = await _post(_app(), _form(PNG))
    assert (status, read) == (503, 0)


@pytest.mark.asyncio
async def test_a_declared_length_over_the_cap_is_a_413_before_any_is_read():
    body = _form(PNG + b"\0" * (bot_avatar.MAX_BYTES + CHUNK))
    with _stored():
        status, payload, read = await _post(_app(), body)
    assert status == 413 and b"avatar_too_large" in payload
    assert read == 0


@pytest.mark.asyncio
async def test_an_undeclared_body_is_read_no_further_than_the_cap():
    body = _form(PNG + b"\0" * (2 * bot_avatar.MAX_BYTES))
    with _stored():
        status, payload, read = await _post(_app(), body, declare_length=False)
    assert status == 413 and b"avatar_too_large" in payload
    assert read <= _CAP + CHUNK


@pytest.mark.asyncio
async def test_a_photo_at_the_cap_is_taken_and_a_body_with_no_file_field_is_a_400():
    with _stored():
        status, _, _ = await _post(_app(), _form(PNG + b"\0" * (bot_avatar.MAX_BYTES - len(PNG))))
        assert status == 200
        missing = (
            f"--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"other\"\r\n\r\nx\r\n"
            f"--{BOUNDARY}--\r\n"
        ).encode()
        status, payload, _ = await _post(_app(), missing)
    assert status == 400 and b"avatar_form" in payload


@pytest.mark.asyncio
async def test_a_body_that_is_no_form_at_all_is_a_400_not_a_parser_error():
    # python-multipart raises its own error, not Starlette's, for bytes whose
    # first boundary is not the declared one.
    with _stored():
        status, payload, _ = await _post(_app(), b"--wrong\r\n")
    assert status == 400 and b"avatar_form" in payload


@contextmanager
def _spooled():
    """Every file the form parser spools, to see it closed."""
    from tempfile import SpooledTemporaryFile

    made: list = []

    class Recorded(SpooledTemporaryFile):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            made.append(self)

    with patch("starlette.formparsers.SpooledTemporaryFile", Recorded):
        yield made


_HEAD = (
    f"--{BOUNDARY}\r\n"
    'Content-Disposition: form-data; name="file"; filename="a.png"\r\n'
    "Content-Type: image/png\r\n\r\n"
).encode() + PNG + b"\0" * (2 * CHUNK)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body, cut",
    [
        # python-multipart's own error, after the file's data was spooled.
        (_HEAD + f"\r\n--{BOUNDARY}\r\nbad header\r\n".encode(), False),
        # A body that ends inside the file's part: python-multipart parses it
        # to a form without that file.
        (_HEAD + f"\r\n--{BOUNDARY}zz".encode(), False),
        # The client leaves mid-file.
        (_HEAD, True),
    ],
    ids=["broken-header", "cut-inside-part", "disconnect"],
)
async def test_a_form_that_breaks_after_its_file_closes_what_was_spooled(body, cut):
    with _stored(), _spooled() as made:
        status, payload, _ = await _post(_app(), body, cut=cut)
    assert status == 400 and b"avatar_form" in payload
    assert len(made) == 1 and made[0].closed


@pytest.mark.asyncio
async def test_a_body_over_the_cap_closes_what_was_spooled():
    body = _form(PNG + b"\0" * (2 * bot_avatar.MAX_BYTES))
    with _stored(), _spooled() as made:
        status, _, _ = await _post(_app(), body, declare_length=False)
    assert status == 413
    assert len(made) == 1 and made[0].closed
