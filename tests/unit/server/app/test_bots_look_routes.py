"""A bot's look, profile, tone and tools on the bots routes: what a client may
set, what is refused with which code and field, the options route and the
photo upload."""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import typing

from src.server.models.bot import BotTone, BotToolsSettings, settings_of
from src.server.services.bots import avatar as bot_avatar
from tests.conftest import create_test_app
from tests.unit.server.app.test_bots_routes import BOT_ID, SERVICE, _bot_row

LOOK = {"kind": "character", "shape": "bean", "hue": "teal", "eyes": "dots"}
FULL_LOOK = {**LOOK, "accessory": "none", "face": True, "kit": "standard"}
PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 32


def _profiles(*names):
    return SimpleNamespace(
        profiles=lambda: tuple(SimpleNamespace(name=n, packs=()) for n in names),
        default_profile=lambda: names[0],
        running_name=lambda name: name if name is None or name in names else "general",
        tool_words=lambda name: ("web", "files", "code"),
        switches=lambda name: ("connectors", "brokerages") if name == "finance" else ("connectors",),
    )


@pytest_asyncio.fixture
async def client():
    from src.server.app.bots import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture(autouse=True)
def bots_on():
    with (
        patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=True)),
        patch(f"{SERVICE}.profiles_module", new=lambda: _profiles("general", "finance")),
    ):
        yield


async def _patch(client, settings):
    update = AsyncMock(return_value=_bot_row(settings=settings))
    with (
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=update),
    ):
        resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json={"settings": settings})
    return resp, update


@pytest.mark.asyncio
async def test_a_character_look_is_stored_whole(client):
    resp, update = await _patch(client, {"avatar": LOOK})
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {"avatar": FULL_LOOK}
    assert resp.json()["settings"]["avatar"] == FULL_LOOK


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "look",
    [
        {**LOOK, "shape": "star"},
        {**LOOK, "hue": "snow"},
        {**LOOK, "accessory": "bamboo"},
        {**LOOK, "eyes": "lasers"},
    ],
)
async def test_a_look_outside_the_parts_is_refused(client, look):
    resp, update = await _patch(client, {"avatar": look})
    assert resp.status_code == 422
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_panda_kit_takes_its_own_parts(client):
    look = {**LOOK, "kit": "panda", "hue": "snow", "accessory": "bamboo"}
    resp, _ = await _patch(client, {"avatar": look})
    assert resp.status_code == 200


@pytest.mark.asyncio
async def test_a_photo_is_not_the_clients_to_set(client):
    resp, update = await _patch(client, {"avatar": {"kind": "photo", "url": "https://x/y.png"}})
    assert resp.status_code == 422
    assert resp.json()["detail"] == {
        "type": "avatar_photo_upload_only",
        "message": "A photo is set by uploading it, not by sending its address.",
        "field": "avatar",
    }
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_null_sends_a_key_back_to_its_default(client):
    resp, update = await _patch(client, {"avatar": None, "tone": None, "profile": None})
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {"avatar": None, "tone": None, "profile": None}


@pytest.mark.asyncio
async def test_an_unknown_profile_is_refused_on_its_field(client):
    resp, _ = await _patch(client, {"profile": "crypto"})
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert (detail["type"], detail["field"]) == ("unknown_profile", "profile")


@pytest.mark.asyncio
async def test_tools_off_are_stored_in_order_and_nothing_off_is_null(client):
    resp, update = await _patch(
        client, {"tools": {"words_off": ["code", "web", "web"], "switches_off": ["brokerages"]}}
    )
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {
        "tools": {"words_off": ["web", "code"], "switches_off": ["brokerages"]}
    }

    for nothing in ({}, {"words_off": [], "switches_off": None}):
        resp, update = await _patch(client, {"tools": nothing})
        assert resp.status_code == 200
        assert update.await_args.kwargs["settings"] == {"tools": None}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tools", "field"),
    [({"words_off": ["web", "telepathy"]}, "tools.words_off"), ({"switches_off": ["x"]}, "tools.switches_off")],
)
async def test_a_tool_name_no_profile_has_is_refused_on_its_field(client, tools, field):
    resp, update = await _patch(client, {"tools": tools})
    assert resp.status_code == 422
    assert resp.json()["detail"]["field"] == field
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_tool_of_another_profile_is_kept(client):
    """A switch only finance has is taken for a general bot: no profile
    change narrows what is off, so it stays for when the bot goes back."""
    stored = _bot_row(settings={"profile": "general"})
    update = AsyncMock(return_value=stored)
    with (
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=stored)),
        patch(f"{SERVICE}.bots_db.update_bot", new=update),
    ):
        resp = await client.patch(
            f"/api/v1/bots/{BOT_ID}", json={"settings": {"tools": {"switches_off": ["brokerages"]}}}
        )
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {"tools": {"switches_off": ["brokerages"]}}


@pytest.mark.asyncio
@pytest.mark.parametrize("tools", [{"words_off": "web"}, {"switches_off": [1]}])
async def test_tool_lists_are_checked(client, tools):
    resp, _ = await _patch(client, {"tools": tools})
    assert resp.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tools", "key"),
    [({"words": ["web"], "connectors": False}, "words"), ({"word_off": ["web"]}, "word_off")],
)
async def test_a_tools_write_of_another_shape_is_refused_not_read_as_nothing_off(client, tools, key):
    """Read as nothing off, it would turn every tool back on."""
    resp, update = await _patch(client, {"tools": tools})
    assert resp.status_code == 422
    assert any(e["loc"][-1] == key for e in resp.json()["detail"])
    update.assert_not_awaited()


def _replacing(old, row):
    """An ``update_bot`` that replaced the look ``old`` with ``row``'s."""

    async def update(*args, replaced_look=None, **kwargs):
        if replaced_look is not None:
            replaced_look.append(old)
        return row

    return AsyncMock(side_effect=update)


async def _patch_over(client, stored_settings, settings):
    stored = _bot_row(settings=stored_settings)
    update = _replacing(
        stored_settings.get("avatar"), _bot_row(settings={**stored_settings, **settings})
    )
    with (
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=stored)),
        patch(f"{SERVICE}.bots_db.update_bot", new=update),
    ):
        resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json={"settings": settings})
    return resp, update


@pytest.mark.asyncio
async def test_a_name_already_off_stays_takeable_once_no_profile_has_it(client):
    """A pack taken away leaves its name in the list the web resends; that
    name is kept, and only a name the change brings in is checked."""
    stored = {"tools": {"words_off": ["charts"], "switches_off": ["ledger"]}}
    resp, update = await _patch_over(
        client, stored, {"tools": {"words_off": ["charts", "code", "web"], "switches_off": ["ledger"]}}
    )
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {
        "tools": {"words_off": ["web", "code", "charts"], "switches_off": ["ledger"]}
    }

    resp, update = await _patch_over(client, stored, {"tools": {"words_off": ["charts", "telepathy"]}})
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert (detail["type"], detail["field"]) == ("unknown_tool", "tools.words_off")
    assert "telepathy" in detail["message"] and "charts" not in detail["message"].split("Use")[0]
    update.assert_not_awaited()

    # A switch name is kept per list: a word of that name is still new.
    resp, _ = await _patch_over(client, stored, {"tools": {"words_off": ["ledger"]}})
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_a_stored_profile_that_no_longer_runs_reads_as_general(client):
    """Its turns run with general (``running_name``), so the settings show
    general, not the default's packs; a profile that runs reads as stored."""
    for stored, shown in (("crypto", "general"), ("finance", "finance"), (None, None)):
        row = _bot_row(settings={"profile": stored} if stored else {})
        with (
            patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=row)),
            patch("src.server.app.bots.seats.with_seats", new=AsyncMock(side_effect=lambda u, rows: rows)),
        ):
            resp = await client.get(f"/api/v1/bots/{BOT_ID}")
        assert resp.status_code == 200
        assert resp.json()["settings"]["profile"] == shown


def test_settings_round_trip_into_a_turn_read():
    row = {
        "settings": {
            "avatar": FULL_LOOK,
            "profile": "finance",
            "tone": "warm",
            "tools": {"words_off": ["web"], "switches_off": ["brokerages"]},
        }
    }
    settings = settings_of(row)
    assert settings.avatar.shape == "bean"
    assert settings.tools == BotToolsSettings(words_off=["web"], switches_off=["brokerages"])


def test_a_bad_stored_tool_value_keeps_the_rest_off(caplog):
    """One unreadable value never turns every tool back on."""
    with caplog.at_level("WARNING", logger="src.server.models.bot"):
        settings = settings_of(
            {"settings": {"tools": {"switches_off": ["connectors", 7, None], "words_off": {"x": 1}, "old": 1}}}
        )
    assert settings.tools == BotToolsSettings(switches_off=["connectors"])
    assert "unknown keys" in caplog.text and "'old'" in caplog.text
    assert settings_of({"settings": {"tools": "junk"}}).tools is None


def test_a_bare_stored_name_is_that_name_off():
    settings = settings_of({"settings": {"tools": {"switches_off": "connectors", "words_off": ["web"]}}})
    assert settings.tools == BotToolsSettings(words_off=["web"], switches_off=["connectors"])


def test_tones_are_the_literals():
    from src.server.services.bots.profile import TONES

    assert set(TONES) == set(typing.get_args(BotTone))


def test_a_stored_look_this_build_cannot_read_is_the_default():
    settings = settings_of({"settings": {"avatar": {"kind": "character", "shape": "old"}, "tone": "warm"}})
    assert settings.avatar is None and settings.tone == "warm"


@pytest.mark.asyncio
async def test_options(client):
    with patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock()), patch(
        "src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True
    ):
        resp = await client.get("/api/v1/bots/options")
    assert resp.status_code == 200
    assert resp.json() == {
        "profiles": [
            {"name": "general", "tool_words": ["web", "files", "code"], "switches": ["connectors"]},
            {
                "name": "finance",
                "tool_words": ["web", "files", "code"],
                "switches": ["connectors", "brokerages"],
            },
        ],
        "default_profile": "general",
        "photo_upload": True,
        "photo_max_bytes": bot_avatar.MAX_BYTES,
        "photo_types": ["image/jpeg", "image/png", "image/gif", "image/webp"],
    }


def _upload(client, data=PNG, content_type="image/png", bot_id=BOT_ID):
    return client.post(
        f"/api/v1/bots/{bot_id}/avatar", files={"file": ("a.png", data, content_type)}
    )


@pytest.mark.asyncio
async def test_a_photo_is_stored_and_set_as_the_look(client):
    update = AsyncMock(return_value=_bot_row(settings={"avatar": {"kind": "photo", "url": "https://cdn/p.png"}}))
    upload = MagicMock(return_value=True)
    with (
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch("src.server.services.bots.avatar.storage.upload_bytes", upload),
        patch("src.server.services.bots.avatar.storage.get_public_url", return_value="https://cdn/p.png"),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=update),
    ):
        # The key is named from the bot's row, not the path as sent.
        resp = await _upload(client, bot_id=BOT_ID.upper())

    assert resp.status_code == 200
    key = upload.call_args.args[0]
    assert key.startswith(f"avatars/bots/{BOT_ID}-") and key.endswith(".png")
    assert update.await_args.kwargs["settings"] == {
        "avatar": {"kind": "photo", "url": "https://cdn/p.png"}
    }
    assert resp.json()["settings"]["avatar"] == {"kind": "photo", "url": "https://cdn/p.png"}


@pytest.mark.asyncio
async def test_a_file_that_is_not_an_image_is_refused_whatever_it_claims(client):
    upload = MagicMock(return_value=True)
    with (
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch("src.server.services.bots.avatar.storage.upload_bytes", upload),
        patch("src.server.services.bots.avatar.storage.get_public_url", return_value="https://cdn/p.png"),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(return_value=_bot_row())),
    ):
        resp = await _upload(client, data=b"<html>nope</html>")
        # What the browser claims says nothing: the bytes are a PNG.
        mislabelled = await _upload(client, content_type="text/html")
    assert resp.status_code == 400 and resp.json()["detail"]["type"] == "avatar_type"
    assert mislabelled.status_code == 200
    assert upload.call_count == 1


@pytest.mark.asyncio
async def test_a_photo_over_five_mib_is_a_413(client):
    big = PNG + b"\0" * bot_avatar.MAX_BYTES
    with (
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
    ):
        resp = await _upload(client, data=big)
    assert resp.status_code == 413 and resp.json()["detail"]["type"] == "avatar_too_large"


@pytest.mark.asyncio
async def test_photos_are_refused_while_nothing_stores_files(client):
    with patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=False):
        resp = await _upload(client)
    assert resp.status_code == 503
    assert resp.json()["detail"]["type"] == "photo_upload_unavailable"


@pytest.mark.asyncio
async def test_someone_elses_bot_takes_no_photo(client):
    upload = MagicMock(return_value=True)
    with (
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch("src.server.services.bots.avatar.storage.upload_bytes", upload),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=None)),
    ):
        resp = await _upload(client)
    assert resp.status_code == 404
    upload.assert_not_called()


@pytest.mark.asyncio
async def test_back_to_a_character_is_a_settings_write(client):
    resp, update = await _patch(client, {"avatar": LOOK})
    assert resp.status_code == 200
    assert update.await_args.kwargs["settings"] == {"avatar": FULL_LOOK}
    gone = await client.delete(f"/api/v1/bots/{BOT_ID}/avatar")
    assert gone.status_code == 405


def _url(key):
    return f"https://cdn/{key}"


OLD_PHOTO = {"kind": "photo", "url": _url(f"avatars/bots/{BOT_ID}-0a1b2c3d.png")}


@contextmanager
def _storage(delete=None):
    """Storage on, with public URLs under https://cdn/; yields the delete spy."""
    delete = delete or MagicMock(return_value=True)
    with (
        patch("src.server.services.bots.avatar.storage.is_storage_enabled", return_value=True),
        patch("src.server.services.bots.avatar.storage.upload_bytes", MagicMock(return_value=True)),
        patch("src.server.services.bots.avatar.storage.get_public_url", side_effect=_url),
        patch("src.server.services.bots.avatar.storage.delete_object", delete),
    ):
        yield delete


@pytest.mark.asyncio
async def test_a_new_photo_deletes_the_one_it_replaces(client):
    new = {"kind": "photo", "url": _url(f"avatars/bots/{BOT_ID}-ffffffff.png")}
    with (
        _storage() as delete,
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=_replacing(OLD_PHOTO, _bot_row(settings={"avatar": new}))),
    ):
        resp = await _upload(client)
    assert resp.status_code == 200
    # The photo the write replaced, not the one read before the upload: of
    # two uploads at once, the second deletes the first's.
    delete.assert_called_once_with(f"avatars/bots/{BOT_ID}-0a1b2c3d.png")


@pytest.mark.asyncio
async def test_a_storage_or_write_failure_leaves_no_photo_behind(client):
    with (
        _storage() as delete,
        patch("src.server.services.bots.avatar.storage.upload_bytes", MagicMock(side_effect=OSError("down"))),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
    ):
        resp = await _upload(client)
    assert resp.status_code == 502 and resp.json()["detail"]["type"] == "avatar_upload_failed"
    delete.assert_not_called()

    with (
        _storage() as delete,
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(side_effect=OSError("db down"))),
        patch(f"{SERVICE}.bots_db.get_bot_look_locked", new=AsyncMock(return_value=None)),
        pytest.raises(OSError),
    ):
        await _upload(client)
    (key,) = delete.call_args.args
    assert key.startswith(f"avatars/bots/{BOT_ID}-")


@pytest.mark.asyncio
async def test_a_write_whose_commit_landed_unacknowledged_keeps_its_photo(client):
    """The write raised after PostgreSQL committed: the row shows the new
    photo, so it stays. A row that cannot be read keeps it too."""
    written: dict = {}

    async def committed_then_dropped(*args, settings=None, **kwargs):
        written["row"] = _bot_row(settings=settings)
        raise OSError("connection lost")

    async def look(*args, **kwargs):
        return written["row"]["settings"]["avatar"]

    with (
        _storage() as delete,
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(side_effect=committed_then_dropped)),
        patch(f"{SERVICE}.bots_db.get_bot_look_locked", new=AsyncMock(side_effect=look)),
        pytest.raises(OSError),
    ):
        await _upload(client)
    assert written["row"]["settings"]["avatar"]["kind"] == "photo"
    delete.assert_not_called()

    unread = AsyncMock(side_effect=OSError("db down"))
    with (
        _storage() as delete,
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(side_effect=OSError("db down"))),
        patch(f"{SERVICE}.bots_db.get_bot_look_locked", new=unread),
        pytest.raises(OSError),
    ):
        await _upload(client)
    unread.assert_awaited_once()
    delete.assert_not_called()


@pytest.mark.asyncio
async def test_a_photo_stored_for_a_bot_gone_meanwhile_is_deleted(client):
    with (
        _storage() as delete,
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(return_value=None)),
        patch(f"{SERVICE}.bots_db.get_bot_look_locked", new=AsyncMock(return_value=None)),
    ):
        resp = await _upload(client)
    assert resp.status_code == 404
    (key,) = delete.call_args.args
    assert key.startswith(f"avatars/bots/{BOT_ID}-") and key.endswith(".png")


@pytest.mark.asyncio
async def test_a_character_in_place_of_a_photo_deletes_the_photo(client):
    with _storage() as delete:
        resp, _ = await _patch_over(client, {"avatar": OLD_PHOTO}, {"avatar": LOOK})
        assert resp.status_code == 200
        delete.assert_called_once_with(f"avatars/bots/{BOT_ID}-0a1b2c3d.png")

        delete.reset_mock()
        resp, _ = await _patch_over(client, {"avatar": OLD_PHOTO}, {"avatar": None})
        assert resp.status_code == 200
        delete.assert_called_once()

        # A change that leaves the look alone neither reads the bot nor deletes.
        delete.reset_mock()
        read = AsyncMock()
        with (
            patch(f"{SERVICE}.bots_db.get_bot", new=read),
            patch(f"{SERVICE}.bots_db.update_bot", new=AsyncMock(return_value=_bot_row())),
        ):
            resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json={"settings": {"tone": "warm"}})
        assert resp.status_code == 200
        read.assert_not_awaited()
        delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "https://elsewhere/avatars/bots/{bot}-0a1b2c3d.png",
        "https://cdn/avatars/{bot}.png",
        "https://cdn/avatars/bots/33333333-3333-4333-8333-333333333333-0a1b2c3d.png",
        "https://cdn/avatars/bots/{bot}-0a1b2c3d.png/../../blobs/x",
    ],
)
async def test_an_address_outside_the_bots_own_photos_is_never_deleted(client, url):
    with _storage() as delete:
        photo = {"kind": "photo", "url": url.format(bot=BOT_ID)}
        resp, _ = await _patch_over(client, {"avatar": photo}, {"avatar": LOOK})
    assert resp.status_code == 200
    delete.assert_not_called()


@pytest.mark.asyncio
async def test_a_failed_photo_delete_does_not_fail_the_change(client):
    with _storage(MagicMock(side_effect=RuntimeError("bucket down"))) as delete:
        resp, _ = await _patch_over(client, {"avatar": OLD_PHOTO}, {"avatar": LOOK})
    assert resp.status_code == 200
    delete.assert_called_once()


@pytest.mark.asyncio
async def test_deleting_a_bot_deletes_its_photo(client):
    with (
        _storage() as delete,
        patch(
            f"{SERVICE}.bots_db.delete_bot",
            new=AsyncMock(return_value=({}, [{"bot_id": BOT_ID, "avatar": OLD_PHOTO}])),
        ),
    ):
        resp = await client.delete(f"/api/v1/bots/{BOT_ID}")
    assert resp.status_code == 204
    delete.assert_called_once_with(f"avatars/bots/{BOT_ID}-0a1b2c3d.png")
