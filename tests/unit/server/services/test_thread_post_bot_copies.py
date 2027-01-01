"""The plan a call's files go by onto the bot's computer
(``thread_posts.bot_copies``). The query is pinned against Postgres in
``tests/integration/test_group_chat_files_db.py``."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.models.chat_attachment import StoredSource, TurnAttachment, TurnAttachments
from src.server.services.thread_posts import bot_copies

WS = "w-bot"
MB = 2**20


def _row(file_id: str, size: int = 4, **more) -> dict:
    return {
        "file_id": file_id, "post_id": "p-1", "name": f"{file_id}.csv", "mime_type": "text/csv",
        "size": size, "object_key": None, "has_content": True, "source_path": None,
        "bots_own": False, "copied_path": None, "copied_workspace": None, **more,
    }


def _ids(rows) -> list[str]:
    return [r["file_id"] for r in rows]


def test_a_call_counts_its_own_and_those_copied_before_toward_its_ten():
    there = [_row(f"t{n}", copied_path=f"work/uploads/t{n}.csv", copied_workspace=WS) for n in range(3)]
    own = _row("own", carried_from="own")
    # Named at its own path, so it takes none of the ten.
    mine = _row("mine", bots_own=True, source_path="out/mine.csv")
    fresh = [_row(f"f{n}") for n in range(12)]
    got = bot_copies.plan([own, mine, *there, *fresh], WS)
    assert _ids(got.there) == ["t0", "t1", "t2"]
    assert _ids(got.place) == ["own", *[f"f{n}" for n in range(6)]]
    assert _ids(got.named) == [f"f{n}" for n in range(6, 12)]


def test_files_past_the_byte_limit_are_named_not_copied():
    cap = bot_copies.CARRIED_EXTRA_BYTES
    rows = [_row("big", cap + 1), _row("most", cap - 2), _row("over", 3), _row("fits", 2)]
    got = bot_copies.plan(rows, WS)
    assert _ids(got.place) == ["most", "fits"] and _ids(got.named) == ["big", "over"]
    # The call's own files are not counted against the bytes.
    own = bot_copies.plan([_row("big", cap + 1, carried_from="own")], WS)
    assert _ids(own.place) == ["big"] and not own.named


def test_a_file_the_bot_posted_is_named_at_its_own_path_and_never_copied():
    mine = _row("mine", bots_own=True, source_path="out/mine.csv")
    got = bot_copies.plan([mine], WS)
    assert _ids(got.own) == ["mine"] and not got.place and not got.there


@pytest.mark.parametrize(
    "workspace, where", [(WS, "there"), ("w-other", "place"), (None, "place")]
)
def test_a_copy_counts_only_in_the_workspace_it_was_made_in(workspace, where):
    row = _row("kept", copied_path="work/uploads/kept.csv", copied_workspace=WS)
    assert _ids(getattr(bot_copies.plan([row], workspace), where)) == ["kept"]


def test_a_file_is_saved_at_a_path_stable_by_file():
    row = _row("f-1")
    assert bot_copies.carried_path(row) == bot_copies.carried_path(dict(row))
    assert bot_copies.carried_path(row) != bot_copies.carried_path(_row("f-2"))


@pytest.mark.asyncio
async def test_only_post_files_saved_where_planned_are_recorded():
    def stored(file_id, *, post, path, save_as="p/a.csv"):
        att = TurnAttachment(
            "a.csv", "text/csv", 1, StoredSource(file_id, "k", load=AsyncMock(), post_id=post),
            save_as=save_as,
        )
        att.path = path
        return att

    turn = TurnAttachments([
        stored("f-1", post="p-1", path="p/a.csv"),
        stored("f-2", post="p-1", path="elsewhere.csv"),
        stored("f-3", post=None, path="p/a.csv"),
        stored("f-4", post="p-1", path=None),
    ])
    with patch("src.server.database.thread_post_files.record_copies", AsyncMock()) as record:
        await bot_copies.record_copied(turn, "b-1", WS)
        record.assert_awaited_once_with("b-1", WS, [("f-1", "p/a.csv")])
        record.reset_mock()
        await bot_copies.record_copied(turn, None, WS)
        record.assert_not_awaited()
        # A failure only costs a second copy.
        record.side_effect = RuntimeError("db down")
        await bot_copies.record_copied(turn, "b-1", WS)
