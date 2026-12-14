"""Proposals may be refined, but saving a layout is a distinct versioned write."""

import asyncio

import pytest

from src.packs.finance.database import market_layouts as db

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

LAYOUT = {
    "name": "My chart",
    "arrangement": "stack",
    "sessions": 126,
    "panes": [{"symbol": "$symbol", "study": "price"}],
}


async def test_private_preview_revision_and_link_lifetime(seed_user, test_user_id):
    owner = test_user_id
    first = await db.propose(owner, LAYOUT, None, None, None, None)
    key = first["id"]
    with pytest.raises(LookupError):
        await db.get("other", key)
    with pytest.raises(LookupError):
        await db.remove("other", key, 0, first["updated_at"])
    refined = await db.propose(owner, LAYOUT, None, None, key, first["updated_at"])
    with pytest.raises(db.Conflict):
        await db.save(owner, LAYOUT, None, None, key, first["updated_at"])
    saved = await db.save(owner, LAYOUT, None, None, key, refined["updated_at"])
    assert saved["id"] == key and saved["revision"] == 1
    update = {**LAYOUT, "sessions": 50}
    preview = await db.propose(owner, update, key, 1, None, None)
    assert (await db.get(owner, key))["layout"] == LAYOUT
    preview = await db.propose(
        owner, update, None, None, preview["id"], preview["updated_at"]
    )
    accepted = await db.save(
        owner, update, key, 1, preview["id"], preview["updated_at"]
    )
    assert accepted["preview_ids"] == [str(preview["id"])]
    assert await db.library(owner) == [accepted]
    assert (await db.get(owner, preview["id"]))["history"][0]["layout"] == LAYOUT
    with pytest.raises(LookupError):
        await db.get("other", preview["id"])
    with pytest.raises(db.Conflict):
        await db.remove(owner, key, 1, None)
    await db.remove(owner, key, 2, None)
    with pytest.raises(LookupError):
        await db.get(owner, preview["id"])


async def test_only_one_editor_can_save_the_same_revision(seed_user, test_user_id):
    first = await db.save(test_user_id, LAYOUT, None, None, None, None)
    writes = await asyncio.gather(
        *(
            db.save(test_user_id, {**LAYOUT, "sessions": n}, first["id"], 1, None, None)
            for n in (20, 90)
        ),
        return_exceptions=True,
    )
    assert sum(isinstance(row, db.Conflict) for row in writes) == 1
    assert (await db.get(test_user_id, first["id"]))["revision"] == 2
