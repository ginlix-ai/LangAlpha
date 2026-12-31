"""Everyone given a feature by name is found by the grant alone: not by an
opt-out, another feature, or a grant since taken back. The match is SQL, so it
runs against real PostgreSQL.
"""

from __future__ import annotations

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

KEY = "computer_sizes"


async def test_the_list_follows_each_grant(seed_user, patched_get_db_connection):
    from src.server.database.user import read_feature_overrides, upsert_user_preferences
    from src.server.services import features

    uid = seed_user["user_id"]
    await upsert_user_preferences(uid, other_preference={"feature_overrides": {"browser": True, KEY: False}})
    assert uid not in await features.list_feature_grants(KEY)

    await features.set_feature_grant(uid, KEY, True)
    await features.set_feature_grant(uid, KEY, True)
    assert (await features.list_feature_grants(KEY)).count(uid) == 1
    assert await read_feature_overrides(uid) == {"browser": True, KEY: True}

    await features.set_feature_grant(uid, KEY, False)
    assert uid not in await features.list_feature_grants(KEY)
    assert await read_feature_overrides(uid) == {"browser": True}

    with pytest.raises(features.UnknownUserError):
        await features.set_feature_grant("nobody", KEY, True)
