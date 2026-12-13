"""The hourly maintenance leaves a space of a kind this build does not know alone."""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.drive import reads


@pytest.mark.asyncio
async def test_maintenance_is_asked_only_for_the_kinds_this_build_knows():
    fetch = AsyncMock(return_value=[{"space_id": "s1"}])
    with patch.object(reads, "fetch", fetch):
        assert await reads.spaces_to_maintain(30, 60, 10) == ["s1"]
    sql = " ".join(fetch.await_args.args[0].split())
    # Each branch passes over other kinds before its own limit, so a space
    # the sweep never maintains cannot hold a known space's place.
    branches = sql.split(" UNION ")
    assert len(branches) == 3
    for branch in branches:
        assert "JOIN drive_spaces s" in branch
        assert branch.index("s.kind IN ('personal', 'org', 'team', 'kb_org', 'kb_team')") < branch.index("LIMIT")
