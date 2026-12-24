"""Which spaces a computer's Drive mount is due on: every space the user
reaches, knowledge bases included; a shared workspace's holder, which has no
Drive of its own, mounts its grants and knowledge bases."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.core.sandbox import drive_mount as D
from src.server.database.drive.records import DriveError
from src.server.services.livefs import drive_mount as M

HOLDER = "shared-ws-1"
PERSON = "user-1"


def _space(space_id: str, folder: str) -> SimpleNamespace:
    return SimpleNamespace(space_id=space_id, folder=folder, writable=not folder.startswith("kb-"))


@pytest.mark.asyncio
async def test_a_person_mounts_every_space_with_knowledge_bases():
    found = [_space("s-1", "personal"), _space("s-kb", "kb-org")]
    with (
        patch.object(M.drive, "require", AsyncMock()) as require,
        patch.object(M.drive, "spaces", AsyncMock(return_value=found)) as spaces,
    ):
        assert await M.wanted(PERSON) == D.spaces_digest([("s-1", "personal"), ("s-kb", "kb-org/ro")])
    require.assert_awaited_once_with(PERSON)
    spaces.assert_awaited_once_with(PERSON, "all")


@pytest.mark.asyncio
async def test_a_holder_mounts_its_knowledge_bases_without_a_drive_of_its_own():
    found = [_space("s-kb", "kb-org"), _space("s-kbt", "kb-team-alpha")]
    with (
        patch.object(M.drive, "require", AsyncMock(side_effect=DriveError("not_found", "x"))) as require,
        patch.object(M.drive, "spaces", AsyncMock(return_value=found)),
    ):
        assert await M.wanted(HOLDER) == D.spaces_digest(
            [("s-kb", "kb-org/ro"), ("s-kbt", "kb-team-alpha/ro")]
        )
    require.assert_not_awaited()


@pytest.mark.asyncio
async def test_changing_only_the_grant_mode_replaces_the_mount():
    space = _space("s", "team-trading")
    with patch.object(M.drive, "spaces", AsyncMock(return_value=[space])):
        before = await M.wanted(HOLDER)
        space.writable = False
        assert before != await M.wanted(HOLDER)


@pytest.mark.asyncio
async def test_a_holder_with_no_spaces_mounts_nothing():
    with patch.object(M.drive, "spaces", AsyncMock(return_value=[])):
        assert await M.wanted(HOLDER) is M.NotDue.OFF
