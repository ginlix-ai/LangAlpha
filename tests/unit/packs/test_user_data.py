"""What a pack keeps of a user: asked of the running packs in pack order, for
onboarding and for the Chief of Staff's ``<activity>`` block."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.packs import Pack, ServerPart
from src.server.services import user_data_parts
from src.tools.secretary import activity


class _Kept:
    def __init__(self, name: str, holds: bool, section: str, asked: list) -> None:
        self.name, self.holds, self.section, self.asked = name, holds, section, asked

    async def holds_any(self, user_id):
        self.asked.append(self.name)
        return self.holds

    async def activity(self, user_id):
        return self.section


def _pack(name, holds, section, asked):
    return Pack(name=name, server=ServerPart(user_data=lambda: _Kept(name, holds, section, asked)))


@pytest.mark.asyncio
async def test_holds_any_asks_the_running_packs_in_order_until_one_says_so(deploy):
    asked: list = []
    deploy("none", "some", "late", on_disk=[
        _pack("none", False, "", asked), _pack("some", True, "", asked),
        _pack("late", True, "", asked), _pack("away", True, "", asked),
    ])
    assert await user_data_parts.holds_any("u-1") is True
    assert asked == ["none", "some"]


@pytest.mark.asyncio
async def test_with_no_pack_nothing_is_held_and_no_section_added(without_finance):
    assert await user_data_parts.holds_any("u-1") is False
    assert user_data_parts.activity_sections("u-1") == ()


async def _read() -> str | None:
    with (
        patch.object(activity, "get_workspaces_for_user", AsyncMock(return_value=([], 0))),
        patch.object(activity, "get_recent_threads_for_user", AsyncMock(return_value=[])),
        patch.object(activity, "list_settled_since", AsyncMock(return_value=[])),
    ):
        return await activity.read_activity("u", home_id="h", thread_id="t", timezone="UTC", computers=[])


@pytest.mark.asyncio
async def test_the_running_packs_sections_close_the_block_in_pack_order(deploy):
    deploy("tides", "quiet", "moons", on_disk=[
        _pack("tides", False, "Tides: high", []), _pack("quiet", False, "", []),
        _pack("moons", False, "Moons: full", []), _pack("away", False, "Away", []),
    ])
    assert await _read() == "Tides: high\n\nMoons: full"


@pytest.mark.asyncio
async def test_a_section_that_fails_leaves_no_block(deploy):
    class _Broken(_Kept):
        async def activity(self, user_id):
            raise RuntimeError("down")

    deploy("tides", "broken", on_disk=[
        _pack("tides", False, "Tides: high", []),
        Pack(name="broken", server=ServerPart(user_data=lambda: _Broken("broken", False, "", []))),
    ])
    assert await _read() is None


@pytest.mark.asyncio
async def test_finance_holds_a_watched_or_held_stock(deploy):
    from src.packs.finance import user_data

    deploy("finance")
    with (
        patch.object(user_data.watchlist_db, "get_user_watchlists", AsyncMock(return_value=[])),
        patch.object(user_data.portfolio_db, "get_user_portfolio", AsyncMock(return_value=[{"symbol": "NVDA"}])),
    ):
        assert await user_data_parts.holds_any("u-1") is True
