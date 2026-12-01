"""A trigger type nothing on this server fires cannot be set.

Price automations are fired by the finance pack's price monitor. On a server
without it, a create, an edit to the trigger or a resume of one is refused,
while a row left from before stays as it is: listed, edited otherwise,
paused, never fired.
"""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.automations import lifecycle
from src.server.services.automations.lifecycle import (
    AutomationRefusal,
    create_automation,
    pause_automation,
    resume_automation,
    update_automation,
)
from tests.unit.server.services.automations.test_lifecycle_price import (
    AUTO_ID,
    HOME,
    USER_ID,
    _make_automation_row,
    _make_create_data,
)

_AUTO_DB = "src.server.services.automations.lifecycle.auto_db"
_NOT_HERE = "trigger_type 'price' is not available on this server"


@pytest.fixture(autouse=True)
def _home(monkeypatch):
    monkeypatch.setattr(lifecycle, "_home", AsyncMock(return_value=HOME))


def test_the_base_fires_cron_and_once(without_finance):
    assert lifecycle.trigger_types() == ("cron", "once")


@pytest.mark.pack("finance")
def test_finance_fires_price_after_the_base_types():
    assert lifecycle.trigger_types() == ("cron", "once", "price")


@pytest.mark.asyncio
@patch(_AUTO_DB)
async def test_a_price_automation_is_refused_with_no_pack(mock_auto_db, without_finance):
    with pytest.raises(AutomationRefusal, match=_NOT_HERE) as refused:
        await create_automation(USER_ID, _make_create_data())

    assert refused.value.field == "trigger_type"
    mock_auto_db.create_automation.assert_not_called()


@pytest.mark.asyncio
@patch(_AUTO_DB)
async def test_an_edit_to_a_price_trigger_is_refused_with_no_pack(mock_auto_db, without_finance):
    mock_auto_db.get_automation = AsyncMock(return_value=_make_automation_row())
    config = {"symbol": "AAPL", "conditions": [{"type": "price_above", "value": 210.0}]}

    with pytest.raises(AutomationRefusal, match=_NOT_HERE) as refused:
        await update_automation(AUTO_ID, USER_ID, {"trigger_config": config})

    assert refused.value.field == "trigger_type"
    mock_auto_db.update_automation.assert_not_called()


@pytest.mark.asyncio
@patch(_AUTO_DB)
async def test_a_price_row_left_from_before_is_still_edited_and_paused(mock_auto_db, without_finance):
    row = _make_automation_row()
    mock_auto_db.get_automation = AsyncMock(return_value=row)
    mock_auto_db.update_automation = AsyncMock(return_value=row)

    await update_automation(AUTO_ID, USER_ID, {"name": "Renamed"})
    await pause_automation(AUTO_ID, USER_ID)

    assert mock_auto_db.update_automation.await_count == 2


@pytest.mark.asyncio
@patch(_AUTO_DB)
async def test_a_paused_price_row_is_not_resumed_with_no_pack(mock_auto_db, without_finance):
    mock_auto_db.get_automation = AsyncMock(
        return_value=_make_automation_row(status="paused")
    )

    with pytest.raises(AutomationRefusal, match=_NOT_HERE):
        await resume_automation(AUTO_ID, USER_ID)

    mock_auto_db.update_automation.assert_not_called()
