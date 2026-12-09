"""A price automation's file on a server that runs no pack: the lifecycle's
refusal of a type nothing there fires, at the field it names."""

from __future__ import annotations

import pytest

from tests.unit.server.services.automations.file._support import (
    NEW_PATH,
    _price_row,
    _refusal,
    _shown,
)

_NOT_HERE = "trigger_type 'price' is not available on this server"
_CONFIG = {"symbol": "AAPL", "conditions": [{"type": "price_below", "value": 180}]}


@pytest.mark.asyncio
async def test_a_new_price_file_is_refused(db, backend, without_finance):
    entry = {"name": "A", "instruction": "Go.", "trigger_config": _CONFIG}

    error = await _refusal(backend, db, entry, path=NEW_PATH)

    assert error.problems == [("trigger_type", _NOT_HERE)]


@pytest.mark.asyncio
async def test_a_new_condition_on_a_price_file_is_refused(db, backend, without_finance):
    db.add(_price_row())

    error = await _refusal(backend, db, {**_shown(db.list()[0]), "trigger_config": _CONFIG})

    assert error.problems == [("trigger_type", _NOT_HERE)]


@pytest.mark.asyncio
async def test_a_paused_price_file_is_not_set_active(db, backend, without_finance):
    db.add(_price_row(status="paused"))

    error = await _refusal(backend, db, {**_shown(db.list()[0]), "status": "active"})

    assert error.problems == [("trigger_type", _NOT_HERE)]
