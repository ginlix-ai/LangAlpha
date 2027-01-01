"""Which attempts compete for a listed order that no attempt owns yet.

The read decides whether the sweep may adopt an order at all, so its scope is
the contract: an attempt left out is one a listed order gets taken away from.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import patch
from uuid import UUID

import pytest

from src.packs.finance.database.order_reconciliation import unanswered_attempts
from tests.unit.packs.finance.database.ledger_conn import LedgerConn

ATTEMPT = "11111111-1111-4111-8111-111111111111"


@pytest.mark.asyncio
async def test_every_placement_in_the_account_still_waiting_on_its_answer_competes():
    conn = LedgerConn(
        {"attempt_id": UUID(ATTEMPT), "order_json": {}, "executed_at": None}
    )

    @asynccontextmanager
    async def _connection():
        yield conn

    with patch(
        "src.packs.finance.database.order_reconciliation.get_db_connection", _connection
    ):
        rows = await unanswered_attempts("user-1", "moomoo", "1234567")

    # A string id, which is what the pass compares against its own row's.
    assert [row["attempt_id"] for row in rows] == [ATTEMPT]
    assert conn.params == ("user-1", "moomoo", "1234567", ["place", "stage"])
    assert "AND account_ref IS NOT DISTINCT FROM %s" in conn.sql
    assert "AND vendor_order_id IS NULL" in conn.sql
    assert "AND status IN ('submitting', 'unknown')" in conn.sql
    # No grace window: a call still inside it may be the one the vendor took.
    assert "updated_at" not in conn.sql
