"""An amend stores the id of the order it names too, so what answers as that order's parent is the placement."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import patch
from uuid import UUID

import pytest

from src.packs.finance.database.order_attempts import latest_attempt_for_vendor_order
from tests.unit.packs.finance.database.ledger_conn import LedgerConn

PLACEMENT = "11111111-1111-4111-8111-111111111111"


@pytest.mark.asyncio
async def test_a_cancel_after_a_replace_links_to_the_placement_not_the_replace():
    conn = LedgerConn((UUID(PLACEMENT),))

    @asynccontextmanager
    async def _connection():
        yield conn

    with patch("src.packs.finance.database.order_attempts.get_db_connection", _connection):
        parent = await latest_attempt_for_vendor_order(
            "user-1", "moomoo", "900101", account_ref="1234567", follow_changes=True
        )

    # A string id, which is what the ledger writes as ``parent_attempt_id``.
    assert parent == PLACEMENT
    assert "CASE WHEN action = ANY(%(creating)s) THEN attempt_id" in conn.sql
    assert (conn.params["order"], conn.params["creating"]) == ("900101", ["place", "stage"])
