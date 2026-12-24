"""What each drainer records of the hook types it can execute, for an older
build to hand their jobs back while it is live. The hand-back itself runs
against Postgres in ``tests/integration/test_unknown_hook_type_db.py``; a lock
cycle between drainers writing at once is what it cannot show."""

import re
from unittest.mock import AsyncMock

import pytest

from src.server.database.runs import outbox


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


@pytest.mark.asyncio
async def test_drainers_record_their_types_in_one_order(mock_db_connection, mock_cursor):
    """Every drainer upserts the same rows: one order means no lock cycle."""
    mock_cursor.execute = AsyncMock()
    await outbox.record_executor_presence(["wakeup", "steer", "push", "steer"])

    sql, (types,) = mock_cursor.execute.await_args.args
    assert types == ["push", "steer", "wakeup"]
    assert "ORDER BY t" in _flat(sql)
