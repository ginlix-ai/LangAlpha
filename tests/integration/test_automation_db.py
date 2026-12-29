"""Integration tests for automation CRUD and execution history against real PostgreSQL."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class TestCreateAutomation:
    """Test automation creation."""

    async def test_create_cron_automation(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Daily Market Briefing",
            trigger_type="cron",
            instruction="Summarize today's market highlights",
            cron_expression="0 9 * * 1-5",
            timezone="America/New_York",
        )

        assert auto["name"] == "Daily Market Briefing"
        assert auto["trigger_type"] == "cron"
        assert auto["cron_expression"] == "0 9 * * 1-5"
        assert auto["timezone"] == "America/New_York"
        assert auto["status"] == "active"
        assert auto["failure_count"] == 0
        assert auto["max_failures"] == 3

    async def test_create_once_automation(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation

        run_at = datetime(2025, 6, 15, 14, 0, tzinfo=timezone.utc)
        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="One-time Report",
            trigger_type="once",
            instruction="Generate Q2 earnings report",
            next_run_at=run_at,
        )

        assert auto["trigger_type"] == "once"
        assert auto["next_run_at"] == run_at


class TestGetAndListAutomations:
    """Test automation retrieval and listing."""

    async def test_get_automation(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation, get_automation

        created = await create_automation(
            user_id=seed_user["user_id"],
            name="Test Get",
            trigger_type="cron",
            instruction="test",
            cron_expression="0 * * * *",
        )

        fetched = await get_automation(
            str(created["automation_id"]), seed_user["user_id"]
        )

        assert fetched is not None
        assert fetched["name"] == "Test Get"

    async def test_get_automation_wrong_user(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation, get_automation

        created = await create_automation(
            user_id=seed_user["user_id"],
            name="Wrong User",
            trigger_type="cron",
            instruction="test",
        )

        result = await get_automation(
            str(created["automation_id"]), "different-user-id"
        )
        assert result is None

    async def test_list_automations(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation, list_automations

        for i in range(3):
            await create_automation(
                user_id=seed_user["user_id"],
                name=f"Auto {i}",
                trigger_type="cron",
                instruction=f"task {i}",
            )

        items, total = await list_automations(seed_user["user_id"])
        assert total == 3
        assert len(items) == 3

    async def test_pages_of_a_list_made_at_one_moment_neither_repeat_nor_skip(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import list_automations

        user = seed_user["user_id"]
        async with patched_get_db_connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO automations (user_id, name, file_name, trigger_type, instruction, created_at)
                SELECT %s, 'Auto ' || g, 'auto-' || g, 'cron', 'x', now() - (g / 20) * interval '1 hour'
                  FROM generate_series(1, 60) g
                """,
                (user,),
            )
            await cur.execute(
                """
                INSERT INTO automation_executions (automation_id, status, scheduled_at, created_at)
                SELECT automation_id, 'completed', now() - n * interval '1 day', now() - n * interval '1 day'
                  FROM automations, generate_series(1, 3) n
                 WHERE user_id = %s AND name <> 'Auto 1'
                """,
                (user,),
            )

        whole, total = await list_automations(user, limit=100)
        paged = [
            row
            for offset in range(0, 60, 7)
            for row in (await list_automations(user, limit=7, offset=offset))[0]
        ]

        assert total == 60
        assert paged == whole
        assert len({row["automation_id"] for row in whole}) == 60
        created = [row["created_at"] for row in whole]
        assert created == sorted(created, reverse=True)
        # One that never ran is listed still, and each has its own newest run.
        assert [row["name"] for row in whole if row["last_execution"] is None] == ["Auto 1"]

    async def test_a_page_reads_the_runs_of_its_own_rows_only(
        self, seed_user, patched_get_db_connection, monkeypatch
    ):
        """The runs table holds every user's, and the planner would hash it
        whole to find one run for each row of the page."""
        from src.server.database import automation

        user = seed_user["user_id"]
        async with patched_get_db_connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO automations (user_id, name, file_name, trigger_type, instruction)
                SELECT %s, 'Auto ' || g, 'auto-' || g, 'cron', 'x' FROM generate_series(1, 200) g
                """,
                (user,),
            )
            await cur.execute(
                """
                INSERT INTO automation_executions (automation_id, status, scheduled_at)
                SELECT automation_id, 'completed', now() FROM automations, generate_series(1, 100)
                """
            )
            await cur.execute("ANALYZE automations")
            await cur.execute("ANALYZE automation_executions")

            @asynccontextmanager
            async def same_connection(_=None):
                yield conn

            monkeypatch.setattr(automation, "get_db_connection", same_connection)
            read = (
                "SELECT seq_tup_read, idx_tup_fetch FROM pg_stat_xact_user_tables"
                " WHERE relname = 'automation_executions'"
            )
            async with conn.transaction():
                before = await (await cur.execute(read)).fetchone()
                rows, _ = await automation.list_automations(user, limit=50, offset=100)
                after = await (await cur.execute(read)).fetchone()

        assert len(rows) == 50 and all(row["last_execution"] for row in rows)
        assert after["seq_tup_read"] == before["seq_tup_read"]
        # Looking for one in flight can walk a row's 100 runs; then its newest,
        # and that run's columns. The 100 rows before the page cost nothing.
        assert after["idx_tup_fetch"] - before["idx_tup_fetch"] <= 102 * len(rows)

    async def test_list_automations_with_status_filter(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import (
            create_automation,
            list_automations,
            update_automation,
        )

        a1 = await create_automation(
            user_id=seed_user["user_id"],
            name="Active One",
            trigger_type="cron",
            instruction="active",
        )
        a2 = await create_automation(
            user_id=seed_user["user_id"],
            name="Paused One",
            trigger_type="cron",
            instruction="paused",
        )

        await update_automation(
            str(a2["automation_id"]),
            seed_user["user_id"],
            status="paused",
        )

        active_items, active_total = await list_automations(
            seed_user["user_id"], status="active"
        )
        assert active_total == 1
        assert active_items[0]["name"] == "Active One"

        paused_items, paused_total = await list_automations(
            seed_user["user_id"], status="paused"
        )
        assert paused_total == 1
        assert paused_items[0]["name"] == "Paused One"


class TestUpdateAutomation:
    """Test automation updates."""

    async def test_update_automation_fields(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation, update_automation

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Original",
            trigger_type="cron",
            instruction="original instruction",
        )

        updated = await update_automation(
            str(auto["automation_id"]),
            seed_user["user_id"],
            name="Updated",
            instruction="updated instruction",
            cron_expression="30 8 * * *",
        )

        assert updated is not None
        assert updated["name"] == "Updated"
        assert updated["instruction"] == "updated instruction"
        assert updated["cron_expression"] == "30 8 * * *"

    async def test_update_automation_status(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation, update_automation

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Status Test",
            trigger_type="cron",
            instruction="test",
        )

        updated = await update_automation(
            str(auto["automation_id"]),
            seed_user["user_id"],
            status="paused",
        )

        assert updated["status"] == "paused"


class TestDeleteAutomation:
    """Test automation deletion."""

    async def test_delete_automation(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import (
            create_automation,
            delete_automation,
            get_automation,
        )

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="To Delete",
            trigger_type="cron",
            instruction="delete me",
        )

        deleted = await delete_automation(
            str(auto["automation_id"]), seed_user["user_id"]
        )
        assert deleted is True

        result = await get_automation(
            str(auto["automation_id"]), seed_user["user_id"]
        )
        assert result is None

    async def test_delete_nonexistent(
        self, seed_user, patched_get_db_connection
    ):
        import uuid

        from src.server.database.automation import delete_automation

        deleted = await delete_automation(
            str(uuid.uuid4()), seed_user["user_id"]
        )
        assert deleted is False


class TestPriceTriggerAutomation:
    """Test price-triggered automation CRUD and query."""

    async def test_create_price_automation(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation

        trigger_config = {
            "symbol": "AAPL",
            "conditions": [
                {"type": "price_below", "value": 150.0, "reference": "previous_close"}
            ],
            "retrigger": {"mode": "one_shot", "cooldown_seconds": 3600},
        }

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="AAPL Price Alert",
            trigger_type="price",
            instruction="Analyze why AAPL dropped below $150",
            trigger_config=trigger_config,
        )

        assert auto["name"] == "AAPL Price Alert"
        assert auto["trigger_type"] == "price"
        assert auto["trigger_config"]["symbol"] == "AAPL"
        assert auto["trigger_config"]["conditions"][0]["type"] == "price_below"
        assert auto["trigger_config"]["conditions"][0]["value"] == 150.0
        assert auto["cron_expression"] is None
        assert auto["next_run_at"] is None
        assert auto["status"] == "active"

    async def test_get_active_price_automations(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import (
            create_automation,
            get_active_price_automations,
        )

        # Create two price automations and one cron automation
        await create_automation(
            user_id=seed_user["user_id"],
            name="AAPL Alert",
            trigger_type="price",
            instruction="aapl task",
            trigger_config={
                "symbol": "AAPL",
                "conditions": [{"type": "price_below", "value": 150.0}],
                "retrigger": {"mode": "one_shot"},
            },
        )
        await create_automation(
            user_id=seed_user["user_id"],
            name="TSLA Alert",
            trigger_type="price",
            instruction="tsla task",
            trigger_config={
                "symbol": "TSLA",
                "conditions": [{"type": "price_above", "value": 300.0}],
                "retrigger": {"mode": "recurring"},
            },
        )
        await create_automation(
            user_id=seed_user["user_id"],
            name="Daily Cron",
            trigger_type="cron",
            instruction="cron task",
            cron_expression="0 9 * * *",
        )

        price_autos = await get_active_price_automations()
        assert len(price_autos) == 2
        names = {a["name"] for a in price_autos}
        assert names == {"AAPL Alert", "TSLA Alert"}

    async def test_get_active_price_automations_excludes_paused(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import (
            create_automation,
            get_active_price_automations,
            update_automation,
        )

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Paused Alert",
            trigger_type="price",
            instruction="paused task",
            trigger_config={
                "symbol": "MSFT",
                "conditions": [{"type": "price_above", "value": 400.0}],
                "retrigger": {"mode": "one_shot"},
            },
        )

        await update_automation(
            str(auto["automation_id"]),
            seed_user["user_id"],
            status="paused",
        )

        price_autos = await get_active_price_automations()
        assert len(price_autos) == 0

    async def test_update_price_automation_trigger_config(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import (
            create_automation,
            update_automation,
        )

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Update Config",
            trigger_type="price",
            instruction="test update",
            trigger_config={
                "symbol": "AAPL",
                "conditions": [{"type": "price_below", "value": 150.0}],
                "retrigger": {"mode": "one_shot"},
            },
        )

        updated = await update_automation(
            str(auto["automation_id"]),
            seed_user["user_id"],
            trigger_config={
                "symbol": "AAPL",
                "conditions": [{"type": "price_above", "value": 200.0}],
                "retrigger": {"mode": "cooldown", "cooldown_seconds": 1800},
            },
        )

        assert updated["trigger_config"]["conditions"][0]["type"] == "price_above"
        assert updated["trigger_config"]["conditions"][0]["value"] == 200.0
        assert updated["trigger_config"]["retrigger"]["mode"] == "cooldown"


class TestExecutionHistory:
    """Test automation execution record operations."""

    async def test_create_and_list_executions(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation
        from src.server.database.automation_executions import (
            create_execution,
            list_executions,
        )

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Exec Test",
            trigger_type="cron",
            instruction="run me",
        )

        now = datetime.now(timezone.utc)
        exec_id = await create_execution(
            automation_id=str(auto["automation_id"]),
            scheduled_at=now,
            server_id="server-1",
        )

        assert exec_id is not None

        executions, has_more = await list_executions(
            seed_user["user_id"], automation_id=str(auto["automation_id"])
        )
        assert len(executions) == 1
        assert has_more is False
        assert str(executions[0]["automation_execution_id"]) == exec_id
        assert executions[0]["status"] == "pending"
        assert executions[0]["server_id"] == "server-1"

    async def test_transition_execution(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.automation import create_automation
        from src.server.database.automation_executions import (
            create_execution,
            list_executions,
            transition_execution,
        )

        auto = await create_automation(
            user_id=seed_user["user_id"],
            name="Exec Status",
            trigger_type="cron",
            instruction="status test",
        )

        now = datetime.now(timezone.utc)
        exec_id = await create_execution(
            automation_id=str(auto["automation_id"]),
            scheduled_at=now,
            server_id="server-1",
        )

        assert await transition_execution(
            exec_id,
            from_statuses=("pending",),
            to="completed",
            started_at=now,
            completed_at=datetime.now(timezone.utc),
        )
        # Settled once: a second writer is refused and changes nothing.
        assert await transition_execution(
            exec_id, from_statuses=("pending", "running"), to="failed",
        ) is None

        executions, _ = await list_executions(
            seed_user["user_id"], automation_id=str(auto["automation_id"])
        )
        assert executions[0]["status"] == "completed"
        assert executions[0]["started_at"] is not None
        assert executions[0]["completed_at"] is not None
