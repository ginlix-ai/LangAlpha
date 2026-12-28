"""One save of the workspaces a connector or a skill is on in, on a real Postgres:
all of it lands or none does, and only what was named moves."""

import asyncio

import pytest
import pytest_asyncio

from src.server.database import mcp_servers as servers
from src.server.database import workspace as workspaces
from src.server.database import workspace_selection as selection
from src.server.database.computer import create_computer
from src.server.database.mcp_config_version import bump_user_versions
from src.server.database.new_workspace_disables import list_new_workspace_disables
from src.server.database.user_skills import get_user_skill, set_workspace_skill_disable
from tests.integration.test_user_skills_db import _write

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def three(seed_user, test_db_pool):
    user_id = seed_user["user_id"]
    computer = await create_computer(user_id, kind="docker", name="Test computer")
    ids = []
    for name in ("A", "B", "C"):
        row = await workspaces.create_workspace_on_computer(
            user_id, name, str(computer["computer_id"])
        )
        ids.append(str(row["workspace_id"]))
    return user_id, ids


async def _read(pool, sql, *args) -> list[dict]:
    async with pool.connection() as conn:
        return await (await conn.execute(sql, args)).fetchall()


async def _off(pool, name, table="workspace_mcp_servers") -> set[str]:
    rows = await _read(pool, f"SELECT workspace_id FROM {table} WHERE name = %s", name)
    return {str(r["workspace_id"]) for r in rows}


async def _versions(pool, user_id) -> dict[str, int]:
    rows = await _read(
        pool, "SELECT workspace_id, mcp_config_version AS v FROM workspaces WHERE user_id = %s",
        user_id,
    )
    return {str(r["workspace_id"]): r["v"] for r in rows}


async def _server(user_id) -> str:
    row = await servers.create_catalog_server(
        user_id, "notes", enabled=True, transport="stdio", command="uvx"
    )
    return str(row["user_mcp_server_id"])


async def test_a_save_moves_only_what_it_names(three, test_db_pool):
    user_id, (a, b, c) = three
    row_id = await _server(user_id)
    await servers.tombstone_user_server(user_id, a, "notes", row_id)
    before = await _versions(test_db_pool, user_id)

    saved = await selection.save_workspace_selection(
        user_id, "server", "notes", row_id=row_id,
        workspaces={a: True, b: False}, new_workspaces=False,
    )

    assert (saved.on, saved.off) == ((a,), (b,))
    assert await _off(test_db_pool, "notes") == {b}
    assert not (await servers.get_catalog_server(user_id, "notes"))["enabled_in_new_workspaces"]
    after = await _versions(test_db_pool, user_id)
    assert {ws for ws in after if after[ws] != before[ws]} == {a, b}

    again = await selection.save_workspace_selection(
        user_id, "server", "notes", row_id=row_id, workspaces={a: True, b: False},
    )
    assert again == selection.SavedSelection()
    assert await _versions(test_db_pool, user_id) == after


async def test_a_failure_in_the_last_write_leaves_nothing(three, test_db_pool, monkeypatch):
    user_id, (a, b, _) = three
    row_id = await _server(user_id)

    async def fail(*_):
        raise RuntimeError("lost")

    monkeypatch.setattr(selection, "bump_workspaces_version", fail)
    with pytest.raises(RuntimeError):
        await selection.save_workspace_selection(
            user_id, "server", "notes", row_id=row_id,
            workspaces={a: False, b: False}, new_workspaces=False,
        )

    assert await _off(test_db_pool, "notes") == set()


async def test_two_saves_at_once_keep_both(three, test_db_pool):
    user_id, (a, b, c) = three
    row_id = await _server(user_id)
    await asyncio.gather(*(
        selection.save_workspace_selection(
            user_id, "server", "notes", row_id=row_id, workspaces={ws: False}
        )
        for ws in (a, b)
    ))
    assert await _off(test_db_pool, "notes") == {a, b}


async def test_a_save_during_the_account_switch_waits_its_turn(three, test_db_pool):
    """The account switch takes the connector's row, then the workspaces'. A
    save that took them the other way round would deadlock with it."""
    user_id, (a, _, _) = three
    row_id = await _server(user_id)
    save = None
    try:
        async with test_db_pool.connection() as conn, conn.transaction():
            cur = conn.cursor()
            await cur.execute(
                "UPDATE user_mcp_servers SET updated_at = NOW() WHERE user_id = %s", (user_id,)
            )
            save = asyncio.create_task(selection.save_workspace_selection(
                user_id, "server", "notes", row_id=row_id,
                workspaces={a: False}, new_workspaces=False,
            ))
            for _ in range(100):
                waiting = await _read(
                    test_db_pool,
                    "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock'",
                )
                if waiting:
                    break
                await asyncio.sleep(0.05)
            assert waiting
            await cur.execute("SET LOCAL lock_timeout = '500ms'")
            await bump_user_versions(cur, user_id)
    finally:
        # Left running, it would hold its locks against the next test's cleanup.
        saved = await save if save else None
    assert saved.off == (a,)


async def test_what_is_gone_or_not_theirs_is_refused_whole(three, test_db_pool):
    user_id, (a, b, _) = three
    row_id = await _server(user_id)
    stranger = "00000000-0000-4000-8000-000000000000"

    async def refused(**kwargs) -> str:
        with pytest.raises(selection.SelectionRefused) as e:
            await selection.save_workspace_selection(user_id, "server", "notes", **kwargs)
        return e.value.reason

    assert await refused(row_id=row_id, workspaces={a: False, stranger: False}) == "workspace"
    assert await refused(row_id=stranger, workspaces={a: False}) == "gone"
    await servers.set_catalog_server_enabled(user_id, "notes", False)
    assert await refused(row_id=row_id, workspaces={a: True, b: False}) == "account_off"
    assert await _off(test_db_pool, "notes") == set()


async def test_an_account_skills_choice_leaves_a_workspaces_own_copy(three, test_db_pool):
    """The workspace's own ``dcf`` answers to the name there. The choice is
    about the account's, and shows once that copy is deleted."""
    user_id, (a, _, _) = three
    await _write(user_id, "dcf", None)
    await _write(user_id, "dcf", None, workspace_id=a)
    account = await get_user_skill(user_id, "dcf")

    await selection.save_workspace_selection(
        user_id, "skill", "dcf", row_id=account["user_skill_id"],
        workspaces={a: False}, new_workspaces=False,
    )

    rows = await _read(test_db_pool, "SELECT enabled FROM user_skills WHERE name = 'dcf'")
    assert [r["enabled"] for r in rows] == [True, True]
    assert await _off(test_db_pool, "dcf", "workspace_skill_disables") == {a}
    assert (await list_new_workspace_disables(user_id)).skills == {"dcf"}


async def test_a_deleted_skill_keeps_no_choice(three, test_db_pool):
    user_id, (a, _, _) = three
    with pytest.raises(selection.SelectionRefused):
        await selection.save_workspace_selection(
            user_id, "skill", "dcf", workspaces={a: False}, new_workspaces=False,
            row_id="00000000-0000-4000-8000-000000000000",
        )
    assert (await list_new_workspace_disables(user_id)).skills == frozenset()


async def test_a_builtin_switches_back_on_and_leaves_other_markers(three, test_db_pool):
    user_id, (a, b, _) = three
    await set_workspace_skill_disable(a, "price_data", True)
    for on in (False, True):
        saved = await selection.save_workspace_selection(
            user_id, "builtin", "price_data", workspaces={a: on, b: on}, new_workspaces=on
        )
        assert set(saved.on if on else saved.off) == {a, b}
        assert await _off(test_db_pool, "price_data") == (set() if on else {a, b})
        assert bool((await list_new_workspace_disables(user_id)).servers) is not on
    assert await _off(test_db_pool, "price_data", "workspace_skill_disables") == {a}
