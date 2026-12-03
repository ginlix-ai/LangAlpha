"""Folding an account's former Home rows into Home, on a real Postgres.

An account merge leaves the merged account's Home beside the Home the
account's own id derives. Resolving Home moves what that row holds into it and
retires the row, so the account lists one All workspaces entry with all its
history.
"""

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from src.server.database import workspace as workspaces
from src.server.database.home_fold import MOVES, STAYS, pack_folds
from src.server.database.home_workspace import get_home_workspace_id

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_DAY = timedelta(days=1)
_STATUS = "SELECT status FROM workspaces WHERE workspace_id = %s"


async def _former(user_id, old_user_id) -> str:
    row = await workspaces.create_workspace(
        user_id,
        "Home",
        workspace_id=get_home_workspace_id(old_user_id),
        status="unbound",
    )
    return str(row["workspace_id"])


async def _thread(pool, workspace_id, index, created_at) -> str:
    thread_id = str(uuid.uuid4())
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO conversation_threads "
            "(conversation_thread_id, workspace_id, msg_type, current_status, "
            " thread_index, created_at, updated_at) "
            "VALUES (%s, %s, 'agent', 'completed', %s, %s, %s)",
            (thread_id, workspace_id, index, created_at, created_at),
        )
    return thread_id


async def _rows(pool, sql, *params) -> list[dict]:
    async with pool.connection() as conn:
        result = await conn.execute(sql, params)
        return await result.fetchall()


async def test_every_workspace_keyed_table_moves_or_stays(test_db_pool):
    """A new table keyed by workspace fails here until someone decides whether
    the fold carries it into Home or leaves it on the retired row: the server
    for its own tables, the pack that owns one for the pack's. Every pack on
    disk counts, running or not, since the schema holds its tables either way.

    Any column ending in workspace_id counts, not only workspace_id itself:
    computers.origin_workspace_id names a workspace just the same, so it needs
    the same decision.
    """
    found = {
        row["table_name"]
        for row in await _rows(
            test_db_pool,
            "SELECT DISTINCT c.table_name FROM information_schema.columns c "
            "JOIN information_schema.tables t USING (table_schema, table_name) "
            "WHERE c.table_schema = 'public' AND t.table_type = 'BASE TABLE' "
            "  AND c.column_name ~ '(^|_)workspace_id$' "
            "  AND c.table_name <> 'workspaces'",
        )
    }

    decided = [set(MOVES), set(STAYS)]
    for _, fold in pack_folds():
        decided += [set(fold.moves), set(fold.stays)]
    accounted = set().union(*decided)
    assert sum(map(len, decided)) == len(accounted), "a table decided twice"
    assert found == accounted, {
        "unclassified": sorted(found - accounted),
        "not in the schema": sorted(accounted - found),
    }


async def test_former_rows_fold_into_home_and_retire(seed_user, test_db_pool):
    user_id = seed_user["user_id"]
    now = datetime.now(timezone.utc)
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    elsewhere = str((await workspaces.create_workspace(user_id, "Research"))["workspace_id"])
    await _thread(test_db_pool, home, 0, now - _DAY)
    first = await _former(user_id, "old-account-1")
    second = await _former(user_id, "old-account-2")
    # Both former rows count their threads from zero.
    newest = await _thread(test_db_pool, first, 0, now - 2 * _DAY)
    oldest = await _thread(test_db_pool, second, 0, now - 9 * _DAY)
    middle = await _thread(test_db_pool, first, 1, now - 5 * _DAY)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO workspace_skill_disables (workspace_id, name) "
            "VALUES (%s, 'stays')",
            (first,),
        )
        await conn.execute(
            "INSERT INTO chart_annotations "
            "(workspace_id, chart_id, symbol, timeframe, annotation_id, payload) "
            "VALUES (%s, 'c', 'AAPL', '1d', 'a', '{\"from\": \"home\"}'), "
            "       (%s, 'c', 'AAPL', '1d', 'a', '{\"from\": \"former\"}')",
            (home, first),
        )
        await conn.execute(
            "INSERT INTO automations "
            "(user_id, name, trigger_type, instruction, workspace_id) "
            "VALUES (%s, 'daily', 'cron', 'hi', %s)",
            (user_id, second),
        )
        # Stored elsewhere by a build that let a pin sit in another workspace.
        await conn.execute(
            "INSERT INTO automations "
            "(user_id, name, trigger_type, instruction, workspace_id, "
            " thread_strategy, conversation_thread_id) "
            "VALUES (%s, 'pinned', 'cron', 'hi', %s, 'continue', %s)",
            (user_id, elsewhere, middle),
        )
        # One run's thread moves with it; the other's is already deleted.
        await conn.execute(
            "INSERT INTO conversation_usages "
            "(conversation_response_id, user_id, conversation_thread_id, "
            " workspace_id, status) "
            "VALUES (gen_random_uuid(), %s, %s, %s, 'completed'), "
            "       (gen_random_uuid(), %s, gen_random_uuid(), %s, 'completed')",
            (user_id, newest, first, user_id, first),
        )

    resolved = await workspaces.get_or_create_home_workspace(user_id)

    assert str(resolved["workspace_id"]) == home
    threads = await _rows(
        test_db_pool,
        "SELECT conversation_thread_id::text AS id, thread_index, updated_at "
        "FROM conversation_threads WHERE workspace_id = %s ORDER BY thread_index",
        home,
    )
    # Each former row's threads append in the order they were started.
    assert [t["id"] for t in threads][1:] == [middle, newest, oldest]
    assert [t["thread_index"] for t in threads] == [0, 1, 2, 3]
    assert threads[3]["updated_at"] == now - 9 * _DAY
    retired = await _rows(
        test_db_pool,
        "SELECT status, is_pinned FROM workspaces WHERE workspace_id = ANY(%s)",
        [first, second],
    )
    assert retired == [{"status": "deleted", "is_pinned": False}] * 2
    (disable,) = await _rows(
        test_db_pool, "SELECT workspace_id::text AS ws FROM workspace_skill_disables"
    )
    assert disable["ws"] == first
    # Both charts' layers by one id land in Home, the former one renamed.
    annotations = await _rows(
        test_db_pool,
        "SELECT annotation_id, payload FROM chart_annotations WHERE workspace_id = %s"
        " ORDER BY annotation_id",
        home,
    )
    assert annotations == [
        {"annotation_id": "a", "payload": {"from": "home"}},
        {"annotation_id": "a-2", "payload": {"from": "former"}},
    ]
    automations = await _rows(
        test_db_pool,
        "SELECT name, workspace_id::text AS ws FROM automations ORDER BY name",
    )
    # The pinned one follows its thread.
    assert automations == [{"name": "daily", "ws": home}, {"name": "pinned", "ws": home}]
    usages = await _rows(
        test_db_pool,
        "SELECT workspace_id::text AS ws FROM conversation_usages WHERE user_id = %s",
        user_id,
    )
    assert usages == [{"ws": home}] * 2


async def test_a_layer_id_both_homes_chart_has_is_kept_under_a_free_one(seed_user, test_db_pool):
    """Every chart 117 converted holds ``earlier-annotations``, and layer ids
    are the agent's own: the former Home's layer is renamed, in its row and
    its payload, past every id either chart has, within the id's length cap."""
    import json

    user_id = seed_user["user_id"]
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    former = await _former(user_id, "old-account-layers")
    long_id = "x" * 48

    def layer(layer_id: str, title: str) -> str:
        return json.dumps({"version": 1, "id": layer_id, "title": title, "symbol": "NVDA", "timeframe": "1day"})

    rows = [
        (home, "earlier-annotations", "home"),
        (home, long_id, "home long"),
        (former, "earlier-annotations", "former"),
        # The former chart's own second layer takes "-2", so the rename skips it.
        (former, "earlier-annotations-2", "former 2"),
        (former, long_id, "former long"),
        (former, "only-former", "only"),
    ]
    async with test_db_pool.connection() as conn:
        for ws, layer_id, title in rows:
            await conn.execute(
                "INSERT INTO chart_annotations "
                "(workspace_id, chart_id, symbol, timeframe, annotation_id, payload) "
                "VALUES (%s, 'NVDA:1day', 'NVDA', '1day', %s, %s::jsonb)",
                (ws, layer_id, layer(layer_id, title)),
            )

    await workspaces.get_or_create_home_workspace(user_id)

    landed = await _rows(
        test_db_pool,
        "SELECT workspace_id::text AS ws, annotation_id, payload->>'id' AS id, payload->>'title' AS title"
        " FROM chart_annotations WHERE workspace_id = ANY(%s) ORDER BY title",
        [home, former],
    )
    assert {(r["annotation_id"], r["title"]) for r in landed} == {
        ("earlier-annotations", "home"),
        (long_id, "home long"),
        ("earlier-annotations-3", "former"),
        ("earlier-annotations-2", "former 2"),
        ("x" * 46 + "-2", "former long"),
        ("only-former", "only"),
    }
    assert all(r["ws"] == home and r["id"] == r["annotation_id"] for r in landed)


async def test_home_chart_comments_follow_their_threads_into_home(seed_user, test_db_pool):
    """A chart's record in the former Home moves with the threads that answer
    it. One Home's chart already has is merged into Home's record, its
    comments numbered after Home's last and its binding kept where Home's
    record has none; a file's record stays."""
    from src.server.database import artifacts

    user_id = seed_user["user_id"]
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    former = await _former(user_id, "old-account-charts")

    async def comment(artifact_id: str, body: str) -> None:
        await artifacts.create_comment(
            user_id=user_id, artifact_id=artifact_id, delivery="note", caller=user_id,
            anchor={"kind": "chart", "marks": [{"type": "point", "time": "2026-10-03", "price": 1}]},
            body=body,
        )

    kept = await artifacts.ensure_record(home, "chart", "NVDA:1day")
    merged = await artifacts.ensure_record(former, "chart", "NVDA:1day")
    alone = await artifacts.ensure_record(former, "chart", "AMD:1day")
    file = await artifacts.ensure_record(former, "file", "report.html")
    await comment(kept.artifact_id, "home 1")
    await comment(merged.artifact_id, "former 1")
    await comment(merged.artifact_id, "former 2")
    await comment(alone.artifact_id, "amd 1")
    answering = await _thread(test_db_pool, former, 1, datetime.now(timezone.utc))
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE share_links SET bound_thread_id = %s WHERE artifact_id = %s",
            (answering, merged.artifact_id),
        )

    await workspaces.get_or_create_home_workspace(user_id)

    records = await _rows(
        test_db_pool,
        "SELECT artifact_id::text AS id, workspace_id::text AS ws, last_comment_number,"
        " bound_thread_id::text AS bound"
        " FROM share_links WHERE artifact_id = ANY(%s::uuid[])",
        [kept.artifact_id, merged.artifact_id, alone.artifact_id, file.artifact_id],
    )
    assert {r["id"]: (r["ws"], r["last_comment_number"], r["bound"]) for r in records} == {
        kept.artifact_id: (home, 3, answering),
        alone.artifact_id: (home, 1, None),
        file.artifact_id: (former, 0, None),
    }
    pins = await artifacts.list_comments(kept.artifact_id)
    assert [(c.number, c.messages[0].body) for c in pins] == [
        (1, "home 1"), (2, "former 1"), (3, "former 2"),
    ]


async def test_a_moved_comment_names_its_layer_by_the_id_the_fold_gave_it(
    seed_user, test_db_pool
):
    """A former layer renamed past Home's id of it takes the element marks
    pointing at it along, whether its chart's comments merge into Home's
    record or move with their own; other layers' and other marks stay."""
    import json

    from src.server.database import artifacts

    user_id = seed_user["user_id"]
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    former = await _former(user_id, "old-account-marks")

    async with test_db_pool.connection() as conn:
        for ws, chart_id, layer_id in [
            (home, "NVDA:1day", "breakout"),
            (former, "NVDA:1day", "breakout"),
            (former, "NVDA:1day", "trend"),
            (home, "AMD:1day", "breakout"),
            (former, "AMD:1day", "breakout"),
        ]:
            symbol, timeframe = chart_id.split(":")
            await conn.execute(
                "INSERT INTO chart_annotations "
                "(workspace_id, chart_id, symbol, timeframe, annotation_id, payload) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb)",
                (ws, chart_id, symbol, timeframe, layer_id, json.dumps({"id": layer_id})),
            )

    def element(layer_id: str) -> dict:
        return {
            "type": "element", "layer": layer_id, "layer_title": "Setup",
            "element_kind": "level", "index": 0, "time": "2026-10-03", "price": 1,
        }

    point = {"type": "point", "time": "2026-10-03", "price": 1}
    marks = [element("breakout"), point, element("trend")]
    await artifacts.ensure_record(home, "chart", "NVDA:1day")
    merged = await artifacts.ensure_record(former, "chart", "NVDA:1day")
    alone = await artifacts.ensure_record(former, "chart", "AMD:1day")
    for record in (merged, alone):
        await artifacts.create_comment(
            user_id=user_id, artifact_id=record.artifact_id, delivery="note",
            caller=user_id, anchor={"kind": "chart", "marks": marks}, body="here",
        )

    await workspaces.get_or_create_home_workspace(user_id)

    moved = await _rows(
        test_db_pool,
        "SELECT l.path, c.anchor FROM artifact_comments c"
        " JOIN share_links l ON l.artifact_id = c.artifact_id"
        " WHERE l.workspace_id = %s AND l.kind = 'chart'",
        home,
    )
    assert {r["path"]: r["anchor"]["marks"] for r in moved} == {
        "NVDA:1day": [element("breakout-2"), point, element("trend")],
        "AMD:1day": [element("breakout-2"), point, element("trend")],
    }


@pytest.mark.parametrize("background", [False, True], ids=["root", "subagent"])
async def test_a_former_row_with_a_run_in_progress_waits(
    seed_user, test_db_pool, seed_response, background
):
    """The rule a delete follows: a run in progress records where it runs."""
    from src.server.database.runs.subagent_runs import (
        finalize_task_run,
        start_task_run,
    )

    user_id = seed_user["user_id"]
    await workspaces.get_or_create_home_workspace(user_id)
    former = await _former(user_id, "old-account")
    thread = await _thread(test_db_pool, former, 0, datetime.now(timezone.utc))
    run = str(uuid.uuid4())
    if background:
        await start_task_run(task_run_id=run, thread_id=thread, task_id=run, cause="init")
    else:
        await seed_response(run, thread, 0, status="in_progress")

    await workspaces.get_or_create_home_workspace(user_id)
    assert (await _rows(test_db_pool, _STATUS, former))[0]["status"] == "unbound"

    if background:
        await finalize_task_run(task_run_id=run, status="completed")
    else:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE conversation_responses SET status = 'completed' "
                "WHERE conversation_response_id = %s",
                (run,),
            )
    await workspaces.get_or_create_home_workspace(user_id)
    assert (await _rows(test_db_pool, _STATUS, former))[0]["status"] == "deleted"


async def test_a_bound_home_receives_a_former_rows_threads(seed_user, test_db_pool):
    """Bound to a computer, Home takes its status, so the fold finds Home by
    id, never by status."""
    from src.server.database.computer import create_computer
    from src.server.database.workspace_names import HOME_FOLDER

    user_id = seed_user["user_id"]
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    computer = await create_computer(user_id, kind="docker", name="Home test")
    assert await workspaces.bind_workspace_to_computer(
        home,
        str(computer["computer_id"]),
        expected_computer_id=None,
        dir_name=HOME_FOLDER,
    )
    former = await _former(user_id, "old-account")
    thread = await _thread(test_db_pool, former, 0, datetime.now(timezone.utc))

    resolved = await workspaces.get_or_create_home_workspace(user_id)

    assert resolved["status"] != "unbound"
    assert str(resolved["computer_id"]) == str(computer["computer_id"])
    (moved,) = await _rows(
        test_db_pool,
        "SELECT workspace_id::text AS ws FROM conversation_threads "
        "WHERE conversation_thread_id = %s",
        thread,
    )
    assert moved["ws"] == home
    assert (await _rows(test_db_pool, _STATUS, former))[0]["status"] == "deleted"
    assert (await _rows(test_db_pool, _STATUS, home))[0]["status"] != "deleted"


async def test_a_home_id_another_account_holds_is_left_alone(
    seed_user, test_db_pool
):
    """An account merge leaves the merged id's Home with the account it
    joined; that row is the one a turn would run in and Home would bind."""
    from src.server.database.user import create_user

    user_id = seed_user["user_id"]
    other = await create_user(user_id="other-account", email="other@example.com")
    held = await workspaces.create_workspace(
        other["user_id"],
        "Home",
        workspace_id=get_home_workspace_id(user_id),
        status="unbound",
    )
    columns = "SELECT user_id, updated_at, is_pinned FROM workspaces WHERE workspace_id = %s"
    before = await _rows(test_db_pool, columns, str(held["workspace_id"]))

    with pytest.raises(workspaces.HomeWorkspaceTaken):
        await workspaces.get_or_create_home_workspace(user_id)

    assert await _rows(test_db_pool, columns, str(held["workspace_id"])) == before
    assert before[0]["user_id"] == "other-account"
