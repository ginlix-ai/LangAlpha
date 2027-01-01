"""The order list's one statement, against real Postgres.

Which calls are folded under their order, what the page is ordered by and
whose rows it reads are all the statement's own, so none of it shows through a
stubbed cursor.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from psycopg.types.json import Json

from src.packs.finance.database import order_history
from src.server.models.orders import attempt_row_to_response

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

NOW = datetime(2026, 12, 21, 15, tzinfo=timezone.utc)
PLACED = {
    "asset_class": "equity",
    "instrument": {"kind": "equity", "symbol": "AAPL", "venue": "US"},
    "side": "buy",
    "qty": "12",
    "limit_price": "170",
}


@pytest_asyncio.fixture(loop_scope="session")
async def users(patched_get_db_connection, test_db_pool):
    users = [f"history-test-{uuid.uuid4().hex[:12]}" for _ in range(2)]
    try:
        yield users
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM order_attempts WHERE user_id = ANY(%s)", (users,))


@pytest_asyncio.fixture(loop_scope="session")
async def attempt(db_conn, users):
    async def insert(action, status, *, user=users[0], order=None, vendor_id="9", days_ago=0, **columns):
        created = NOW - timedelta(days=days_ago)
        row = {
            "user_id": user, "message_id": uuid.uuid4().hex, "tool_call_id": uuid.uuid4().hex,
            "server": "moomoo", "vendor": "moomoo", "action": action, "mode": "live", "account_ref": "1",
            "status": status, "order_json": Json(PLACED if order is None else order),
            "vendor_order_id": vendor_id, "created_at": created, "dispatched_at": created, **columns,
        }
        cur = await db_conn.execute(
            f"INSERT INTO order_attempts ({', '.join(row)}) VALUES ({', '.join(['%s'] * len(row))}) "
            "RETURNING attempt_id::text AS id",
            tuple(row.values()),
        )
        return (await cur.fetchone())["id"]

    return insert


@pytest_asyncio.fixture(loop_scope="session")
async def history_thread(test_db_pool):
    from src.server.database.conversation import create_thread
    from src.server.database.user import create_user
    from src.server.database.workspace import create_workspace

    owner, thread = f"history-test-{uuid.uuid4().hex[:12]}", str(uuid.uuid4())
    await create_user(user_id=owner, email=f"{owner}@example.com", name="Test")
    workspace = str((await create_workspace(user_id=owner, name="Orders", status="running"))["workspace_id"])
    await create_thread(conversation_thread_id=thread, workspace_id=workspace, current_status="completed")

    try:
        yield owner, thread
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM conversation_threads WHERE workspace_id = %s", (workspace,))
            await conn.execute("DELETE FROM workspaces WHERE workspace_id = %s", (workspace,))
            await conn.execute("DELETE FROM users WHERE user_id = %s", (owner,))


@pytest_asyncio.fixture(loop_scope="session")
async def wait_on(db_conn, history_thread):
    """Arms a wakeup on a watch, in a thread of its own."""
    owner, thread = history_thread

    async def arm(attempt_id):
        await db_conn.execute(
            "INSERT INTO wakeups (short_id, conversation_thread_id, user_id, kind, attempt_id, expires_at)"
            " VALUES ('w1', %s, %s, 'order', %s, NOW() + INTERVAL '1 day')",
            (thread, owner, attempt_id),
        )

    return arm


async def _listed(user, **filters):
    rows, _ = await order_history.list_orders(user, **filters)
    return [attempt_row_to_response(row) for row in rows]


@pytest.mark.parametrize(("turn", "status"), [(0, "proposed"), (7, "cancelled")])
async def test_only_focus_the_original_placement_turn(users, attempt, history_thread, db_conn, turn, status):
    _, thread = history_thread
    run = uuid.uuid4()
    insert = (
        "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id, turn_index, status, created_at)"
        " VALUES (%s, %s, %s, 'in_progress', NOW())"
    )
    await db_conn.execute(insert, (run, thread, turn))
    placed = await attempt(
        "place", status, days_ago=1, turn_index=turn, thread_id=thread, conversation_response_id=run,
    )
    if status == "cancelled":
        await attempt("cancel", "cancelled", parent_attempt_id=placed, turn_index=10, order={"target_ref": "9"})

    async def check(expected):
        [order] = await _listed(users[0])
        detail = attempt_row_to_response(await order_history.get_order(users[0], placed))
        assert order.turn_index == detail.turn_index == expected

    await check(turn)
    # An edit replaces the response and reuses its turn number.
    await db_conn.execute("DELETE FROM conversation_responses WHERE conversation_response_id = %s", (run,))
    await db_conn.execute(insert, (uuid.uuid4(), thread, turn))
    await check(None)


@pytest.mark.parametrize("leg", [
    {"symbol": "AAPL", "strike_price": "180"},
    {"code": "US.AAPL260116C00150000"},
    {"code": "US.AAPL"},
])
async def test_a_ticker_finds_the_combos_on_it(users, attempt, leg):
    """A combo names no ticker of its own, only its legs do, each in its
    vendor's words."""
    combo = await attempt(
        "place", "working", order={"instrument": {"kind": "combo", "legs": [leg, {"option_id": "x"}]}}
    )
    await attempt("place", "working", vendor_id="8", order={"instrument": {"kind": "combo", "strategy": "oco"}})
    assert [o.attempt_id for o in await _listed(users[0], symbol="AAPL")] == [combo]
    assert await _listed(users[0], symbol="AAP") == []


async def test_an_order_changed_and_filled_is_one_filled_row(users, attempt):
    """The reconciler settles a replace and a confirm to the order's own state."""
    placed = await attempt("place", "filled", days_ago=2)
    change = await attempt(
        "replace", "filled", days_ago=1, parent_attempt_id=placed,
        order={"target_ref": "9", "qty": "12", "limit_price": "175"},
        plan=Json({"plan_id": str(uuid.uuid4()), "name": "Ladder"}),
    )
    await attempt("confirm", "filled", parent_attempt_id=change, order={"target_ref": "token"})

    [order] = await _listed(users[0])
    assert order.attempt_id == placed
    assert [(a.attempt_id, a.action) for a in order.amendments] == [(change, "replace")]
    assert order.amendments[0].order.limit_price == "175"
    assert order.amendments[0].plan.name == "Ladder"
    # The filters are asked of orders too.
    assert [o.attempt_id for o in await _listed(users[0], state="filled")] == [placed]
    assert await _listed(users[0], state="open") == []


async def test_a_question_answered_with_another_does_not_stay_open(users, attempt):
    """Only the last answer learns the order's id, and only the placement is handed it."""
    placed = await attempt("place", "working", days_ago=1)
    await attempt("confirm", "pending_confirm", vendor_id=None, parent_attempt_id=placed, order={"target_ref": "q-1"})
    await attempt("confirm", "working", parent_attempt_id=placed, order={"target_ref": "q-2"})

    assert [o.attempt_id for o in await _listed(users[0])] == [placed]


async def test_a_released_order_is_never_behind_its_question(users, attempt):
    """Until a read moves the placement, only the confirm says it went out."""
    placed = await attempt("place", "pending_confirm", days_ago=1)
    confirm = await attempt("confirm", "filled", parent_attempt_id=placed, order={"target_ref": "q-1"}, filled_qty=12)

    assert [o.attempt_id for o in await _listed(users[0])] == [placed, confirm]


async def test_a_fill_only_the_cancel_reports_is_the_orders(users, attempt):
    """The broker names it in the cancel's answer and drops the order from its list."""
    placed = await attempt("place", "cancelled", days_ago=1, filled_qty=1, avg_fill_price=100)
    await attempt(
        "cancel", "cancelled", parent_attempt_id=placed, order={"target_ref": "9"}, filled_qty=4, avg_fill_price=169,
    )
    [order] = await _listed(users[0], state="filled")
    assert (order.attempt_id, order.filled_qty, order.avg_fill_price) == (placed, "4", "169")
    assert await _listed(users[0], state="unfilled") == []


@pytest_asyncio.fixture(loop_scope="session")
async def changed(attempt):
    """An order whose broker gave it a new id, ``10``, when its price was changed."""
    placed = await attempt("place", "cancelled", days_ago=3, completed_at=NOW - timedelta(days=2))
    change = await attempt(
        "replace", "working", vendor_id="10", days_ago=2, parent_attempt_id=placed,
        order={"target_ref": "9", "limit_price": "175"},
    )
    return placed, change


# The link is missing on a cancel recorded before the lookup followed a change.
@pytest.mark.parametrize("linked", [True, False])
async def test_a_cancel_of_a_changed_order_is_told_by_the_change(users, attempt, changed, linked):
    placed, change = changed
    cancel = await attempt(
        "cancel", "cancelled", vendor_id="10", parent_attempt_id=placed if linked else None,
        order={"target_ref": "10"}, filled_qty=4, avg_fill_price=174, completed_at=NOW,
    )

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, change}
    assert [a.attempt_id for a in listed[change].amendments] == [cancel]
    # A broker can stop listing the order once it ends, so no read may ever settle the change.
    assert (listed[change].status, listed[change].completed_at) == ("cancelled", NOW)
    assert await _listed(users[0], state="open") == []
    # What the cancel alone learned is the changed order's, never the old id's.
    assert (listed[change].filled_qty, listed[placed].filled_qty) == ("4", None)
    assert listed[change].target_order.instrument["symbol"] == "AAPL"


async def test_an_order_changed_twice_keeps_a_row_per_id(users, attempt, changed):
    placed, change = changed
    again = await attempt(
        "replace", "working", vendor_id="11", days_ago=1, parent_attempt_id=placed, order={"target_ref": "10"},
    )
    cancel = await attempt("cancel", "cancelled", vendor_id="11", parent_attempt_id=placed, order={"target_ref": "11"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, change, again}
    assert [a.attempt_id for a in listed[again].amendments] == [cancel]
    assert listed[change].amendments == []


async def test_a_changed_orders_new_id_leads_back_to_its_placement(users, attempt, changed, monkeypatch):
    from src.packs.finance.database import order_attempts
    from src.server.database import pool
    from tests.integration.thread_fixtures import app_rows

    app_rows(monkeypatch)  # the lookup reads the application pool's tuple rows
    monkeypatch.setattr(order_attempts, "get_db_connection", pool.get_db_connection)

    async def parent(order_id, *, user=users[0], account="1", follow_changes=True):
        return await order_attempts.latest_attempt_for_vendor_order(
            user, "moomoo", order_id, account_ref=account, follow_changes=follow_changes
        )

    placed, _ = changed
    await attempt("replace", "working", vendor_id="11", parent_attempt_id=placed, order={"target_ref": "10"})
    assert [await parent(i) for i in ("9", "10", "11", "12")] == [placed, placed, placed, None]
    assert await parent("10", account="2") is None and await parent("10", user=users[1]) is None

    # The placement of the old id is no answer to who a confirm of the new one releases.
    assert await parent("10", follow_changes=False) is None

    # An id that came round again names whichever order had it last.
    await attempt("place", "filled", vendor_id="10", days_ago=8, completed_at=NOW - timedelta(days=7))
    assert await parent("10") == placed and await parent("10", follow_changes=False) is None
    # A change the broker may not have taken has not got the id.
    another = await attempt("place", "working", vendor_id="20", days_ago=1)
    await attempt("replace", "unknown", vendor_id="10", parent_attempt_id=another, order={"target_ref": "20"})
    assert await parent("10") == placed
    later = await attempt("place", "working", vendor_id="10")
    assert await parent("10") == later


async def test_a_cancel_counts_for_one_of_two_orders_that_had_the_id(users, attempt, changed):
    """The change can read as working for good, so its lifetime alone rules nothing out."""
    _, change = changed
    later = await attempt("place", "working", vendor_id="10", days_ago=1)
    cancel = await attempt(
        "cancel", "cancelled", vendor_id="10", parent_attempt_id=later, order={"target_ref": "10"}, filled_qty=4,
    )

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert [a.attempt_id for a in listed[later].amendments] == [cancel] and listed[later].filled_qty == "4"
    assert listed[change].amendments == [] and listed[change].filled_qty is None
    assert listed[change].status == "working"


async def test_a_change_borrows_nothing_from_a_later_order_with_its_id(users, attempt, changed):
    _, change = changed
    later = await attempt(
        "place", "filled", vendor_id="10", days_ago=1, filled_qty=12, avg_fill_price=170, completed_at=NOW,
    )

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert (listed[later].status, listed[later].filled_qty) == ("filled", "12")
    assert (listed[change].status, listed[change].filled_qty) == ("working", None)


async def test_a_cancel_linked_to_a_placement_is_not_about_a_change_with_no_link(users, attempt):
    old = await attempt("place", "filled", vendor_id="10", days_ago=8, completed_at=NOW - timedelta(days=7))
    change = await attempt("replace", "working", vendor_id="10", days_ago=2, order={"target_ref": "9"})
    cancel = await attempt("cancel", "cancelled", vendor_id="10", parent_attempt_id=old, order={"target_ref": "10"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert [a.attempt_id for a in listed[old].amendments] == [cancel] and listed[change].amendments == []


@pytest.mark.parametrize("status", ["pending_confirm", "unknown"])
async def test_a_change_the_broker_did_not_take_stands_for_no_order(users, attempt, status):
    placed = await attempt("place", "working", days_ago=2)
    change = await attempt(
        "replace", status, vendor_id="10", days_ago=1, parent_attempt_id=placed,
        order={"target_ref": "9"},
    )
    cancel = await attempt("cancel", "cancelled", vendor_id="10", parent_attempt_id=placed, order={"target_ref": "10"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, change, cancel} and listed[change].status == status
    assert change in {o.attempt_id for o in await _listed(users[0], state="open")}
    assert change not in {o.attempt_id for o in await _listed(users[0], state="unfilled")}


async def test_a_question_about_a_changed_order_ends_with_the_order(users, attempt, changed, db_conn):
    _, change = changed
    await db_conn.execute(
        "UPDATE order_attempts SET route = %s WHERE attempt_id = %s", (Json({"confirm_token": "q-1"}), change)
    )
    sent = await attempt("cancel", "working", vendor_id="10", days_ago=1, order={"target_ref": "10"})
    [asking] = [o for o in await _listed(users[0], state="open") if o.attempt_id == change]
    assert asking.status == "pending_confirm" and [a.attempt_id for a in asking.amendments] == [sent]

    await attempt("cancel", "cancelled", vendor_id="10", order={"target_ref": "10"}, completed_at=NOW)
    [ended] = [o for o in await _listed(users[0], state="unfilled") if o.attempt_id == change]
    assert ended.status == "cancelled"


async def test_a_question_about_a_changed_order_stays_on_the_list(users, attempt, changed):
    question = await attempt(
        "confirm", "pending_confirm", vendor_id=None, order={"target_ref": "10"}, route=Json({"confirm_token": "q-2"}),
    )
    assert question in {o.attempt_id for o in await _listed(users[0], state="open")}


async def test_a_question_about_a_change_outlives_a_read_of_the_order(users, attempt):
    """The sweep finds the order as it was and writes that on the change."""
    placed = await attempt("place", "working", days_ago=3)
    change = await attempt(
        "replace", "working", days_ago=2, parent_attempt_id=placed,
        order={"target_ref": "9", "limit_price": "175"}, route=Json({"confirm_token": "q-1"}),
    )
    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, change}
    assert listed[change].status == "pending_confirm" and listed[placed].amendments == []

    second = await attempt(
        "confirm", "pending_confirm", vendor_id=None, days_ago=1, parent_attempt_id=change,
        order={"target_ref": "q-1"}, route=Json({"confirm_token": "q-2"}),
    )
    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, second}
    assert listed[second].target_order.side == "buy"

    await attempt("confirm", "working", parent_attempt_id=change, order={"target_ref": "q-2"})
    [order] = await _listed(users[0])
    assert [a.attempt_id for a in order.amendments] == [change]
    # Opened by its own link, the answer in the middle is not asking either.
    middle = attempt_row_to_response(await order_history.get_order(users[0], second))
    assert (middle.status, middle.is_open) == ("submitted", False)


async def test_a_confirm_that_names_only_the_order_answers_what_was_asked(users, attempt):
    placed = await attempt("place", "working", days_ago=3)
    change = await attempt(
        "replace", "working", days_ago=2, parent_attempt_id=placed, order={"target_ref": "9"},
        route=Json({"confirm_token": "cfm-9"}),
    )
    await attempt("confirm", "working", days_ago=1, parent_attempt_id=placed, order={"target_ref": "9"})
    [order] = await _listed(users[0])
    assert [a.attempt_id for a in order.amendments] == [change]

    # One asked since is a new question.
    later = await attempt(
        "replace", "working", parent_attempt_id=placed, order={"target_ref": "9"}, route=Json({"confirm_token": "cfm-10"}),
    )
    assert {o.attempt_id for o in await _listed(users[0])} == {placed, later}


async def test_a_question_asked_after_the_answer_was_sent_is_still_asking(users, attempt):
    """Proposed first and approved last, so the older row holds the newer question."""
    placed = await attempt("place", "working", days_ago=4)
    held = await attempt(
        "replace", "working", days_ago=3, dispatched_at=NOW, parent_attempt_id=placed, order={"target_ref": "9"},
        route=Json({"confirm_token": "cfm-2"}),
    )
    await attempt("confirm", "working", days_ago=1, parent_attempt_id=placed, order={"target_ref": "9"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, held}
    assert listed[held].status == "pending_confirm" and listed[placed].amendments == []


async def test_a_confirm_of_an_order_placed_elsewhere_is_told_by_what_it_answered(users, attempt):
    """It names the order, no row here placed it, and so it is written with no parent."""
    change = await attempt(
        "replace", "filled", days_ago=2, order={"target_ref": "9", "qty": "5"}, route=Json({"confirm_token": "cfm-9"}),
    )
    confirm = await attempt("confirm", "filled", days_ago=1, order={"target_ref": "9"})
    assert [o.attempt_id for o in await _listed(users[0])] == [change]
    assert attempt_row_to_response(await order_history.get_order(users[0], confirm)).target_order.qty == "5"

    # With nothing asked, it is all there is to say about that order.
    alone = await attempt("confirm", "filled", vendor_id="10", order={"target_ref": "10"})
    assert {o.attempt_id for o in await _listed(users[0])} == {change, alone}


async def test_an_unanswered_question_ends_with_its_order(users, attempt):
    placed = await attempt("place", "filled", days_ago=2)
    change = await attempt(
        "replace", "filled", days_ago=1, parent_attempt_id=placed, order={"target_ref": "9"},
        route=Json({"confirm_token": "q-1"}),
    )
    await attempt(
        "confirm", "pending_confirm", vendor_id=None, parent_attempt_id=change, order={"target_ref": "q-1"},
        route=Json({"confirm_token": "q-2"}),
    )
    assert [o.attempt_id for o in await _listed(users[0])] == [placed]


async def test_an_order_cancelled_part_way_counts_as_one_that_traded(users, attempt):
    part = await attempt("place", "cancelled", vendor_id="a", filled_qty=4)
    none = await attempt("place", "expired", vendor_id="b", filled_qty=0)
    away = await attempt("stage", "handed_off", vendor_id="c")

    by_state = {s: [o.attempt_id for o in await _listed(users[0], state=s)] for s in ("filled", "unfilled", "handed_off", "open")}
    assert by_state == {"filled": [part], "unfilled": [none], "handed_off": [away], "open": []}


async def test_an_order_placed_elsewhere_is_one_row_however_often_watched(users, attempt):
    """A watch belongs to a thread, so two threads each write one."""
    await attempt("watch", "working", updated_at=NOW - timedelta(days=2))
    latest = await attempt("watch", "cancelled", days_ago=5, updated_at=NOW)
    cancel = await attempt("cancel", "cancelled", order={"target_ref": "9"})
    [order] = await _listed(users[0])
    assert order.attempt_id == latest and [a.attempt_id for a in order.amendments] == [cancel]


async def test_an_order_another_thread_still_watches_is_open(users, attempt, wait_on):
    """The latest watch speaks for the order, and its own wakeup may be the one that lapsed."""
    older = await attempt("watch", "working", updated_at=NOW - timedelta(days=2))
    latest = await attempt("watch", "working", updated_at=NOW)
    [order] = await _listed(users[0])
    assert (order.attempt_id, order.is_open) == (latest, False)

    await wait_on(older)
    [order] = await _listed(users[0], state="open")
    assert (order.attempt_id, order.is_open) == (latest, True)


async def test_a_watch_is_dated_by_whatever_still_reads_its_order(users, attempt):
    """Its wakeup fired, and the cancel sent since is what the reconciler reads.
    A change nobody has approved is written later still, and is no word of the order."""
    read = NOW + timedelta(days=1)
    watch = await attempt("watch", "partially_filled", updated_at=NOW - timedelta(days=2))
    await attempt("cancel", "working", updated_at=read, order={"target_ref": "9"}, server="again")
    await attempt("replace", "proposed", updated_at=read + timedelta(days=1), order={"target_ref": "9"})
    order = {o.attempt_id: o for o in await _listed(users[0])}[watch]
    assert (order.is_open, order.updated_at) == (True, read)
    row = await order_history.get_order(users[0], watch)
    assert (row["updated_at"], row["read_server"]) == (read, "again")
    assert row["server"] != "again"


async def test_changes_are_told_in_the_order_they_were_sent(users, attempt):
    placed = await attempt("place", "working", days_ago=4)
    held = await attempt("replace", "working", days_ago=3, dispatched_at=NOW, order={"target_ref": "9", "qty": "8"})
    sooner = await attempt("replace", "working", days_ago=2, order={"target_ref": "9", "qty": "7"})
    [order] = await _listed(users[0])
    assert order.attempt_id == placed and [a.attempt_id for a in order.amendments] == [sooner, held]


@pytest.mark.parametrize(("older", "newer"), [("rejected_by_vendor", "rejected_by_vendor"), ("unknown", "working")])
async def test_watches_fold_however_the_order_stood(users, attempt, older, newer):
    await attempt("watch", older, updated_at=NOW - timedelta(days=2))
    latest = await attempt("watch", newer, updated_at=NOW)
    assert [o.attempt_id for o in await _listed(users[0])] == [latest]


async def test_a_watch_is_open_only_while_something_reads_it(users, attempt):
    """With no wakeup waiting on it the reconciler leaves it as it last stood."""
    watch = await attempt("watch", "working", days_ago=30)
    [row] = await _listed(users[0])
    assert row.attempt_id == watch and row.is_open is False

    # Over an order placed here it would be that order a second time.
    placed = await attempt("place", "working")
    assert [(o.attempt_id, o.is_open) for o in await _listed(users[0])] == [(placed, True)]


async def test_a_watch_nothing_reads_ends_with_the_cancel_that_ended_the_order(users, attempt):
    watch = await attempt("watch", "working", days_ago=30, updated_at=NOW - timedelta(days=30))
    cancel = await attempt("cancel", "submitted", order={"target_ref": "9"})
    # The reconciler still reads the cancel, so the order is still followed.
    [order] = await _listed(users[0], state="open")
    assert (order.attempt_id, order.status, order.is_open) == (watch, "working", True)

    ended = await attempt("cancel", "cancelled", order={"target_ref": "9"}, completed_at=NOW)
    [order] = await _listed(users[0], state="unfilled")
    assert (order.attempt_id, order.status, order.completed_at) == (watch, "cancelled", NOW)
    assert {a.attempt_id for a in order.amendments} == {cancel, ended}


@pytest.mark.parametrize("status", ["proposed", "pending_confirm", "unknown", "rejected_by_vendor", "refused", "failed"])
async def test_a_call_the_broker_did_not_take_keeps_its_row(users, attempt, status):
    placed = await attempt("place", "working", days_ago=1)
    cancel = await attempt("cancel", status, parent_attempt_id=placed, order={"target_ref": "9", "asset_class": "other"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {placed, cancel}
    assert listed[placed].amendments == []
    assert listed[cancel].target_order.instrument["symbol"] == "AAPL"
    # Its own class is the parser's "other"; the filter goes by the order's.
    assert {o.attempt_id for o in await _listed(users[0], asset_class="equity")} == {placed, cancel}


async def test_a_confirm_names_the_order_and_not_the_cancel_it_answers(users, attempt):
    placed = await attempt("place", "working", days_ago=2)
    cancel = await attempt("cancel", "pending_confirm", parent_attempt_id=placed, order={"target_ref": "9"}, days_ago=1)
    confirm = await attempt("confirm", "proposed", parent_attempt_id=cancel, order={"target_ref": "token"}, vendor_id=None)

    row = await order_history.get_order(users[0], confirm)
    assert attempt_row_to_response(row).target_order.side == "buy"


async def test_the_same_id_in_another_account_or_at_another_user_is_another_order(users, attempt):
    owner, other = users
    placed = await attempt("place", "working", days_ago=1)
    elsewhere = await attempt("cancel", "cancelled", order={"target_ref": "9"}, account_ref="2")
    stranger = await attempt("cancel", "cancelled", user=other, order={"target_ref": "9"}, parent_attempt_id=placed)

    listed = {o.attempt_id: o for o in await _listed(owner)}
    assert set(listed) == {placed, elsewhere} and listed[placed].amendments == []
    [theirs] = await _listed(other)
    assert theirs.attempt_id == stranger and theirs.target_order is None
    assert await order_history.get_order(other, placed) is None


async def test_an_id_that_comes_round_again_is_another_order(users, attempt):
    """IBKR numbers drafts from 100 for every account and names none of them."""
    first = await attempt("stage", "handed_off", days_ago=9, completed_at=NOW - timedelta(days=8))
    second = await attempt("stage", "cancelled", days_ago=2, completed_at=NOW)
    undo = await attempt("unstage", "cancelled", days_ago=1, completed_at=NOW, parent_attempt_id=second, order={"target_ref": "9"})

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {first, second} and listed[first].amendments == []
    assert [a.attempt_id for a in listed[second].amendments] == [undo]


async def test_an_order_borrows_nothing_from_one_that_had_ended(users, attempt, wait_on):
    old = await attempt("place", "filled", days_ago=9, completed_at=NOW - timedelta(days=8), filled_qty=12, avg_fill_price=170)
    watch = await attempt("watch", "working", days_ago=1)
    await wait_on(watch)

    listed = {o.attempt_id: o for o in await _listed(users[0])}
    assert set(listed) == {old, watch}
    assert (listed[watch].status, listed[watch].is_open, listed[watch].filled_qty) == ("working", True, None)


async def test_open_orders_come_first_and_every_page_carries_on(users, attempt):
    old_open = await attempt("place", "working", vendor_id="a", days_ago=60)
    proposed = await attempt("place", "proposed", vendor_id=None, days_ago=3)
    settled = [await attempt("place", "filled", vendor_id=f"s{n}", days_ago=n) for n in range(3)]

    seen, cursor = [], None
    for _ in range(5):
        rows, cursor = await order_history.list_orders(users[0], cursor=cursor, limit=1)
        seen += [row["attempt_id"] for row in rows]
    assert seen == [proposed, old_open, *settled]
    assert cursor is None


async def test_facets_read_the_whole_ledger(users, attempt):
    await attempt("place", "filled")
    await attempt("stage", "handed_off", vendor="webull", mode="staged", order={}, days_ago=400)

    assert await order_history.order_facets(users[0]) == {
        "vendors": ["moomoo", "webull"], "modes": ["live", "staged"], "asset_classes": ["equity"], "handed_off": True,
    }
    assert (await order_history.order_facets(users[1]))["vendors"] == []
