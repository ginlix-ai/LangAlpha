"""Who hears what happens in a shared workspace.

An event on an organization's channel reaches a feed connection only while
its account reaches the workspace, read again for every event: a member
removed, suspended, or out of the feature hears nothing more, told once that
they lost it; an organization member outside the workspace and an account of
another organization hear nothing at all, not even that something happened.
A deleted workspace is told as deleted to those who reached it. Personal
events never go to an organization's channel.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Optional
from unittest.mock import AsyncMock

import pytest

from src.server.ports import thread_lifecycle_feed as feed_mod
from src.server.services import thread_feed
from src.server.services.runs import user_feed
from src.server.services.shared_workspaces import feed
from src.server.services.shared_workspaces.feed import (
    ACCESS_ENDED_EVENT,
    MEMBERS_EVENT,
    WORKSPACE_EVENT,
    Reach,
    SharedFeed,
)

pytestmark = pytest.mark.asyncio

ORG, OTHER_ORG = "org-n", "org-h"
W, W2 = "ws-desk", "ws-other"
MAYA, LEE = "maya", "lee"


class _Reaches:
    """``reach_of`` as the database would answer it, changed by the test."""

    def __init__(self, **by_user: Optional[Reach]) -> None:
        self.by_user = dict(by_user)
        self.fail = False
        self.deleted: set[str] = set()
        #: Accounts taken out of a workspace before it was deleted.
        self.removed: set[str] = set()
        self.reads = 0

    async def __call__(self, user_id: str, **_: object) -> Optional[Reach]:
        self.reads += 1
        if self.fail:
            raise RuntimeError("database unavailable")
        return self.by_user.get(user_id)


@pytest.fixture
def reaches(monkeypatch) -> _Reaches:
    r = _Reaches()
    monkeypatch.setattr(feed, "reach_of", r)

    async def _deleted(workspace_id: str, user_id: str) -> bool:
        return workspace_id in r.deleted and user_id not in r.removed

    monkeypatch.setattr(feed, "_deleted", _deleted)
    return r


def _thread_event(workspace_id: str = W, **extra) -> dict:
    return {
        "v": 1,
        "type": "run_started",
        "thread_id": "t-1",
        "workspace_id": workspace_id,
        "run_id": "r-1",
        "run_seq": 4,
        "status": "running",
        feed_mod.SENDER_KEY: MAYA,
        **extra,
    }


async def _open(reaches: _Reaches, user: str, *workspaces: str, org: str = ORG) -> SharedFeed:
    reaches.by_user[user] = Reach(org, frozenset(workspaces))
    opened = await SharedFeed.open(user)
    assert opened is not None
    return opened


async def test_an_account_that_reaches_no_shared_workspace_opens_nothing(reaches):
    reaches.by_user[LEE] = None
    assert await SharedFeed.open(LEE) is None
    reaches.fail = True
    assert await SharedFeed.open(LEE) is None


async def test_a_member_hears_the_event_without_its_sender_field(reaches):
    lee = await _open(reaches, LEE, W)

    (frame,) = await lee.on_event(_thread_event())

    assert frame["type"] == "run_started" and frame["workspace_id"] == W
    assert feed_mod.SENDER_KEY not in frame


async def test_an_org_member_outside_the_workspace_hears_nothing(reaches):
    nate = await _open(reaches, "nate", W2)

    assert await nate.on_event(_thread_event()) == []
    assert await nate.on_event({"v": 1, "type": MEMBERS_EVENT, "workspace_id": W}) == []
    assert await nate.on_event({"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "deleted"}) == []


async def test_a_member_removed_hears_once_that_they_lost_it_and_nothing_after(reaches):
    lee = await _open(reaches, LEE, W, W2)
    reaches.by_user[LEE] = Reach(ORG, frozenset({W2}))

    frames = await lee.on_event(_thread_event())
    assert frames == [{"v": 1, "type": ACCESS_ENDED_EVENT, "workspace_id": W}]
    assert await lee.on_event(_thread_event()) == []
    assert await lee.reconcile() == []
    # The workspace still reached is heard as before.
    assert [f["type"] for f in await lee.on_event(_thread_event(W2))] == ["run_started"]


@pytest.mark.parametrize("why", ["suspended", "feature off", "left the organization"])
async def test_an_account_that_can_reach_none_now_hears_nothing(reaches, why):
    """Each makes ``reach_of`` None: the account is told once of what it lost."""
    lee = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = None

    assert await lee.on_event(_thread_event()) == [
        {"v": 1, "type": ACCESS_ENDED_EVENT, "workspace_id": W}
    ]
    assert await lee.on_event(_thread_event()) == []


async def test_an_account_moved_to_another_organization_hears_nothing_of_this_one(reaches):
    lee = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = Reach(OTHER_ORG, frozenset({W}))

    frames = await lee.on_event(_thread_event())
    assert [f["type"] for f in frames] == [ACCESS_ENDED_EVENT]


async def test_a_failed_reach_read_passes_nothing_on(reaches):
    """Nor does it leave the reach held fit to publish a snapshot on, which
    could show what the account has lost since."""
    lee = await _open(reaches, LEE, W)
    assert lee.fresh
    reaches.fail = True

    assert await lee.on_event(_thread_event()) == []
    assert not lee.fresh
    assert await lee.reconcile() == []
    assert not lee.fresh
    reaches.fail = False
    assert [f["type"] for f in await lee.on_event(_thread_event())] == ["run_started"]
    assert lee.fresh


async def test_an_account_that_cannot_be_read_keeps_what_it_reached(monkeypatch):
    """An outage is not a loss: taken for one, every open page would be told
    its access had ended. Nothing is passed on until the account reads again."""
    from src.server.services import account

    seats = {"unknown": False}

    async def _seat(user_id):
        if seats["unknown"]:
            raise account.AccountUnknown()
        return SimpleNamespace(org_id=ORG, team_ids=frozenset())

    async def _rows(user_id, org_id, team_ids):
        return [(SimpleNamespace(workspace_id=W), None)]

    monkeypatch.setattr(feed.access, "caller_seat", _seat)
    monkeypatch.setattr(feed.db, "list_for_member", _rows)
    lee = await SharedFeed.open(LEE)
    seats["unknown"] = True

    assert await lee.reconcile() == []
    assert not lee.fresh
    assert await lee.on_event(_thread_event()) == []
    assert lee.workspace_ids == [W]
    # Elsewhere an unreadable account reaches none.
    assert await feed.reach_of(LEE) is None
    seats["unknown"] = False
    assert [f["type"] for f in await lee.on_event(_thread_event())] == ["run_started"]
    assert lee.fresh


async def test_an_account_moved_to_another_organization_gets_a_feed_for_it(reaches):
    lee = await _open(reaches, LEE, W)
    assert lee.moved_on() is None
    reaches.by_user[LEE] = Reach(OTHER_ORG, frozenset({W2}))

    assert [f["type"] for f in await lee.reconcile()] == [ACCESS_ENDED_EVENT]
    there = lee.moved_on()
    assert (there.reach, there.channel) == (
        Reach(OTHER_ORG, frozenset({W2})), feed_mod.shared_events_channel(OTHER_ORG)
    )


async def test_a_member_added_hears_from_the_next_event(reaches):
    nate = await _open(reaches, "nate", W2)
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert [f["type"] for f in await nate.on_event({"v": 1, "type": MEMBERS_EVENT, "workspace_id": W})] == [
        MEMBERS_EVENT
    ]


async def test_a_deleted_workspace_is_told_as_deleted_to_those_who_reached_it(reaches):
    lee = await _open(reaches, LEE, W)
    nate = await _open(reaches, "nate", W2)
    deleted = {"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "deleted"}
    reaches.by_user[LEE] = Reach(ORG, frozenset())
    reaches.deleted.add(W)

    assert await lee.on_event(deleted) == [deleted]
    assert await nate.on_event(deleted) == []
    # Told it was deleted, not also that they lost it.
    assert await lee.reconcile() == []


async def test_a_member_removed_before_the_delete_only_learns_they_lost_it(reaches):
    """A connection's reach can be older than a removal. Whether the
    workspace still exists is not theirs to learn, by event or by reconcile."""
    deleted = {"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "deleted"}
    ended = [{"v": 1, "type": ACCESS_ENDED_EVENT, "workspace_id": W}]
    reaches.deleted.add(W)
    reaches.removed.add(LEE)

    by_event = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = Reach(ORG, frozenset())
    assert await by_event.on_event(deleted) == ended

    reaches.by_user[LEE] = Reach(ORG, frozenset({W}))
    by_reconcile = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = Reach(ORG, frozenset())
    assert await by_reconcile.reconcile() == ended


async def test_a_workspace_found_gone_before_its_event_is_told_as_deleted(reaches):
    """The reach can be read between the delete and its event: the loss is
    told as the deletion it was, and the event then adds nothing."""
    lee = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = Reach(ORG, frozenset())
    reaches.deleted.add(W)

    assert await lee.reconcile() == [
        {"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "deleted"}
    ]
    deleted = {"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "deleted"}
    assert await lee.on_event(deleted) == []


async def test_a_turn_paused_for_its_sender_reads_as_running_to_others(reaches):
    paused = _thread_event(type="run_settled", status="interrupted", interrupt_reason="user_question")
    lee = await _open(reaches, LEE, W)
    maya = await _open(reaches, MAYA, W)

    (to_lee,) = await lee.on_event(paused)
    (to_maya,) = await maya.on_event(paused)

    assert (to_lee["status"], to_lee["interrupt_reason"]) == ("running", None)
    assert (to_maya["status"], to_maya["interrupt_reason"]) == ("interrupted", "user_question")


async def test_reconcile_tells_a_lost_workspace_once(reaches):
    lee = await _open(reaches, LEE, W)
    reaches.by_user[LEE] = Reach(ORG, frozenset())

    assert await lee.reconcile() == [{"v": 1, "type": ACCESS_ENDED_EVENT, "workspace_id": W}]
    assert await lee.reconcile() == []


# ---------------------------------------------------------------------------
# Progress events, which come every second, read the reach less often
# ---------------------------------------------------------------------------


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch) -> _Clock:
    c = _Clock()
    monkeypatch.setattr(feed.time, "monotonic", c)
    return c


def _progress(workspace_id: str = W) -> dict:
    return {**_thread_event(workspace_id), "type": "command_progress", "records": []}


async def test_progress_events_read_the_reach_at_most_every_few_seconds(reaches, clock):
    lee = await _open(reaches, LEE, W)
    reaches.reads = 0

    assert len(await lee.on_event(_progress())) == 1
    clock.now += feed.PROGRESS_REACH_S - 1
    assert len(await lee.on_event(_progress())) == 1
    assert reaches.reads == 1

    # Every other event still reads it, and so renews it for progress.
    await lee.on_event(_thread_event())
    await lee.on_event(_thread_event())
    assert reaches.reads == 3
    clock.now += feed.PROGRESS_REACH_S - 1
    await lee.on_event(_progress())
    assert reaches.reads == 3

    clock.now += 1
    await lee.on_event(_progress())
    assert reaches.reads == 4


async def test_a_member_removed_stops_hearing_progress_once_the_reach_is_read_again(reaches, clock):
    lee = await _open(reaches, LEE, W)
    await lee.on_event(_progress())
    reaches.by_user[LEE] = Reach(ORG, frozenset())

    # Within the pace, the reach this connection holds still passes it.
    assert [f["type"] for f in await lee.on_event(_progress())] == ["command_progress"]
    clock.now += feed.PROGRESS_REACH_S
    assert await lee.on_event(_progress()) == [
        {"v": 1, "type": ACCESS_ENDED_EVENT, "workspace_id": W}
    ]
    assert await lee.on_event(_progress()) == []


async def test_a_reconcile_renews_the_reach_progress_is_passed_on_by(reaches, clock):
    lee = await _open(reaches, LEE, W)
    reaches.reads = 0
    await lee.reconcile()
    await lee.on_event(_progress())
    assert reaches.reads == 1


# ---------------------------------------------------------------------------
# A workspace the account does not reach is not asked about at every event
# ---------------------------------------------------------------------------


def _at(revision: int, workspace_id: str = W, **extra) -> dict:
    return _thread_event(workspace_id, **{feed_mod.ACCESS_REVISION_KEY: revision, **extra})


async def test_events_of_a_workspace_outside_the_reach_are_asked_about_once(reaches):
    nate = await _open(reaches, "nate", W2)
    reaches.reads = 0

    for event in (_at(3), _at(3), _at(3, type="run_settled"), _at(2), _progress() | _at(3, type="command_progress")):
        assert await nate.on_event(event) == []
    assert reaches.reads == 1
    # Another workspace outside is a question of its own.
    assert await nate.on_event(_at(3, "ws-third")) == []
    assert reaches.reads == 2


async def test_a_member_added_hears_the_next_event_though_the_change_was_never_told(reaches):
    """The ``shared_members`` event is best effort. The revision on the
    workspace's next event says its access moved."""
    nate = await _open(reaches, "nate", W2)
    assert await nate.on_event(_at(3)) == []
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    (frame,) = await nate.on_event(_at(4))
    assert frame["type"] == "run_started"
    assert feed_mod.ACCESS_REVISION_KEY not in frame


@pytest.mark.parametrize(
    "event",
    [
        {"v": 1, "type": MEMBERS_EVENT, "workspace_id": W},
        {"v": 1, "type": WORKSPACE_EVENT, "workspace_id": W, "change": "updated"},
        _thread_event(),
    ],
    ids=["members", "workspace", "no revision"],
)
async def test_an_event_that_cannot_rule_out_a_change_reads_the_reach(reaches, event):
    nate = await _open(reaches, "nate", W2)
    assert await nate.on_event(_at(3)) == []
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert len(await nate.on_event(event)) == 1


async def test_a_workspace_reached_is_read_again_at_every_event_of_an_unmoved_revision(reaches):
    """What the account has comes from its own side too (its team, its
    organization, a suspension), which moves no workspace's revision."""
    lee = await _open(reaches, LEE, W)
    assert len(await lee.on_event(_at(3))) == 1
    reaches.by_user[LEE] = Reach(ORG, frozenset())
    assert [f["type"] for f in await lee.on_event(_at(3))] == [ACCESS_ENDED_EVENT]

    # Lost, then reached again through a team: the reconcile finds it.
    assert await lee.on_event(_at(3)) == []
    reaches.by_user[LEE] = Reach(ORG, frozenset({W}))
    await lee.reconcile()
    assert len(await lee.on_event(_at(3))) == 1


async def test_a_failed_read_leaves_nothing_ruled_out(reaches):
    nate = await _open(reaches, "nate", W2)
    assert await nate.on_event(_at(3)) == []
    reaches.fail = True
    assert await nate.reconcile() == []
    reaches.fail = False
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert len(await nate.on_event(_at(3))) == 1
    assert nate.fresh


async def test_an_account_shut_out_of_shared_workspaces_rules_nothing_out(reaches):
    """The feature turned off and on again for the account moves no
    workspace's revision, and nothing tells the feed of it."""
    nate = await _open(reaches, "nate", W2)
    reaches.by_user["nate"] = None
    await nate.on_event(_at(3))
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert len(await nate.on_event(_at(3))) == 1


async def test_an_account_let_back_in_is_asked_about_what_was_outside_before(reaches):
    """It can be let back in with a team it did not have, and a read made
    while it was out is all that says so."""
    nate = await _open(reaches, "nate", W2)
    assert await nate.on_event(_at(3)) == []
    reaches.by_user["nate"] = None
    await nate.reconcile()
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert len(await nate.on_event(_at(3))) == 1


async def test_the_read_made_as_it_subscribes_lets_no_progress_by(reaches, clock):
    lee = await _open(reaches, LEE, W)
    await lee.reconcile(attaching=True)
    reaches.by_user[LEE] = Reach(ORG, frozenset())

    assert [f["type"] for f in await lee.on_event(_progress())] == [ACCESS_ENDED_EVENT]


async def test_progress_is_not_passed_on_by_a_reach_whose_last_read_failed(reaches, clock):
    lee = await _open(reaches, LEE, W)
    assert len(await lee.on_event(_progress())) == 1
    reaches.fail = True
    assert await lee.reconcile() == []

    assert await lee.on_event(_progress()) == []


async def test_a_progress_event_passed_by_on_an_older_read_rules_nothing_out(reaches, clock):
    """Within the pace no read is made, so nothing is known as of this event."""
    nate = await _open(reaches, "nate", W2)
    await nate.reconcile()
    reaches.by_user["nate"] = Reach(ORG, frozenset({W, W2}))

    assert await nate.on_event(_at(4, type="command_progress")) == []
    assert len(await nate.on_event(_at(4))) == 1


# ---------------------------------------------------------------------------
# Which channel an event goes to
# ---------------------------------------------------------------------------


class _Redis:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict]] = []

    async def publish(self, channel: str, data: str) -> None:
        self.sent.append((channel, json.loads(data)))


@pytest.fixture
def redis(monkeypatch) -> _Redis:
    r = _Redis()

    class _Cache:
        enabled = True
        client = r

    monkeypatch.setattr(feed_mod, "get_cache_client", lambda: _Cache())
    return r


async def test_a_reach_notice_that_cannot_be_sent_fails(redis, monkeypatch):
    """No workspace's event tells of it later, so the auth service has to know
    to send it again."""
    await feed.publish_reach_changed(LEE)
    assert [c for c, _ in redis.sent] == [feed_mod.user_events_channel(LEE)]
    monkeypatch.setattr(redis, "publish", AsyncMock(side_effect=ConnectionError("redis is gone")))
    with pytest.raises(ConnectionError):
        await feed.publish_reach_changed(LEE)


async def test_a_personal_event_goes_to_its_user_only(redis):
    await thread_feed.publish_thread_title(user_id=MAYA, thread_id="t", workspace_id="home", title="x")
    assert [c for c, _ in redis.sent] == [feed_mod.user_events_channel(MAYA)]


async def test_a_shared_event_goes_to_the_organization_and_its_notice_to_the_sender(redis):
    from src.server.contracts.notices import Notice

    await user_feed.publish_run_started(
        user_id=MAYA,
        thread_id="t",
        workspace_id=W,
        run_id="r",
        run_seq=3,
        notification=Notice("started", "Desk", "Checking a price alert…"),
        shared_org=ORG,
    )

    (org_channel, to_org), (own_channel, to_maya) = redis.sent
    assert org_channel == feed_mod.shared_events_channel(ORG)
    assert to_org.get("notification") is None and to_org[feed_mod.SENDER_KEY] == MAYA
    assert own_channel == feed_mod.user_events_channel(MAYA)
    assert to_maya["notification"] is not None


async def test_a_shared_settle_goes_to_the_organization_without_a_cursor(redis):
    await user_feed._exec_user_feed(
        {
            "payload": {
                "user_id": MAYA,
                "thread_id": "t",
                "workspace_id": W,
                "run_id": "r",
                "run_seq": 3,
                "status": "completed",
                "last_seen_run_seq": 3,
                "shared_org_id": ORG,
            }
        }
    )

    ((channel, event),) = redis.sent
    assert channel == feed_mod.shared_events_channel(ORG)
    assert event.get("last_seen_run_seq") is None and event[feed_mod.SENDER_KEY] == MAYA
