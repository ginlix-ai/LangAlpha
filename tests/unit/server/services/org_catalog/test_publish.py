"""Publishing to the organization catalog, and the writes around it.

The database layer is stood in for (``_support.FakeTx`` is what a held item
hands a service), so these pin the rules: who may create an item or add a
version, what is refused before and inside the transaction, which pointers a
publish moves, and what the history records.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from src.server.services import account
from src.server.services.activity import Action
from src.server.services.org_catalog import audience, edit, maintainers, publish, requests, versions
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.policy import ORG_LIBRARY_PUBLISH, PolicyDenied
from tests.unit.server.services.org_catalog._support import FakeTx, holding, item, viewer

CONTENT = publish.Content(
    name="dcf",
    description="Discounted cash flow",
    content_hash="sha256:new",
    archive=b"zip-bytes",
    file_count=2,
    source_kind="skill",
)
PUBLISHER = viewer(user_id="pub-1")
ADMIN = viewer(admin=True, user_id="admin-1")
OTHER = viewer(user_id="other-1")


@pytest.fixture
def activity(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(edit.activity, "record", log)
    return log


@pytest.fixture
def db(monkeypatch):
    """The catalog reads a publish makes, answered as for a name the catalog
    does not hold yet, unless a test says otherwise."""
    state = MagicMock()
    state.row = None
    state.maintainers = []
    state.after = item(item_id="item-1", live_version=1, last_version=1)
    state.tx = FakeTx(created=True, next_version=1)
    state.write = None

    async def by_name(org_id, name, **_):
        return state.row

    async def list_maintainers(item_id, conn=None):
        return state.maintainers

    def open_write(*args, **kwargs):
        state.write = holding(state.tx)
        return state.write(*args, **kwargs)

    monkeypatch.setattr(publish.db, "get_item_by_name", by_name)
    monkeypatch.setattr(publish.db, "list_maintainers", list_maintainers)
    monkeypatch.setattr(publish.db, "get_item", AsyncMock(side_effect=lambda *_, **__: state.after))
    monkeypatch.setattr(publish.db, "write_item_by_name", open_write)
    monkeypatch.setattr(publish.views, "summary", lambda viewer, row: row)
    monkeypatch.setattr(publish, "reserved_skill_names", lambda: frozenset({"built-in"}))
    monkeypatch.setattr(publish.skill_archive_storage, "is_configured", lambda: False)
    return state


def _existing(**overrides):
    return item(**{
        "item_id": "item-1", "last_version": 2, "last_hash": "sha256:old", "live_version": 2,
        **overrides,
    })


async def _refusal(coro) -> CatalogRefusal:
    with pytest.raises(CatalogRefusal) as refused:
        await coro
    return refused.value


async def _denied(coro) -> HTTPException:
    with pytest.raises(PolicyDenied) as refused:
        await coro
    return refused.value


# --- a new item ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_new_name_creates_the_item_with_the_publisher_as_maintainer_and_version_1(db, activity):
    row, version, created = await publish.publish(PUBLISHER, CONTENT, note="first", draft=False)

    assert (version, created, row) == (1, True, db.after)
    tx = db.tx
    assert tx.named("add_maintainer") == [("pub-1", "pub-1")]
    (added,) = tx.named("add_version")
    assert added["publisher_id"] == "pub-1" and added["content_hash"] == "sha256:new"
    assert added["archive_key"] is None and added["archive_blob"] == b"zip-bytes"
    assert added["file_count"] == 2 and added["source_kind"] == "skill"
    (args, kwargs) = db.write.opened[0]
    assert args == ("org-a", "dcf", "pub-1") and kwargs == {"create": True}


@pytest.mark.asyncio
async def test_a_new_item_records_published_in_its_history_and_the_activity_log(db, activity):
    await publish.publish(PUBLISHER, CONTENT, note="first", draft=False)

    (event,) = db.tx.named("event")
    assert event[:3] == ("published", "pub-1", 1)
    assert event[3] == {"draft": False, "note": "first"}
    (call,) = activity.call_args_list
    assert call.args[0] == "pub-1" and call.args[1] is Action.CATALOG_PUBLISHED
    assert call.kwargs["resource"] == ("catalog_item", db.tx.item_id)
    assert call.kwargs["detail"]["skill"] == "dcf" and call.kwargs["detail"]["version"] == 1


@pytest.mark.asyncio
async def test_a_new_item_published_as_a_draft_still_records_published(db, activity):
    await publish.publish(PUBLISHER, CONTENT, note="n", draft=True)
    assert db.tx.named("event")[0][0] == "published"


@pytest.mark.asyncio
async def test_a_reserved_name_is_refused_before_anything_is_read(db):
    reserved = publish.Content(**{**CONTENT.__dict__, "name": "built-in"})

    refused = await _refusal(publish.publish(PUBLISHER, reserved, note="n", draft=False))

    assert refused.status == 409
    assert refused.kind == "reserved_name" and refused.extra["name"] == "built-in"
    assert db.write is None


# --- an item with a name -----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_non_maintainer_who_is_not_an_admin_is_refused_naming_the_maintainers(db):
    db.row = _existing()
    db.maintainers = [{"name": "Mia", "email": "mia@x.test"}, {"name": None, "email": "bo@x.test"}]

    refused = await _refusal(publish.publish(OTHER, CONTENT, note="n", draft=False))

    assert refused.status == 403
    assert refused.kind == "not_maintainer"
    assert refused.extra["maintainers"] == ["Mia", "bo@x.test"]
    assert db.write is None


@pytest.mark.asyncio
async def test_an_org_admin_who_does_not_maintain_the_item_may_publish_a_version(db, activity):
    db.row = _existing()
    db.tx = FakeTx(_existing(), created=False, next_version=3)

    _, version, created = await publish.publish(ADMIN, CONTENT, note="fix", draft=False)

    assert (version, created) == (3, False)
    assert db.tx.named("add_maintainer") == [], "an existing item gains no maintainer by a publish"
    assert db.tx.named("event")[0][0] == "version_published"


@pytest.mark.asyncio
async def test_a_maintainer_publishes_a_version(db, activity):
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True), next_version=3)

    _, version, created = await publish.publish(OTHER, CONTENT, note="fix", draft=False)

    assert (version, created) == (3, False)


@pytest.mark.asyncio
async def test_a_maintainer_removed_while_the_publish_waited_is_refused_inside_the_transaction(db):
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=False))

    refused = await _refusal(publish.publish(OTHER, CONTENT, note="n", draft=False))

    assert refused.kind == "not_maintainer"
    assert db.tx.named("add_version") == []


@pytest.mark.asyncio
async def test_the_same_hash_as_the_last_version_is_unchanged(db):
    db.row = _existing(maintainer=True)
    same = publish.Content(**{**CONTENT.__dict__, "content_hash": "sha256:old"})

    refused = await _refusal(publish.publish(OTHER, same, note="n", draft=False))

    assert (refused.status, refused.kind) == (409, "unchanged")
    assert db.write is None


@pytest.mark.asyncio
async def test_a_hash_that_matches_inside_the_transaction_is_unchanged_too(db):
    """Another publish landed between the read and the lock."""
    db.row = _existing(last_hash="sha256:older", maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True, last_hash="sha256:new"))

    refused = await _refusal(publish.publish(OTHER, CONTENT, note="n", draft=False))

    assert refused.kind == "unchanged"
    assert db.tx.named("add_version") == []


@pytest.mark.asyncio
async def test_a_stale_expected_last_version_is_changed_and_names_the_latest(db):
    db.row = _existing(maintainer=True)

    refused = await _refusal(
        publish.publish(OTHER, CONTENT, note="n", draft=False, expected={"last_version": 1})
    )

    assert (refused.status, refused.kind) == (409, "changed")
    assert refused.extra["last_version"] == 2
    assert db.write is None


@pytest.mark.asyncio
async def test_the_expected_last_version_is_checked_again_inside_the_transaction(db):
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(last_version=3, maintainer=True))

    refused = await _refusal(
        publish.publish(OTHER, CONTENT, note="n", draft=False, expected={"last_version": 2})
    )

    assert refused.kind == "changed" and refused.extra["last_version"] == 3


@pytest.mark.asyncio
async def test_a_matching_expected_last_version_publishes(db, activity):
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True), next_version=3)

    _, version, _ = await publish.publish(
        OTHER, CONTENT, note="n", draft=False, expected={"last_version": 2}
    )

    assert version == 3


# --- the pointers ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_rollback_while_a_publish_waited_refuses_it_inside_the_transaction(db):
    """A rollback moves the live version without a new one, so the last
    version alone would not tell."""
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True, live_version=1))

    refused = await _refusal(
        publish.publish(
            PUBLISHER, CONTENT, note="n", draft=True,
            expected={"last_version": 2, "live_version": 2, "draft_version": None},
        )
    )

    assert refused.kind == "changed" and db.tx.named("add_version") == []


@pytest.mark.asyncio
async def test_a_draft_sets_only_the_draft_pointer(db, activity):
    await publish.publish(PUBLISHER, CONTENT, note="n", draft=True)

    assert db.tx.named("set_pointers") == [{"draft": 1}]


@pytest.mark.asyncio
async def test_a_live_publish_sets_live_and_clears_the_draft(db, activity):
    db.row = _existing()
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(draft_version=3, maintainer=True), created=False, next_version=4)

    await publish.publish(PUBLISHER, CONTENT, note="n", draft=False)

    assert db.tx.named("set_pointers") == [{"live": 4, "draft": None}]


@pytest.mark.asyncio
async def test_a_draft_of_an_existing_item_records_draft_published(db, activity):
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True), next_version=3)

    await publish.publish(PUBLISHER, CONTENT, note="n", draft=True)

    assert db.tx.named("event")[0][0] == "draft_published"


# --- the policy --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_viewer_whose_policy_forbids_publishing_cannot_create_an_item(db):
    barred = viewer(user_id="pub-1", can_publish=False)

    refused = await _denied(publish.publish(barred, CONTENT, note="n", draft=False))

    assert refused.status_code == 403
    assert refused.detail["rule"] == ORG_LIBRARY_PUBLISH
    assert db.write is None


@pytest.mark.asyncio
async def test_a_viewer_barred_from_creating_still_publishes_a_version_as_a_maintainer(db, activity):
    barred = viewer(user_id="pub-1", can_publish=False)
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(maintainer=True), next_version=3)

    _, version, created = await publish.publish(barred, CONTENT, note="n", draft=False)

    assert (version, created) == (3, False)
    assert db.write.opened[0][1] == {"create": False}, "nothing may create the item for them"


@pytest.mark.asyncio
async def test_an_item_that_vanished_for_a_viewer_who_may_not_create_is_a_policy_refusal(db):
    """The item was taken down between the read and the lock: with nothing
    to create it, the refusal is the policy's, not a 404."""
    barred = viewer(user_id="pub-1", can_publish=False)
    db.row = _existing(maintainer=True)
    db.tx = None

    await _denied(publish.publish(barred, CONTENT, note="n", draft=False))


# --- storage ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_archive_too_big_to_keep_inline_is_refused_when_no_storage_is_configured(db, monkeypatch):
    monkeypatch.setattr(publish, "MAX_SKILL_INLINE_BLOB_BYTES", 4)

    refused = await _refusal(publish.publish(PUBLISHER, CONTENT, note="n", draft=False))

    assert (refused.status, refused.kind) == (400, "upload_too_large")
    assert db.write is None


@pytest.mark.asyncio
async def test_a_configured_store_keeps_the_archive_and_the_version_names_its_key(db, activity, monkeypatch):
    monkeypatch.setattr(publish.skill_archive_storage, "is_configured", lambda: True)
    store = AsyncMock(return_value="catalog/org-a/sha256:new")
    monkeypatch.setattr(publish.skill_archive_storage, "store_catalog_archive", store)

    await publish.publish(PUBLISHER, CONTENT, note="n", draft=False)

    assert store.await_args.kwargs == {
        "org_id": "org-a", "content": b"zip-bytes", "content_hash": "sha256:new",
    }
    (added,) = db.tx.named("add_version")
    assert added["archive_key"] == "catalog/org-a/sha256:new" and added["archive_blob"] is None


# --- holding an item -------------------------------------------------------------


@pytest.fixture
def held(monkeypatch, activity):
    """Stand ``write_item`` in for every change, yielding ``box.tx``, and
    the unlocked read of the item for one viewer; the item is live, so every
    member sees it, and ``m-1`` maintains it."""
    box = MagicMock()
    box.tx = FakeTx(item(item_id="item-1", live_version=1))
    box.maintainers = [
        {"user_id": "m-1", "name": "Mia", "email": "mia@x.test"},
        {"user_id": "m-2", "name": "Mo", "email": "mo@x.test"},
    ]

    def open_write(item_id, org_id, *, user_id=None):
        if box.tx is not None:
            box.tx.item["maintainer"] = any(m["user_id"] == user_id for m in box.maintainers)
        box.write = holding(box.tx)
        return box.write(item_id, org_id, user_id=user_id)

    async def list_maintainers(item_id, conn=None):
        assert conn is box.tx.conn, "read on the connection holding the row"
        return box.maintainers

    async def get_item(item_id, *, user_id=None, **_):
        if box.tx is None:
            return None
        return {**box.tx.item, "maintainer": any(m["user_id"] == user_id for m in box.maintainers)}

    monkeypatch.setattr(edit.db, "write_item", open_write)
    monkeypatch.setattr(maintainers.db, "list_maintainers", list_maintainers)
    monkeypatch.setattr(maintainers.views.db, "get_item", get_item)
    return box


@pytest.mark.asyncio
async def test_a_change_to_an_item_the_viewer_may_not_see_is_a_404_whatever_it_is(held):
    """Nothing live and not theirs: a plain member is told nothing exists,
    whichever change they try, rather than that only a maintainer may."""
    held.tx = FakeTx(item(item_id="item-1", live_version=None, draft_version=2, last_version=2))
    member = viewer(user_id="not-m")
    for change in (
        versions.unpublish(member, "item-1"),
        versions.discard_draft(member, "item-1"),
        versions.make_live(member, "item-1", 2),
        maintainers.remove(member, "item-1", "m-2"),
        audience.set_audience(member, "item-1", True, []),
    ):
        refused = await _refusal(change)
        assert (refused.status, refused.kind) == (404, "not_found")
    assert held.tx.calls == []


@pytest.mark.asyncio
async def test_a_change_to_a_live_item_by_a_member_who_does_not_maintain_it_is_403(held):
    refused = await _refusal(versions.discard_draft(viewer(user_id="not-m"), "item-1"))
    assert (refused.status, refused.kind) == (403, "not_maintainer")


@pytest.mark.asyncio
async def test_an_item_of_another_organization_is_a_404(held):
    held.tx = None
    refused = await _refusal(audience.set_audience(ADMIN, "item-9", True, []))
    assert refused.status == 404


# --- the maintainers ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_last_maintainer_cannot_be_removed(held):
    held.maintainers = held.maintainers[:1]

    refused = await _refusal(maintainers.remove(viewer(user_id="m-1"), "item-1", "m-1"))

    assert (refused.status, refused.kind) == (409, "last_maintainer")
    assert held.tx.named("remove_maintainer") == []


@pytest.mark.asyncio
async def test_someone_who_is_not_a_maintainer_cannot_be_removed_as_one(held):
    refused = await _refusal(maintainers.remove(viewer(user_id="m-1"), "item-1", "stranger"))
    assert (refused.status, refused.kind) == (404, "not_a_maintainer")


@pytest.mark.asyncio
async def test_removing_one_of_two_maintainers_removes_and_records_them(held):
    await maintainers.remove(viewer(user_id="m-1"), "item-1", "m-2")

    assert held.tx.named("remove_maintainer") == ["m-2"]
    (event,) = held.tx.named("event")
    assert event[0] == "maintainer_removed"
    assert event[3] == {"user_id": "m-2", "name": "Mo", "email": "mo@x.test"}


@pytest.mark.asyncio
async def test_only_a_maintainer_or_an_org_admin_changes_the_maintainers(held):
    refused = await _refusal(maintainers.remove(viewer(user_id="not-m"), "item-1", "m-2"))
    assert refused.kind == "not_maintainer"
    await maintainers.remove(viewer(admin=True, user_id="not-m"), "item-1", "m-2")
    assert held.tx.named("remove_maintainer") == ["m-2"]


@pytest.mark.asyncio
async def test_a_maintainer_is_added_by_the_email_of_an_active_member(held, monkeypatch):
    person = {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}
    monkeypatch.setattr(maintainers.users_db, "user_by_email", AsyncMock(return_value=person))
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=True))

    await maintainers.add(viewer(user_id="m-1"), "item-1", "mia@x.test")

    assert held.tx.named("add_maintainer") == [("m-3", "m-1")]
    assert held.tx.named("event")[0][0] == "maintainer_added"


@pytest.mark.parametrize("person", [None, {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}])
@pytest.mark.asyncio
async def test_an_email_outside_the_organization_is_not_in_org(held, monkeypatch, person):
    monkeypatch.setattr(maintainers.users_db, "user_by_email", AsyncMock(return_value=person))
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=False))

    refused = await _refusal(maintainers.add(viewer(user_id="m-1"), "item-1", "mia@x.test"))

    assert (refused.status, refused.kind) == (400, "not_in_org")
    assert held.tx.named("add_maintainer") == []


@pytest.mark.asyncio
async def test_a_member_whose_standing_cannot_be_read_is_an_unknown_account(held, monkeypatch):
    person = {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}
    monkeypatch.setattr(maintainers.users_db, "user_by_email", AsyncMock(return_value=person))
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=None))

    with pytest.raises(account.AccountUnknown):
        await maintainers.add(viewer(user_id="m-1"), "item-1", "mia@x.test")


@pytest.mark.parametrize("active", [False, True], ids=["unknown-address", "member"])
@pytest.mark.asyncio
async def test_an_add_answers_for_the_item_before_looking_up_anyone(held, monkeypatch, active):
    """A missing item is 404 and one the caller may not maintain 403,
    whatever the address: the answer never tells whether it names a member."""
    by_email = AsyncMock(return_value={"user_id": "m-3", "name": "Mia", "email": "mia@x.test"})
    monkeypatch.setattr(maintainers.users_db, "user_by_email", by_email)
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=active))

    held.tx = None
    refused = await _refusal(maintainers.add(viewer(user_id="m-1"), "item-9", "mia@x.test"))
    assert (refused.status, refused.kind) == (404, "not_found")

    held.tx = FakeTx(item(item_id="item-1", live_version=1))
    refused = await _refusal(maintainers.add(viewer(user_id="not-m"), "item-1", "mia@x.test"))
    assert (refused.status, refused.kind) == (403, "not_maintainer")

    by_email.assert_not_awaited()
    assert held.tx.calls == []


# --- the audience ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_audience_change_settles_the_requests_it_covers(held, activity):
    held.tx = FakeTx(item(item_id="item-1", last_version=1))
    admin = viewer(admin=True, teams=(("t1", "member"),), user_id="adm-1")

    await audience.set_audience(admin, "item-1", True, ["t1", "t1", ""])

    assert held.tx.named("set_audience") == [
        {"org": True, "team_ids": ["t1"], "team_names": {"t1": "T1"}}
    ]
    assert held.tx.named("settle_covered") == ["adm-1"]
    (event,) = held.tx.named("event")
    assert event[0] == "audience_changed"
    assert event[3]["after"] == {"org": True, "teams": [{"id": "t1", "name": "T1"}]}


@pytest.mark.asyncio
async def test_an_audience_that_does_not_change_writes_nothing_but_settles_what_it_covers(held):
    held.tx = FakeTx(item(item_id="item-1", audience_org=True))
    admin = viewer(admin=True, user_id="adm-1")

    await audience.set_audience(admin, "item-1", True, [])

    assert held.tx.named("set_audience") == [] and held.tx.named("event") == []
    assert held.tx.named("settle_covered") == ["adm-1"]


@pytest.mark.asyncio
async def test_an_audience_save_from_one_another_save_moved_is_audience_changed(held):
    held.tx = FakeTx(item(item_id="item-1", live_version=1, audience_team_ids=["t1", "t2"]))
    admin = viewer(admin=True, teams=(("t1", "member"), ("t2", "member")), user_id="adm-1")

    refused = await _refusal(
        audience.set_audience(
            admin, "item-1", True, [], expected=audience.as_expected(False, ["t1"])
        )
    )

    assert (refused.status, refused.kind) == (409, "audience_changed")
    assert held.tx.calls == []
    # The teams in another order are the same audience.
    await audience.set_audience(
        admin, "item-1", True, [], expected=audience.as_expected(False, ["t2", "t1"])
    )
    assert held.tx.named("set_audience")[0]["org"] is True


@pytest.mark.asyncio
async def test_an_audience_the_viewer_may_not_set_is_refused_and_leaves_the_item_alone(held):
    refused = await _refusal(
        audience.set_audience(viewer(teams=(("t1", "member"),)), "item-1", True, [])
    )
    assert refused.kind == "not_deployer"
    assert held.tx.calls == []


@pytest.mark.asyncio
async def test_a_team_keeps_the_name_it_was_added_under(held):
    held.tx = FakeTx(item(item_id="item-1", audience_team_ids=["t7"], audience_team_names={"t7": "Old name"}))
    admin = viewer(admin=True, teams=(("t1", "member"),), user_id="adm-1")

    await audience.set_audience(admin, "item-1", False, ["t7", "t1"])

    (written,) = held.tx.named("set_audience")
    assert written["team_names"] == {"t7": "Old name", "t1": "T1"}


# --- requests ------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_request_must_name_the_org_or_a_team(held):
    refused = await _refusal(requests.ask(viewer(admin=True), "item-1", False, [], ""))
    assert (refused.status, refused.plain) == (422, True)


@pytest.mark.asyncio
async def test_a_request_names_only_teams_the_asker_belongs_to(held):
    asker = viewer(teams=(("t1", "member"),), user_id="m-1")
    refused = await _refusal(requests.ask(asker, "item-1", False, ["t1", "t9"], ""))
    assert (refused.status, refused.kind, refused.extra["team_ids"]) == (400, "unknown_team", ["t9"])


@pytest.mark.parametrize(
    ("audience_org", "teams", "org", "asked"),
    [(True, [], False, ["t1"]), (False, ["t1"], False, ["t1"]), (True, [], True, [])],
    ids=["org-covers-a-team", "team-covers-itself", "org-covers-org"],
)
@pytest.mark.asyncio
async def test_a_request_the_audience_already_covers_is_refused(
    held, audience_org, teams, org, asked
):
    held.tx = FakeTx(
        item(item_id="item-1", live_version=1, audience_org=audience_org, audience_team_ids=teams)
    )
    asker = viewer(teams=(("t1", "member"),), user_id="m-1")

    refused = await _refusal(requests.ask(asker, "item-1", org, asked, ""))

    assert (refused.status, refused.kind) == (409, "already_covered")
    assert held.tx.named("add_request") == []


@pytest.mark.asyncio
async def test_a_maintainer_asks_for_a_team_and_the_ask_is_recorded(held):
    asker = viewer(teams=(("t1", "member"),), user_id="m-1")

    await requests.ask(asker, "item-1", False, ["t1"], "  please  ")

    (ask,) = held.tx.named("add_request")
    assert ask["note"] == "please" and ask["team_names"] == {"t1": "T1"}
    assert held.tx.named("event")[0][0] == "audience_requested"


@pytest.fixture
def asked(monkeypatch):
    """One open request on ``item-1``, naming the teams ``box.team_ids`` and
    the whole organization when ``box.org``."""
    box = MagicMock()
    box.team_ids = ["t2"]
    box.org = False
    monkeypatch.setattr(requests.db, "request_item", AsyncMock(return_value="item-1"))

    async def open_requests(item_id, conn=None):
        return [{"request_id": "req-1", "org": box.org, "team_ids": box.team_ids}]

    monkeypatch.setattr(requests.db, "list_open_requests", open_requests)
    return box


@pytest.mark.asyncio
async def test_a_team_admin_dismisses_a_request_for_their_team_and_not_another(held, asked):
    team_admin = viewer(teams=(("t1", "admin"), ("t2", "member")), user_id="ta-1")

    refused = await _refusal(requests.dismiss(team_admin, "req-1"))
    assert refused.kind == "not_deployer" and held.tx.named("settle_request") == []

    asked.team_ids = ["t1"]
    await requests.dismiss(team_admin, "req-1")
    assert held.tx.named("settle_request") == [("req-1", "ta-1")]


@pytest.mark.asyncio
async def test_a_request_for_the_whole_organization_is_an_org_admins_to_dismiss(held, asked):
    """Even one that also names the team admin's own team."""
    asked.org, asked.team_ids = True, ["t1"]

    refused = await _refusal(
        requests.dismiss(viewer(teams=(("t1", "admin"),), user_id="ta-1"), "req-1")
    )
    assert (refused.status, refused.kind) == (403, "not_deployer")
    assert "organization admin" in refused.message and held.tx.named("settle_request") == []

    await requests.dismiss(ADMIN, "req-1")
    assert held.tx.named("settle_request") == [("req-1", "admin-1")]


@pytest.mark.asyncio
async def test_a_plain_member_cannot_even_tell_a_request_exists(held, asked):
    refused = await _refusal(requests.dismiss(viewer(user_id="m-1"), "req-1"))
    assert refused.status == 404


# --- versions ----------------------------------------------------------------------


@pytest.fixture
def stored_versions(monkeypatch):
    """The item's versions, read on the connection holding it."""
    box = MagicMock()
    box.numbers = set()

    async def get_version(item_id, version, *, conn=None):
        assert conn is not None
        return {"version": version} if version in box.numbers else None

    monkeypatch.setattr(versions.db, "get_version", get_version)
    return box


@pytest.mark.asyncio
async def test_promoting_the_draft_makes_it_live_and_clears_the_draft(held, stored_versions):
    held.tx = FakeTx(item(item_id="item-1", live_version=1, draft_version=2))
    stored_versions.numbers = {1, 2}

    await versions.make_live(viewer(user_id="m-1"), "item-1", 2)

    assert held.tx.named("set_pointers") == [{"live": 2, "draft": None}]
    assert held.tx.named("event")[0][3] == {"from": 1, "to": 2, "rollback": False}


@pytest.mark.asyncio
async def test_a_rollback_keeps_the_draft_and_says_so(held, stored_versions):
    held.tx = FakeTx(item(item_id="item-1", live_version=3, draft_version=4))
    stored_versions.numbers = {1, 3, 4}

    await versions.make_live(viewer(user_id="m-1"), "item-1", 1)

    assert held.tx.named("set_pointers") == [{"live": 1}]
    assert held.tx.named("event")[0][3]["rollback"] is True


@pytest.mark.asyncio
async def test_a_version_the_item_does_not_have_is_404_no_version(held, stored_versions):
    stored_versions.numbers = {1}
    refused = await _refusal(versions.make_live(viewer(user_id="m-1"), "item-1", 7))
    assert (refused.status, refused.kind) == (404, "no_version")


@pytest.mark.asyncio
async def test_making_the_live_version_live_again_changes_nothing(held, stored_versions):
    stored_versions.numbers = {1}
    await versions.make_live(viewer(user_id="m-1"), "item-1", 1)
    assert held.tx.calls == []


@pytest.mark.parametrize(
    "change",
    [
        lambda m: versions.make_live(m, "item-1", 1, expected={"live_version": 2}),
        lambda m: versions.unpublish(m, "item-1", expected={"live_version": 1}),
        lambda m: versions.discard_draft(m, "item-1", expected={"draft_version": 2}),
    ],
    ids=["rollback-from-another-live", "unpublish-another-live", "discard-another-draft"],
)
@pytest.mark.asyncio
async def test_a_change_approved_against_pointers_that_moved_is_changed(held, stored_versions, change):
    """What the user approved moved under the lock: another version went live
    or another draft was published since."""
    held.tx = FakeTx(item(item_id="item-1", live_version=3, draft_version=4, last_version=4))
    stored_versions.numbers = {1, 2, 3, 4}

    refused = await _refusal(change(viewer(user_id="m-1")))

    assert (refused.status, refused.kind) == (409, "changed")
    assert held.tx.calls == []


@pytest.mark.asyncio
async def test_unpublishing_takes_the_live_version_down_and_keeps_the_audience(held):
    held.tx = FakeTx(item(item_id="item-1", live_version=2, audience_org=True))

    await versions.unpublish(viewer(user_id="m-1"), "item-1")

    assert held.tx.named("set_pointers") == [{"live": None}]
    assert held.tx.named("set_audience") == []
    assert held.tx.named("event") == [("unpublished", "m-1", 2, {})]


@pytest.mark.asyncio
async def test_the_console_takes_down_the_live_version_and_the_draft_and_clears_the_audience(
    held, activity
):
    held.tx = FakeTx(item(item_id="item-1", live_version=2, draft_version=3, audience_org=True,
                          audience_team_ids=["t1"], audience_team_names={"t1": "Alpha"}))

    await versions.take_down("org-a", "item-1", "owner-1")

    assert held.tx.named("set_pointers") == [{"live": None}, {"draft": None}]
    assert held.tx.named("set_audience") == [{"org": False, "team_ids": [], "team_names": {}}]
    events = held.tx.named("event")
    assert [e[0] for e in events] == ["unpublished", "draft_discarded", "audience_changed"]
    assert events[1][2:] == (3, {"from_console": True})
    assert events[2][3] == {
        "before": {"org": True, "teams": [{"id": "t1", "name": "Alpha"}]},
        "after": {"org": False, "teams": []},
        "from_console": True,
    }
    assert held.write.opened[0][0] == ("item-1", "org-a")
    assert {c.args[0] for c in activity.call_args_list} == {"owner-1"}


@pytest.mark.asyncio
async def test_the_console_takedown_of_another_organizations_item_is_a_404(held):
    held.tx = None
    refused = await _refusal(versions.take_down("org-b", "item-1", "owner-1"))
    assert refused.status == 404


# --- a change of several at once ---------------------------------------------------


@pytest.mark.asyncio
async def test_an_item_the_publisher_may_not_see_is_a_taken_name_naming_no_one(db):
    db.row = _existing(live_version=None, draft_version=2)
    db.maintainers = [{"name": "Mia", "email": "mia@x.test"}]

    refused = await _refusal(publish.publish(OTHER, CONTENT, note="n", draft=False))

    assert (refused.status, refused.kind, refused.extra) == (409, "name_taken", {})
    assert db.write is None


@pytest.mark.asyncio
async def test_an_item_hidden_by_the_time_of_the_lock_is_a_taken_name_too(db):
    """Unpublished, and they were removed as its maintainer, before the lock."""
    db.row = _existing(maintainer=True)
    db.tx = FakeTx(_existing(live_version=None))

    refused = await _refusal(publish.publish(OTHER, CONTENT, note="n", draft=False))

    assert refused.kind == "name_taken" and db.tx.named("add_version") == []


@pytest.mark.asyncio
async def test_one_address_outside_the_organization_adds_no_one(held, monkeypatch):
    mia = {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}
    monkeypatch.setattr(
        maintainers.users_db, "user_by_email",
        AsyncMock(side_effect=lambda email: mia if email == "mia@x.test" else None),
    )
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=True))

    refused = await _refusal(
        maintainers.change(viewer(user_id="m-1"), "item-1", add=["mia@x.test", "bo@typo"])
    )

    assert (refused.kind, refused.extra["emails"]) == ("not_in_org", ["bo@typo"])
    assert held.tx.calls == []


@pytest.mark.asyncio
async def test_people_added_by_id_are_added_while_still_members_and_never_looked_up_by_email(
    held, monkeypatch
):
    mia = {"user_id": "m-3", "name": "Mia", "email": "mia@x.test", "avatar_url": None}
    by_email = AsyncMock()
    monkeypatch.setattr(maintainers.users_db, "user_by_email", by_email)
    monkeypatch.setattr(maintainers.users_db, "get_user", AsyncMock(return_value=mia))
    active = AsyncMock(return_value=True)
    monkeypatch.setattr(maintainers.account, "active_in", active)

    await maintainers.change(viewer(user_id="m-1"), "item-1", add_ids=["m-3", "m-3"])

    by_email.assert_not_awaited()
    assert held.tx.named("add_maintainer") == [("m-3", "m-1")]
    assert held.tx.named("event")[0][3] == {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}

    active.return_value = False
    refused = await _refusal(maintainers.change(viewer(user_id="m-1"), "item-1", add_ids=["m-3"]))
    assert (refused.kind, refused.extra["emails"]) == ("not_in_org", ["mia@x.test"])


@pytest.mark.asyncio
async def test_a_maintainer_removes_themselves_with_the_rest_of_the_change(held, monkeypatch):
    mia = {"user_id": "m-3", "name": "Mia", "email": "mia@x.test"}
    monkeypatch.setattr(maintainers.users_db, "user_by_email", AsyncMock(return_value=mia))
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=True))

    await maintainers.change(
        viewer(user_id="m-1"), "item-1", add=["mia@x.test"], remove=["m-1", "m-2"]
    )

    assert held.tx.named("add_maintainer") == [("m-3", "m-1")]
    assert held.tx.named("remove_maintainer") == ["m-1", "m-2"]


@pytest.mark.asyncio
async def test_removing_every_maintainer_at_once_removes_none(held):
    refused = await _refusal(
        maintainers.change(viewer(user_id="m-1"), "item-1", remove=["m-1", "m-2"])
    )
    assert refused.kind == "last_maintainer" and held.tx.named("remove_maintainer") == []


@pytest.mark.asyncio
async def test_one_request_the_admin_may_not_dismiss_dismisses_none(held, monkeypatch):
    async def open_requests(item_id, conn=None):
        return [
            {"request_id": "req-1", "org": False, "team_ids": ["t1"]},
            {"request_id": "req-2", "org": False, "team_ids": ["t2"]},
        ]

    monkeypatch.setattr(requests.db, "list_open_requests", open_requests)
    team_admin = viewer(teams=(("t1", "admin"),), user_id="ta-1")

    refused = await _refusal(requests.dismiss_open(team_admin, "item-1", ["req-1", "req-2"]))

    assert refused.kind == "not_deployer" and held.tx.named("settle_request") == []
    await requests.dismiss_open(team_admin, "item-1", ["req-1"])
    assert held.tx.named("settle_request") == [("req-1", "ta-1")]


# --- a skill of the publisher's own ------------------------------------------------


@pytest.mark.asyncio
async def test_a_workspace_named_in_any_uuid_form_is_read_and_kept_by_its_canonical_id(monkeypatch):
    """Postgres refuses the ``urn:uuid:`` form ``uuid.UUID`` takes, so the
    skill's read and the version's source get the one form it accepts."""
    canonical = "0c9a3f7e-1b2d-4e5f-8a6b-7c8d9e0f1a2b"
    get_workspace = AsyncMock(return_value={"user_id": "pub-1"})
    own_skill = AsyncMock(return_value={
        "name": "dcf", "description": "d", "content_hash": "sha256:x", "archive_key": None,
        "archive_blob": b"zip", "file_count": 1,
    })
    monkeypatch.setattr(publish.workspace_db, "get_workspace", get_workspace)
    monkeypatch.setattr(publish.db, "own_skill", own_skill)

    content = await publish.from_skill("pub-1", "dcf", f"urn:uuid:{canonical.upper()}")

    assert get_workspace.await_args.args == (canonical,)
    assert own_skill.await_args.args == ("pub-1", "dcf", canonical)
    assert content.source_workspace_id == canonical


@pytest.mark.asyncio
async def test_a_workspace_id_that_is_no_uuid_is_not_found(monkeypatch):
    own_skill = AsyncMock()
    monkeypatch.setattr(publish.db, "own_skill", own_skill)

    with pytest.raises(HTTPException) as refused:
        await publish.from_skill("pub-1", "dcf", "not-a-uuid")

    assert refused.value.status_code == 404
    own_skill.assert_not_awaited()
