"""A catalog write as the user is asked to approve it (``changes``).

Each builder reads the item as the viewer stands with it, refuses what the
write would refuse, by the write's own rule, and answers a ``Change``: what
the dialog shows (``describe``), the item's state the write expects
(``expected``) and what else the OK stands for (``pinned``). The database
layer and the archives are stood in for, so these pin what each builder
carries and refuses; the refusals it shares with its write run on both.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from src.server.database import org_catalog as db
from src.server.services.org_catalog import (
    audience,
    changes,
    maintainers,
    publish,
    requests,
    versions,
)
from src.server.services.org_catalog.diff import File
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.policy import PolicyDenied
from tests.unit.server.services.org_catalog._support import FakeTx, ITEM, holding, item, viewer

MAINTAINER = viewer(user_id="maint-1")
ADMIN = viewer(admin=True, teams=(("t1", "member"), ("t2", "member")), user_id="admin-1")
TEAM_ADMIN = viewer(teams=(("t1", "admin"), ("t2", "member")), user_id="tadmin-1")
MEMBER = viewer(user_id="member-1")
#: The audience of an item no one has been given yet, as a write expects it.
NO_ONE = {"audience_org": False, "audience_team_ids": []}

#: What each version's archive holds, by the bytes ``version_archive`` hands back.
ARCHIVES = {
    b"v1": {"SKILL.md": b"one", "old.md": b"gone", "same.md": b"s"},
    b"v2": {"SKILL.md": b"two", "new.md": b"new", "same.md": b"s"},
    b"upload": {"SKILL.md": b"three", "extra.md": b"x", "same.md": b"s"},
}


@pytest.fixture
def world(monkeypatch):
    """The rows the builders read; each test sets what it needs."""
    state = type("World", (), {})()
    state.item = item(maintainer=True, live_version=1, last_version=2, draft_version=2)
    state.versions = {1, 2}
    state.maintainers = []
    state.requests = []
    state.request_item = ITEM
    state.members = []

    async def get_item(item_id, **_):
        return state.item

    async def get_item_by_name(org_id, name, **_):
        return state.item

    async def get_version(item_id, version, **_):
        return {"version": version} if version in state.versions else None

    async def list_maintainers(item_id, **_):
        return state.maintainers

    async def list_open_requests(item_id, **_):
        return state.requests

    async def request_item(request_id):
        return state.request_item

    async def version_archive(item_id, version):
        return f"v{version}".encode()

    async def archive_files(raw):
        return {
            path: data if isinstance(data, File) else File(data)
            for path, data in ARCHIVES[raw].items()
        }

    async def members(viewer, emails):
        return state.members

    monkeypatch.setattr(db, "get_item", get_item)
    monkeypatch.setattr(db, "get_item_by_name", get_item_by_name)
    monkeypatch.setattr(db, "get_version", get_version)
    monkeypatch.setattr(db, "list_maintainers", list_maintainers)
    monkeypatch.setattr(db, "list_open_requests", list_open_requests)
    monkeypatch.setattr(db, "request_item", request_item)
    # The services' writes hold the same row the builders read.
    monkeypatch.setattr(db, "write_item", lambda *a, **k: holding(FakeTx(state.item))())
    monkeypatch.setattr(changes, "version_archive", version_archive)
    monkeypatch.setattr(changes.diff, "archive_files", archive_files)
    monkeypatch.setattr(changes.maintainers, "members", members)
    monkeypatch.setattr(publish, "reserved_skill_names", lambda: frozenset({"built-in"}))
    return state


async def _refused(call) -> CatalogRefusal:
    with pytest.raises(CatalogRefusal) as refused:
        await call
    return refused.value


async def _details(change: changes.Change) -> dict[str, Any]:
    """What the dialog shows, as the request stores it."""
    return (await change.describe()).model_dump(mode="json")


async def _without_diff(change: changes.Change) -> dict[str, Any]:
    return {k: v for k, v in (await _details(change)).items() if k != "diff"}


def _content(name: str = "dcf") -> publish.Content:
    return publish.Content(
        name=name, description="d", content_hash="sha256:new", archive=b"upload",
        file_count=3, source_kind="skill",
    )


# --- publishing ------------------------------------------------------------------


def _paths(details: dict[str, Any]) -> dict[str, str]:
    return {f["path"]: f["change"] for f in details["diff"]}


@pytest.mark.asyncio
async def test_publishing_a_new_skill_has_no_item_and_adds_every_file(world):
    world.item = None

    change = await changes.publish_change(MEMBER, _content(), "first", False)

    assert change.item_id is None
    assert (change.name, change.doing) == ("dcf", "publishing dcf")
    assert await _without_diff(change) == {
        "kind": "publish", "new": True, "draft": False, "note": "first", "replaces_draft": None,
        "audience": None,
    }
    assert _paths(await _details(change)) == dict.fromkeys(["SKILL.md", "extra.md", "same.md"], "added")
    assert change.expected == {"last_version": 0, "live_version": None, "draft_version": None}
    assert change.pinned == {"content": "sha256:new", "note": "first", "draft": False}


@pytest.mark.asyncio
async def test_publishing_over_a_live_skill_diffs_against_what_is_live_and_names_the_draft_it_replaces(world):
    change = await changes.publish_change(MAINTAINER, _content(), "fix", True)

    assert change.item_id == ITEM
    assert await _without_diff(change) == {
        "kind": "publish", "new": False, "draft": True, "note": "fix", "replaces_draft": 2,
        "audience": None,
    }
    assert _paths(await _details(change)) == {
        "SKILL.md": "changed", "extra.md": "added", "old.md": "removed",
    }
    assert change.expected == {"last_version": 2, "live_version": 1, "draft_version": 2}
    assert change.pinned == {"content": "sha256:new", "note": "fix", "draft": True}


@pytest.mark.asyncio
async def test_the_note_and_whether_it_is_a_draft_are_what_the_ok_stands_for(world):
    """Pinned by the plan itself, so no route can leave them out of the OK."""
    pins = [
        (await changes.publish_change(MAINTAINER, _content(), note, draft, None)).pinned
        for note, draft in (("a", True), ("a", False), ("b", True))
    ]

    assert len({json.dumps(p, sort_keys=True) for p in pins}) == 3


@pytest.mark.asyncio
async def test_publishing_over_a_skill_with_nothing_live_diffs_against_nothing(world):
    world.item = item(maintainer=True, live_version=None, last_version=1, draft_version=1)

    change = await changes.publish_change(MAINTAINER, _content(), "", False)

    assert set(_paths(await _details(change)).values()) == {"added"}
    assert change.expected == {
        "last_version": 1, "live_version": None, "draft_version": 1, **NO_ONE,
    }


@pytest.mark.asyncio
async def test_a_live_publish_shows_and_expects_who_the_skill_reaches(world):
    """The OK names who gets the version, so an audience widened while the
    request waits asks again and the write refuses it; a draft, which
    reaches only its publisher, binds none."""
    world.item = item(
        maintainer=True, live_version=1, last_version=1, audience_team_ids=["t1", "gone"],
        audience_team_names={"t1": "Old name", "gone": "Gone"},
    )

    change = await changes.publish_change(ADMIN, _content(), "", False)

    # A team by the name the viewer knows it by now, else the one it was added under.
    assert (await _details(change))["audience"] == {"org": False, "teams": ["T1", "Gone"]}
    assert change.expected == {
        "last_version": 1, "live_version": 1, "draft_version": None,
        "audience_org": False, "audience_team_ids": ["t1", "gone"],
    }
    draft = await changes.publish_change(ADMIN, _content(), "", True)
    assert (await _details(draft))["audience"] is None
    assert "audience_org" not in draft.expected


@pytest.mark.asyncio
async def test_publishing_refuses_a_built_in_name_a_viewer_who_may_not_create_and_a_non_maintainer(world):
    reserved = await _refused(changes.publish_change(MAINTAINER, _content("built-in"), "", False))
    assert (reserved.status, reserved.kind) == (409, "reserved_name")

    world.item = None
    with pytest.raises(PolicyDenied):
        await changes.publish_change(viewer(can_publish=False), _content(), "", False)

    world.item = item(maintainer=False, live_version=1, last_version=1)
    refused = await _refused(changes.publish_change(MEMBER, _content(), "", False))
    assert (refused.status, refused.kind) == (403, "not_maintainer")


@pytest.mark.asyncio
async def test_publishing_refuses_a_last_version_the_command_no_longer_sees(world):
    refused = await _refused(
        changes.publish_change(MAINTAINER, _content(), "", False, {"last_version": 1})
    )

    assert (refused.status, refused.kind, refused.extra) == (409, "changed", {"last_version": 2})


# --- making a version live -------------------------------------------------------


@pytest.mark.asyncio
async def test_making_the_draft_live_diffs_the_two_versions_and_is_not_a_rollback(world):
    change = await changes.live_change(MAINTAINER, ITEM, 2)

    assert (change.item_id, change.name, change.doing) == (ITEM, "dcf", "making dcf v2 live")
    assert await _without_diff(change) == {
        "kind": "live", "version": 2, "live_now": 1, "rollback": False,
        "audience": {"org": False, "teams": []},
    }
    assert _paths(await _details(change)) == {
        "SKILL.md": "changed", "new.md": "added", "old.md": "removed",
    }
    assert change.expected == {"live_version": 1, "draft_version": 2, **NO_ONE}
    assert change.pinned == {}


@pytest.mark.asyncio
async def test_making_an_older_version_live_is_a_rollback(world):
    world.item = item(maintainer=True, live_version=2, last_version=2, draft_version=None)

    change = await changes.live_change(MAINTAINER, ITEM, 1)

    details = await _details(change)
    assert details["rollback"] is True
    assert _paths(details)["new.md"] == "removed"
    assert change.expected == {"live_version": 2, "draft_version": None, **NO_ONE}


@pytest.mark.asyncio
async def test_making_live_shows_and_expects_who_the_skill_reaches(world):
    world.item = item(
        maintainer=True, live_version=1, last_version=2, draft_version=2, audience_org=True,
        audience_team_ids=["t1"], audience_team_names={"t1": "Alpha"},
    )

    change = await changes.live_change(MAINTAINER, ITEM, 2)

    assert (await _details(change))["audience"] == {"org": True, "teams": ["Alpha"]}
    assert change.expected == {
        "live_version": 1, "draft_version": 2, "audience_org": True, "audience_team_ids": ["t1"],
    }


@pytest.mark.asyncio
async def test_a_version_made_live_after_the_audience_was_widened_is_refused(world):
    """The approved change's ``expected`` is what the write checks under its
    lock: an admin who widened the audience while the OK waited stops it."""
    change = await changes.live_change(MAINTAINER, ITEM, 2)
    world.item = {**world.item, "audience_org": True}

    with pytest.raises(CatalogRefusal) as refused:
        await versions.make_live(MAINTAINER, ITEM, 2, expected=change.expected)

    assert (refused.value.status, refused.value.kind) == (409, "changed")


@pytest.mark.asyncio
async def test_making_a_version_live_when_nothing_is_live_is_not_a_rollback(world):
    world.item = item(maintainer=True, live_version=None, last_version=1, draft_version=1)

    details = await _details(await changes.live_change(MAINTAINER, ITEM, 1))

    assert details["live_now"] is None and details["rollback"] is False
    assert _paths(details) == dict.fromkeys(["SKILL.md", "old.md", "same.md"], "added")


@pytest.mark.asyncio
async def test_making_live_refuses_a_version_that_does_not_exist_and_a_non_maintainer(world):
    refused = await _refused(changes.live_change(MAINTAINER, ITEM, 9))
    assert (refused.status, refused.kind) == (404, "no_version")

    world.item = item(maintainer=False, live_version=1, last_version=2)
    refused = await _refused(changes.live_change(MEMBER, ITEM, 2))
    assert refused.kind == "not_maintainer"


@pytest.mark.asyncio
async def test_making_the_live_version_live_is_refused_before_anyone_is_asked(world):
    refused = await _refused(changes.live_change(MAINTAINER, ITEM, 1))

    assert (refused.status, refused.kind) == (409, "already_live")
    assert "v1" in refused.message


@pytest.mark.asyncio
async def test_making_live_refuses_an_item_the_command_no_longer_sees(world):
    refused = await _refused(
        changes.live_change(MAINTAINER, ITEM, 2, {"live_version": 1, "draft_version": None})
    )

    assert (refused.status, refused.kind) == (409, "changed")


@pytest.mark.asyncio
async def test_an_org_admin_may_make_live_what_they_do_not_maintain(world):
    world.item = item(maintainer=False, live_version=1, last_version=2, draft_version=2)

    assert (await changes.live_change(ADMIN, ITEM, 2)).item_id == ITEM


# --- what the files' diff shows --------------------------------------------------


async def _shown(change: changes.Change) -> dict[str, tuple[str, str | None, str | None]]:
    details = await _details(change)
    return {f["path"]: (f["change"], f["diff"], f["omitted"]) for f in details["diff"]}


@pytest.mark.asyncio
async def test_publishing_over_a_live_skill_diffs_each_file_against_what_is_live(world):
    change = await changes.publish_change(MAINTAINER, _content(), "fix", True)

    assert await _shown(change) == {
        "SKILL.md": ("changed", "--- v1/SKILL.md\n+++ new/SKILL.md\n@@ -1 +1 @@\n-one\n"
                     "\\ No newline at end of file\n+three\n\\ No newline at end of file\n", None),
        "extra.md": ("added", "--- v1/extra.md\n+++ new/extra.md\n@@ -0,0 +1 @@\n+x\n"
                     "\\ No newline at end of file\n", None),
        "old.md": ("removed", "--- v1/old.md\n+++ new/old.md\n@@ -1 +0,0 @@\n-gone\n"
                   "\\ No newline at end of file\n", None),
    }


@pytest.mark.asyncio
async def test_a_new_skill_shows_every_file_whole_against_nothing(world):
    world.item = None

    shown = await _shown(await changes.publish_change(MEMBER, _content(), "", False))

    assert list(shown) == ["SKILL.md", "extra.md", "same.md"]
    assert all(kind == "added" and omitted is None for kind, _, omitted in shown.values())
    assert shown["SKILL.md"][1].startswith("--- none/SKILL.md\n+++ new/SKILL.md\n@@ -0,0 +1 @@\n+three")


@pytest.mark.asyncio
async def test_making_live_diffs_the_live_version_against_the_one_made_live(world):
    shown = await _shown(await changes.live_change(MAINTAINER, ITEM, 2))

    assert list(shown) == ["SKILL.md", "new.md", "old.md"]
    assert shown["SKILL.md"][1].startswith("--- v1/SKILL.md\n+++ v2/SKILL.md\n")


@pytest.mark.asyncio
async def test_the_same_files_make_no_diff(world):
    world.item = item(maintainer=True, live_version=1, last_version=3, draft_version=3)
    world.versions = {1, 3}
    ARCHIVES[b"v3"] = ARCHIVES[b"v1"]
    try:
        details = await _details(await changes.live_change(MAINTAINER, ITEM, 3))
    finally:
        del ARCHIVES[b"v3"]

    assert details["diff"] == []


def _upload(files: dict[str, Any]) -> None:
    ARCHIVES[b"upload"] = files


@pytest.fixture
def upload():
    """Sets what the uploaded folder holds for one test."""
    before = ARCHIVES[b"upload"]
    yield _upload
    ARCHIVES[b"upload"] = before


@pytest.mark.asyncio
async def test_a_script_made_executable_with_the_same_bytes_is_a_change(world, upload):
    """The dialog never says "no file changes" for a change that alters what
    runs: the bit alone is shown, with an empty diff."""
    ARCHIVES[b"v1"] = {**ARCHIVES[b"v1"], "run.sh": File(b"echo\n", False), "tool.py": File(b"x", True)}
    try:
        upload({
            **ARCHIVES[b"v1"],
            "run.sh": File(b"echo\n", True),
            "tool.py": File(b"y", False),
            "new.sh": File(b"#!/bin/sh\n", True),
        })
        details = await _details(await changes.publish_change(MAINTAINER, _content(), "", False))
    finally:
        ARCHIVES[b"v1"] = {k: v for k, v in ARCHIVES[b"v1"].items() if k not in ("run.sh", "tool.py")}

    by_path = {f["path"]: f for f in details["diff"]}
    assert set(by_path) == {"run.sh", "tool.py", "new.sh"}
    assert by_path["run.sh"] == {
        "path": "run.sh", "change": "changed", "diff": "", "omitted": None, "mode": "+x",
    }
    assert by_path["tool.py"]["mode"] == "-x" and "+y" in by_path["tool.py"]["diff"]
    assert by_path["new.sh"]["change"] == "added" and by_path["new.sh"]["mode"] == "+x"


@pytest.mark.asyncio
async def test_a_binary_file_and_one_past_the_file_bounds_are_marked_and_not_diffed(world, upload):
    big = b"line\n" * (changes.diff.DIFF_FILE_MAX_LINES + 1)
    upload({"SKILL.md": b"one", "logo.png": b"\x89PNG\0\0", "data.csv": big, "empty.md": b"", "z.md": b"z"})

    shown = await _shown(await changes.publish_change(MAINTAINER, _content(), "", False))

    assert shown["logo.png"] == ("added", None, "binary")
    assert shown["data.csv"] == ("added", None, "too_large")
    # An empty file added has an empty diff, not a missing one.
    assert shown["empty.md"] == ("added", "", None)
    # Files after one left out are still shown.
    assert shown["z.md"][2] is None and "+z" in shown["z.md"][1]


@pytest.mark.asyncio
async def test_diffs_past_the_cap_are_left_out_and_smaller_ones_after_them_still_shown(world, upload):
    # Each file's diff alone fits the cap; the first two together do not.
    half = b"x" * (changes.APPROVAL_DIFF_CAP // 2)
    upload({"SKILL.md": b"one", "a.md": half, "b.md": half, "c.md": b"small"})

    change = await changes.publish_change(MAINTAINER, _content(), "", False)
    shown = await _shown(change)

    assert shown["a.md"][2] is None and shown["a.md"][1]
    assert shown["b.md"] == ("added", None, "cap")
    assert shown["c.md"][2] is None and "+small" in shown["c.md"][1]
    details = await _details(change)
    carried = sum(len(json.dumps(f["diff"])) for f in details["diff"] if f["diff"] is not None)
    assert carried <= changes.APPROVAL_DIFF_CAP


@pytest.mark.asyncio
async def test_the_cap_counts_the_diff_as_it_is_stored(world, upload):
    # 10 KB of CJK text is some 30 KB of UTF-8 but 60 KB of escaped JSON.
    upload({"SKILL.md": b"one", "zh.md": ("中" * 10_000).encode()})

    shown = await _shown(await changes.publish_change(MAINTAINER, _content(), "", False))

    assert shown["zh.md"] == ("added", None, "cap")


@pytest.mark.asyncio
async def test_the_same_change_shows_the_same_diff_each_time_it_is_built(world, upload):
    half = b"x" * (changes.APPROVAL_DIFF_CAP // 2)
    upload({"SKILL.md": b"one", "a.md": half, "b.md": half, "c.md": b"small", "bin": b"\0"})

    first = await changes.publish_change(MAINTAINER, _content(), "", False)
    again = await changes.publish_change(MAINTAINER, _content(), "", False)

    assert json.dumps(await _details(first), sort_keys=True) == json.dumps(
        await _details(again), sort_keys=True
    )


@pytest.mark.asyncio
async def test_planning_a_version_change_downloads_nothing_until_it_is_described(world, monkeypatch):
    fetched = []

    async def version_archive(item_id, version):
        fetched.append(version)
        return f"v{version}".encode()

    monkeypatch.setattr(changes, "version_archive", version_archive)

    published = await changes.publish_change(MAINTAINER, _content(), "", False)
    made_live = await changes.live_change(MAINTAINER, ITEM, 2)
    assert fetched == []

    await published.describe()
    await made_live.describe()
    assert sorted(fetched) == [1, 1, 2]


# --- unpublishing and discarding -------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("stated", [None, {"live_version": 1}])
async def test_unpublishing_names_the_live_version_and_expects_it(world, stated):
    change = await changes.unpublish_change(MAINTAINER, ITEM, stated)

    assert change.doing == "unpublishing dcf"
    assert await _details(change) == {"kind": "unpublish", "version": 1}
    assert change.expected == {"live_version": 1}
    assert change.pinned == {}


@pytest.mark.asyncio
async def test_unpublishing_refuses_nothing_live_and_a_version_that_is_no_longer_the_live_one(world):
    refused = await _refused(changes.unpublish_change(MAINTAINER, ITEM, {"live_version": 2}))
    assert (refused.status, refused.kind) == (409, "changed")

    world.item = item(maintainer=True, live_version=None, draft_version=1, last_version=1)
    refused = await _refused(changes.unpublish_change(MAINTAINER, ITEM, None))
    assert (refused.status, refused.kind) == (409, "not_live")
    assert "dcf" in refused.message


@pytest.mark.asyncio
@pytest.mark.parametrize("stated", [None, {"draft_version": 2}])
async def test_discarding_names_the_draft_and_expects_it(world, stated):
    change = await changes.discard_change(MAINTAINER, ITEM, stated)

    assert change.doing == "discarding dcf's draft"
    assert await _details(change) == {"kind": "discard", "version": 2}
    assert change.expected == {"draft_version": 2}
    assert change.pinned == {}


@pytest.mark.asyncio
async def test_discarding_refuses_no_draft_and_a_draft_that_is_no_longer_the_one_asked_about(world):
    refused = await _refused(changes.discard_change(MAINTAINER, ITEM, {"draft_version": 1}))
    assert (refused.status, refused.kind) == (409, "changed")

    world.item = item(maintainer=True, live_version=1, draft_version=None, last_version=1)
    refused = await _refused(changes.discard_change(MAINTAINER, ITEM, None))
    assert (refused.status, refused.kind) == (409, "no_draft")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call",
    [
        lambda: changes.unpublish_change(MEMBER, ITEM, None),
        lambda: changes.discard_change(MEMBER, ITEM, None),
        lambda: changes.maintainer_add_change(MEMBER, ITEM, "a@x.com"),
        lambda: changes.maintainer_remove_change(MEMBER, ITEM, "u2"),
        lambda: changes.ask_change(MEMBER, ITEM, True, [], ""),
    ],
    ids=["unpublish", "discard", "add", "remove", "ask"],
)
async def test_each_maintainer_write_refuses_a_plain_member_before_reading_further(world, call):
    world.item = item(maintainer=False, live_version=1, draft_version=2, last_version=2)

    refused = await _refused(call())

    assert (refused.status, refused.kind) == (403, "not_maintainer")


@pytest.mark.asyncio
async def test_an_item_the_viewer_may_not_see_is_not_found(world):
    world.item = item(maintainer=False, live_version=None, last_version=1)

    refused = await _refused(changes.unpublish_change(MEMBER, ITEM, None))

    assert (refused.status, refused.kind) == (404, "not_found")


# --- maintainers -----------------------------------------------------------------


@pytest.mark.asyncio
async def test_adding_a_maintainer_shows_the_person_and_pins_who_the_address_named(world):
    world.members = [{"user_id": "u2", "email": "bo@acme.com", "name": "Bo"}]

    change = await changes.maintainer_add_change(MAINTAINER, ITEM, "BO@acme.com")

    assert change.doing == "adding a maintainer to dcf"
    assert await _details(change) == {"kind": "maintainer_add", "email": "bo@acme.com", "person_name": "Bo"}
    assert change.pinned == {"person": "u2"}
    assert change.expected == {}


@pytest.mark.asyncio
async def test_adding_a_maintainer_falls_back_to_the_address_given(world):
    world.members = [{"user_id": "u2", "email": None, "name": None}]

    change = await changes.maintainer_add_change(MAINTAINER, ITEM, "bo@acme.com")

    assert (await _details(change))["person_name"] is None
    assert (await _details(change))["email"] == "bo@acme.com"


@pytest.mark.asyncio
async def test_adding_a_maintainer_outside_the_organization_propagates_the_refusal(world, monkeypatch):
    async def outside(viewer, emails):
        raise CatalogRefusal(400, "not_in_org", "No account", emails=list(emails))

    monkeypatch.setattr(changes.maintainers, "members", outside)

    refused = await _refused(changes.maintainer_add_change(MAINTAINER, ITEM, "x@y.com"))

    assert refused.kind == "not_in_org"


@pytest.mark.asyncio
async def test_removing_a_maintainer_shows_the_person(world):
    world.maintainers = [
        {"user_id": "u1", "email": "a@acme.com", "name": "Al"},
        {"user_id": "u2", "email": "bo@acme.com", "name": "Bo"},
    ]

    change = await changes.maintainer_remove_change(MAINTAINER, ITEM, "u2")

    assert change.doing == "removing a maintainer from dcf"
    assert await _details(change) == {"kind": "maintainer_remove", "email": "bo@acme.com", "person_name": "Bo"}
    assert change.expected == {} and change.pinned == {}


@pytest.mark.asyncio
async def test_removing_refuses_someone_who_is_not_a_maintainer_and_the_last_one(world):
    world.maintainers = [{"user_id": "u1", "email": "a@acme.com", "name": "Al"}]

    refused = await _refused(changes.maintainer_remove_change(MAINTAINER, ITEM, "u9"))
    assert (refused.status, refused.kind) == (404, "not_a_maintainer")

    refused = await _refused(changes.maintainer_remove_change(MAINTAINER, ITEM, "u1"))
    assert (refused.status, refused.kind) == (409, "last_maintainer")


# --- asking for an audience ------------------------------------------------------


@pytest.fixture
def asker():
    return viewer(teams=(("t1", "member"), ("t2", "member")), user_id="maint-1")


@pytest.mark.asyncio
async def test_asking_names_the_teams_and_trims_the_note(world, asker):
    change = await changes.ask_change(asker, ITEM, True, ["t1", "t1", "", "t2"], "  please  ")

    assert change.doing == "asking the admins to deploy dcf"
    assert await _details(change) == {"kind": "ask", "org": True, "teams": ["T1", "T2"], "note": "please"}
    assert change.expected == {} and change.pinned == {}


@pytest.mark.asyncio
async def test_asking_for_nothing_a_team_one_is_not_in_or_what_is_covered_is_refused(world, asker):
    refused = await _refused(changes.ask_change(asker, ITEM, False, [], ""))
    assert (refused.status, refused.kind) == (422, "no_audience")

    refused = await _refused(changes.ask_change(asker, ITEM, False, ["t1", "zz"], ""))
    assert (refused.status, refused.kind) == (400, "unknown_team")
    assert refused.extra == {"team_ids": ["zz"]}

    world.item = item(maintainer=True, live_version=1, audience_team_ids=["t1", "t2"])
    refused = await _refused(changes.ask_change(asker, ITEM, False, ["t1"], ""))
    assert (refused.status, refused.kind) == (409, "already_covered")

    world.item = item(maintainer=True, live_version=1, audience_org=True)
    refused = await _refused(changes.ask_change(asker, ITEM, True, [], ""))
    assert refused.kind == "already_covered"


@pytest.mark.asyncio
async def test_asking_for_the_org_is_not_covered_by_teams_alone(world, asker):
    world.item = item(maintainer=True, live_version=1, audience_team_ids=["t1"])

    change = await changes.ask_change(asker, ITEM, True, ["t1"], "")

    assert (await _details(change))["org"] is True


# --- who the skill reaches -------------------------------------------------------


@pytest.mark.asyncio
async def test_changing_the_audience_shows_both_sides_by_team_name_and_expects_the_before(world):
    world.item = item(
        maintainer=False, live_version=1, audience_org=False, audience_team_ids=["t1"],
        audience_team_names={"t1": "Alpha", "gone": "Gone"},
    )

    change = await changes.audience_change(ADMIN, ITEM, True, ["t1", "t2"])

    assert change.doing == "changing who gets dcf"
    assert await _details(change) == {
        "kind": "audience",
        "before": {"org": False, "teams": ["T1"]},
        "after": {"org": True, "teams": ["T1", "T2"]},
    }
    assert change.expected == {"audience_org": False, "audience_team_ids": ["t1"]}
    assert change.pinned == {}


@pytest.mark.asyncio
async def test_a_team_left_the_viewer_does_not_list_is_named_from_the_item(world):
    world.item = item(
        live_version=1, audience_team_ids=["gone"], audience_team_names={"gone": "Gone"}
    )

    change = await changes.audience_change(ADMIN, ITEM, False, [])

    details = await _details(change)
    assert details["before"] == {"org": False, "teams": ["Gone"]}
    assert details["after"] == {"org": False, "teams": []}


@pytest.mark.asyncio
async def test_changing_the_audience_is_refused_as_the_deployers_rights_refuse_it(world):
    world.item = item(live_version=1)

    refused = await _refused(changes.audience_change(MEMBER, ITEM, False, ["t1"]))
    assert (refused.status, refused.kind) == (403, "not_deployer")

    refused = await _refused(changes.audience_change(TEAM_ADMIN, ITEM, True, []))
    assert refused.kind == "not_org_admin"

    refused = await _refused(changes.audience_change(TEAM_ADMIN, ITEM, False, ["t2"]))
    assert refused.kind == "not_team_admin"

    refused = await _refused(changes.audience_change(ADMIN, ITEM, False, ["other"]))
    assert refused.kind == "unknown_team"


# --- dismissing a request --------------------------------------------------------


def _request(**overrides: Any) -> dict[str, Any]:
    return {
        "request_id": "req-1", "org": False, "team_ids": ["t1"],
        "requested_by_name": "Bo", "note": "for the desk", **overrides,
    }


@pytest.mark.asyncio
async def test_dismissing_shows_who_asked_and_why(world):
    world.item = item(live_version=1)
    world.requests = [_request(request_id="other"), _request()]

    change = await changes.dismiss_change(TEAM_ADMIN, "req-1")

    assert (change.item_id, change.name) == (ITEM, "dcf")
    assert change.doing == "dismissing a request for dcf"
    assert await _details(change) == {"kind": "dismiss", "requested_by": "Bo", "note": "for the desk"}
    assert change.expected == {} and change.pinned == {}


@pytest.mark.asyncio
async def test_dismissing_answers_not_found_for_what_the_viewer_cannot_deploy_or_does_not_find(world):
    world.item = item(live_version=1)
    world.requests = [_request()]

    refused = await _refused(changes.dismiss_change(MEMBER, "req-1"))
    assert (refused.status, refused.kind) == (404, "not_found")

    world.requests = []
    refused = await _refused(changes.dismiss_change(ADMIN, "req-1"))
    assert refused.kind == "not_found"

    world.request_item = None
    refused = await _refused(changes.dismiss_change(ADMIN, "req-1"))
    assert refused.kind == "not_found"


@pytest.mark.asyncio
async def test_a_team_admin_may_not_dismiss_a_request_for_the_org_or_for_teams_they_do_not_admin(world):
    world.item = item(live_version=1)

    world.requests = [_request(org=True)]
    refused = await _refused(changes.dismiss_change(TEAM_ADMIN, "req-1"))
    assert (refused.status, refused.kind) == (403, "not_deployer")
    assert "organization admin" in refused.message

    world.requests = [_request(team_ids=["t2"])]
    refused = await _refused(changes.dismiss_change(TEAM_ADMIN, "req-1"))
    assert refused.kind == "not_deployer"
    assert "team it names" in refused.message


# --- the plan and the write refuse alike -----------------------------------------

ASKER = viewer(teams=(("t1", "member"), ("t2", "member")), user_id="maint-1")
LIVE = {"maintainer": True, "live_version": 1, "draft_version": 2, "last_version": 2}
TWO = [{"user_id": "u1", "email": "a@x", "name": "A"}, {"user_id": "u2", "email": "b@x", "name": "B"}]

#: (id, the item and rows, the builder, the service) for each refusal both run.
REFUSED_ALIKE = [
    ("ask-nothing", {**LIVE}, {},
     lambda: changes.ask_change(ASKER, ITEM, False, [], ""),
     lambda: requests.ask(ASKER, ITEM, False, [], "")),
    ("ask-unknown-team", {**LIVE}, {},
     lambda: changes.ask_change(ASKER, ITEM, False, ["t1", "zz"], ""),
     lambda: requests.ask(ASKER, ITEM, False, ["t1", "zz"], "")),
    ("ask-covered", {**LIVE, "audience_team_ids": ["t1"]}, {},
     lambda: changes.ask_change(ASKER, ITEM, False, ["t1"], ""),
     lambda: requests.ask(ASKER, ITEM, False, ["t1"], "")),
    ("dismiss-org-request", {"live_version": 1}, {"requests": [{
        "request_id": "req-1", "org": True, "team_ids": ["t1"], "requested_by_name": "B", "note": "",
    }]},
     lambda: changes.dismiss_change(TEAM_ADMIN, "req-1"),
     lambda: requests.dismiss(TEAM_ADMIN, "req-1")),
    ("dismiss-other-team", {"live_version": 1}, {"requests": [{
        "request_id": "req-1", "org": False, "team_ids": ["t2"], "requested_by_name": "B", "note": "",
    }]},
     lambda: changes.dismiss_change(TEAM_ADMIN, "req-1"),
     lambda: requests.dismiss(TEAM_ADMIN, "req-1")),
    ("dismiss-not-open", {"live_version": 1}, {"requests": []},
     lambda: changes.dismiss_change(ADMIN, "req-1"),
     lambda: requests.dismiss(ADMIN, "req-1")),
    ("remove-not-a-maintainer", {**LIVE}, {"maintainers": TWO},
     lambda: changes.maintainer_remove_change(MAINTAINER, ITEM, "u9"),
     lambda: maintainers.remove(MAINTAINER, ITEM, "u9")),
    ("remove-the-last", {**LIVE}, {"maintainers": TWO[:1]},
     lambda: changes.maintainer_remove_change(MAINTAINER, ITEM, "u1"),
     lambda: maintainers.remove(MAINTAINER, ITEM, "u1")),
    ("audience-not-deployer", {"live_version": 1}, {},
     lambda: changes.audience_change(MEMBER, ITEM, False, ["t1"]),
     lambda: audience.set_audience(MEMBER, ITEM, False, ["t1"])),
    ("audience-not-org-admin", {"live_version": 1}, {},
     lambda: changes.audience_change(TEAM_ADMIN, ITEM, True, []),
     lambda: audience.set_audience(TEAM_ADMIN, ITEM, True, [])),
    ("audience-not-team-admin", {"live_version": 1}, {},
     lambda: changes.audience_change(TEAM_ADMIN, ITEM, False, ["t2"]),
     lambda: audience.set_audience(TEAM_ADMIN, ITEM, False, ["t2"])),
    ("audience-unknown-team", {"live_version": 1}, {},
     lambda: changes.audience_change(ADMIN, ITEM, False, ["other"]),
     lambda: audience.set_audience(ADMIN, ITEM, False, ["other"])),
    ("audience-moved", {"live_version": 1, "audience_org": True}, {},
     lambda: changes.audience_change(ADMIN, ITEM, False, [], audience.as_expected(False, [])),
     lambda: audience.set_audience(ADMIN, ITEM, False, [], expected=audience.as_expected(False, []))),
    ("live-moved", {**LIVE}, {},
     lambda: changes.live_change(MAINTAINER, ITEM, 2, {"live_version": 9}),
     lambda: versions.make_live(MAINTAINER, ITEM, 2, expected={"live_version": 9})),
    ("live-no-version", {**LIVE}, {},
     lambda: changes.live_change(MAINTAINER, ITEM, 7),
     lambda: versions.make_live(MAINTAINER, ITEM, 7)),
    ("unpublish-moved", {**LIVE}, {},
     lambda: changes.unpublish_change(MAINTAINER, ITEM, {"live_version": 9}),
     lambda: versions.unpublish(MAINTAINER, ITEM, expected={"live_version": 9})),
    ("discard-moved", {**LIVE}, {},
     lambda: changes.discard_change(MAINTAINER, ITEM, {"draft_version": 9}),
     lambda: versions.discard_draft(MAINTAINER, ITEM, expected={"draft_version": 9})),
    ("publish-newer", {**LIVE, "last_hash": "sha256:old"}, {},
     lambda: changes.publish_change(MAINTAINER, _content(), "n", False, {"last_version": 1}),
     lambda: publish.publish(MAINTAINER, _content(), note="n", draft=False, expected={"last_version": 1})),
    ("publish-moved", {**LIVE, "last_hash": "sha256:old"}, {},
     lambda: changes.publish_change(MAINTAINER, _content(), "n", False, {"live_version": 7}),
     lambda: publish.publish(MAINTAINER, _content(), note="n", draft=False, expected={"live_version": 7})),
]


def _as_refused(refusal: CatalogRefusal) -> tuple:
    return refusal.status, refusal.kind, refusal.message, refusal.extra


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "rows", "plan", "write"), [r[1:] for r in REFUSED_ALIKE], ids=[r[0] for r in REFUSED_ALIKE],
)
async def test_the_plan_refuses_as_the_write_refuses_on_the_same_rows(world, row, rows, plan, write):
    world.item = item(**row)
    for name, value in rows.items():
        setattr(world, name, value)

    planned = await _refused(plan())
    written = await _refused(write())

    assert _as_refused(planned) == _as_refused(written)
