"""The catalog's write tools: who gets which, what a write does with the
person's answer, and what a published folder may hold. The rights and the
writes are the services', tested beside them; here they are stood in for.

A write stops on ``interrupt`` and the turn runs the tool again from its
start with the answer, so each test runs a tool twice, as LangGraph does:
once to the card, once with the decision.
"""

from __future__ import annotations

import asyncio
import os
import zipfile
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import org_catalog as db
from src.server.services.org_catalog import agent as catalog
from src.server.services.org_catalog import (
    audience,
    maintainers,
    publish,
    requests,
    rights,
    versions,
)
from src.server.services.org_catalog.agent import CatalogReach, FolderError
from src.server.services.org_catalog.diff import ChangedPaths
from src.server.services.org_catalog.errors import CatalogRefusal, storage_failed
from src.tools.org_catalog import build_catalog_tools
from tests.unit.server.services.org_catalog._support import item, viewer

AUTHOR = CatalogReach(author=True, deploy=False)
BOTH = CatalogReach(author=True, deploy=True)


def _viewer(*, admin=False, can_create=False, deployer=False):
    return SimpleNamespace(org_id="org-a", admin=admin, can_create=can_create, deployer=deployer)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("viewer", "maintains", "want"),
    [
        (_viewer(), set(), None),
        (_viewer(), {"item-1"}, CatalogReach(author=True, deploy=False)),
        (_viewer(can_create=True), set(), CatalogReach(author=True, deploy=False)),
        (_viewer(deployer=True), set(), CatalogReach(author=False, deploy=True)),
        (_viewer(admin=True, deployer=True), set(), CatalogReach(author=True, deploy=True)),
    ],
    ids=["member", "maintainer", "may-create", "team-admin-only", "org-admin"],
)
async def test_the_groups_follow_the_rights(monkeypatch, viewer, maintains, want):
    monkeypatch.setattr(catalog.rights, "viewer_for", AsyncMock(return_value=viewer))
    monkeypatch.setattr(catalog.db, "maintained", AsyncMock(return_value=maintains))
    assert await catalog.reach("user-1") == want


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [CatalogRefusal(404, "not_found", "Not found", plain=True), HTTPException(status_code=503)],
    ids=["outside-the-catalog", "account-unreadable"],
)
async def test_rights_that_cannot_be_read_give_no_tools(monkeypatch, error):
    monkeypatch.setattr(catalog.rights, "viewer_for", AsyncMock(side_effect=error))
    assert await catalog.reach("user-1") is None


@pytest.mark.parametrize(
    ("reach", "deploy", "author"),
    [(AUTHOR, False, True), (CatalogReach(author=False, deploy=True), True, False), (BOTH, True, True)],
)
def test_each_group_binds_its_tools(reach, deploy, author):
    built = build_catalog_tools(reach, user_id="u", thread_id="t", sandbox=None)
    names = {t.name for t in built.tools}
    assert ("catalog_publish" in names) is author
    assert ("catalog_set_audience" in names) is deploy
    assert len(names) == 6 * author + 2 * deploy
    # Only a publish waits for the computer's files.
    assert set(built.free_of_computer) == names - {"catalog_publish"}
    assert built.main_only


# --- the person's answer ---------------------------------------------------------------


class Card(Exception):
    """The turn stopping on the approval card."""


class FakeRedis:
    def __init__(self):
        self.data: dict[str, str] = {}

    async def set(self, key, value, *, ex=None, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    async def get(self, key):
        return self.data.get(key)

    async def delete(self, key):
        self.data.pop(key, None)


@pytest.fixture
def cards(monkeypatch):
    """The approval card and Redis: ``answer(run, decision)`` runs a tool to
    its card, then again with the person's decision."""
    env = SimpleNamespace(redis=FakeRedis(), shown=[], resume=None, viewer=viewer(admin=True))

    def interrupt(value):
        if env.resume is None:
            env.shown.append(value["action_requests"][0]["args"])
            raise Card
        decision, env.resume = env.resume, None
        return {"decisions": [decision]}

    async def answer(run, decision, *, between=None):
        with pytest.raises(Card):
            await run()
        if between is not None:
            between()
        env.resume = decision
        return await run()

    env.answer = answer
    monkeypatch.setattr(catalog, "interrupt", interrupt)
    monkeypatch.setattr(catalog, "get_cache_client", lambda: SimpleNamespace(client=env.redis))
    monkeypatch.setattr(rights, "viewer_for", AsyncMock(side_effect=lambda *_, **__: env.viewer))
    return env


APPROVE = {"type": "approve"}


def _tool(name, reach=BOTH, sandbox=None):
    built = build_catalog_tools(reach, user_id="u", thread_id="thread-1", sandbox=sandbox)
    return next(t for t in built.tools if t.name == name)


@pytest.fixture
def publish_env(monkeypatch, cards):
    env = SimpleNamespace(
        content=SimpleNamespace(name="dcf", archive=b"zip", content_hash="h1"),
        item=item(last_version=2, live_version=2, maintainer=True),
        publish=AsyncMock(return_value=publish.Published({"item_id": "item-1"}, 3, False)),
    )
    monkeypatch.setattr(catalog, "pull_folder", AsyncMock(side_effect=lambda *_: env.content))
    monkeypatch.setattr(publish, "precheck", AsyncMock(side_effect=lambda *_: env.item))
    monkeypatch.setattr(publish, "publish", env.publish)
    monkeypatch.setattr(
        catalog,
        "publish_changes",
        AsyncMock(return_value=ChangedPaths(added=["a.py"], changed=["SKILL.md"], removed=[])),
    )
    tool = _tool("catalog_publish")
    env.run = lambda: tool.coroutine(folder="dcf", note="Adds a table", tool_call_id="call-1", draft=True)
    return env


@pytest.mark.asyncio
async def test_an_approved_publish_publishes_what_was_shown(cards, publish_env):
    result = await cards.answer(publish_env.run, APPROVE)
    assert cards.shown[0]["adds"] == "a.py"
    assert cards.shown[0]["goes live"] == "no, a draft"
    publish_env.publish.assert_awaited_once()
    assert publish_env.publish.await_args.args == (cards.viewer, publish_env.content)
    assert publish_env.publish.await_args.kwargs == {
        "note": "Adds a table",
        "draft": True,
        "expected_last_version": 2,
        "expected": {"live_version": 2, "draft_version": None},
    }
    assert result == "Published dcf v3, a draft."
    assert cards.redis.data == {}  # the hold goes with the answer


@pytest.mark.asyncio
async def test_a_publish_writes_only_onto_the_version_it_was_shown_against(cards, publish_env):
    await cards.answer(publish_env.run, APPROVE)
    assert publish_env.publish.await_args.kwargs["expected_last_version"] == 2


@pytest.mark.asyncio
async def test_a_version_published_while_the_card_waited_refuses_the_publish(cards, publish_env):
    def published():
        publish_env.item = item(last_version=3, live_version=2, draft_version=3, maintainer=True)

    result = await cards.answer(publish_env.run, APPROVE, between=published)
    publish_env.publish.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_the_card_names_the_draft_a_publish_replaces(cards, publish_env):
    publish_env.item = item(last_version=3, live_version=2, draft_version=3, maintainer=True)
    with pytest.raises(Card):
        await publish_env.run()
    assert cards.shown[0]["replaces draft"] == "v3"


@pytest.mark.asyncio
async def test_a_declined_publish_changes_nothing(cards, publish_env):
    result = await cards.answer(publish_env.run, {"type": "reject", "message": "not yet"})
    publish_env.publish.assert_not_awaited()
    assert 'declined publishing dcf, saying: "not yet"' in result


@pytest.mark.asyncio
async def test_a_folder_changed_after_the_ask_is_not_published(cards, publish_env):
    def edit():
        publish_env.content = SimpleNamespace(name="dcf", archive=b"zip2", content_hash="h2")

    result = await cards.answer(publish_env.run, APPROVE, between=edit)
    publish_env.publish.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_no_ask_without_a_hold_on_what_was_asked(monkeypatch, cards, publish_env):
    monkeypatch.setattr(catalog, "get_cache_client", lambda: SimpleNamespace(client=None))
    result = await publish_env.run()
    assert cards.shown == []
    publish_env.publish.assert_not_awaited()
    assert result.startswith("Refused")


@pytest.mark.asyncio
async def test_a_yes_after_the_hold_is_gone_is_not_applied(cards, publish_env):
    result = await cards.answer(publish_env.run, APPROVE, between=cards.redis.data.clear)
    publish_env.publish.assert_not_awaited()
    assert "could not be checked" in result


@pytest.mark.asyncio
async def test_the_hold_is_the_threads_own(cards, publish_env):
    with pytest.raises(Card):
        await publish_env.run()
    assert list(cards.redis.data) == ["org_catalog:asked:thread-1:call-1"]


@pytest.mark.asyncio
async def test_a_request_filed_while_the_card_waited_is_not_dismissed(monkeypatch, cards):
    open_now = [{"request_id": "r1", "team_ids": [], "requested_by_name": "Ann", "note": "pls"}]
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item()))
    monkeypatch.setattr(db, "list_open_requests", AsyncMock(side_effect=lambda *_: list(open_now)))
    dismiss = AsyncMock()
    monkeypatch.setattr(requests, "dismiss_open", dismiss)
    tool = _tool("catalog_dismiss_requests")

    def filed():
        open_now.append({"request_id": "r2", "team_ids": [], "requested_by_name": "Bo", "note": "pls"})

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", tool_call_id="call-2"), APPROVE, between=filed
    )
    dismiss.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_a_rollback_approved_from_another_live_version_is_not_made(monkeypatch, cards):
    state = {"live": 2}
    monkeypatch.setattr(
        catalog,
        "item_named",
        AsyncMock(side_effect=lambda *_: item(live_version=state["live"], maintainer=True)),
    )
    monkeypatch.setattr(
        catalog, "version_changes", AsyncMock(return_value=ChangedPaths([], ["SKILL.md"], []))
    )
    make_live = AsyncMock()
    monkeypatch.setattr(versions, "make_live", make_live)
    tool = _tool("catalog_make_live")

    def published():
        state["live"] = 3

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", version=1, tool_call_id="call-3"),
        APPROVE,
        between=published,
    )
    assert cards.shown[0]["live now"] == "v2"
    make_live.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_an_unchanged_rollback_is_made(monkeypatch, cards):
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(live_version=2, maintainer=True)))
    monkeypatch.setattr(
        catalog, "version_changes", AsyncMock(return_value=ChangedPaths([], ["SKILL.md"], []))
    )
    make_live = AsyncMock()
    monkeypatch.setattr(versions, "make_live", make_live)
    tool = _tool("catalog_make_live")
    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", version=1, tool_call_id="call-4"), APPROVE
    )
    make_live.assert_awaited_once()
    assert make_live.await_args.args[1:] == (item()["item_id"], 1)
    assert make_live.await_args.kwargs == {"expected": {"live_version": 2, "draft_version": None}}
    assert (cards.shown[0]["make live"], cards.shown[0]["rollback"]) == ("v1, a past version", "yes")
    assert result == "dcf v1 is live."


@pytest.mark.asyncio
async def test_a_draft_discarded_while_the_card_waited_is_not_made_live(monkeypatch, cards):
    """The card promised the current draft; once another maintainer
    discards it, v2 is a past version and the yes is not for that."""
    state = {"draft": 2}
    monkeypatch.setattr(
        catalog, "item_named",
        AsyncMock(side_effect=lambda *_: item(
            live_version=1, draft_version=state["draft"], last_version=2, maintainer=True
        )),
    )
    monkeypatch.setattr(
        catalog, "version_changes", AsyncMock(return_value=ChangedPaths([], ["SKILL.md"], []))
    )
    make_live = AsyncMock()
    monkeypatch.setattr(versions, "make_live", make_live)
    tool = _tool("catalog_make_live")

    def discarded():
        state["draft"] = None

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", version=2, tool_call_id="call-14"),
        APPROVE,
        between=discarded,
    )
    assert cards.shown[0]["make live"] == "v2, the current draft"
    make_live.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_a_promotion_holds_the_draft_it_was_shown_under_the_lock(monkeypatch, cards):
    monkeypatch.setattr(
        catalog, "item_named",
        AsyncMock(return_value=item(live_version=1, draft_version=2, last_version=2, maintainer=True)),
    )
    monkeypatch.setattr(
        catalog, "version_changes", AsyncMock(return_value=ChangedPaths([], ["SKILL.md"], []))
    )
    make_live = AsyncMock(side_effect=CatalogRefusal(409, "changed", "This skill changed since you looked."))
    monkeypatch.setattr(versions, "make_live", make_live)
    tool = _tool("catalog_make_live")

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", version=2, tool_call_id="call-15"), APPROVE
    )
    assert make_live.await_args.kwargs == {"expected": {"live_version": 1, "draft_version": 2}}
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_a_yes_is_for_the_item_shown_not_another_of_its_name(monkeypatch, cards):
    """Same name and same card text, but another item by the answer (the
    user's organization changed, say): nothing is written."""
    state = {"item": item(live_version=2, maintainer=True)}
    monkeypatch.setattr(catalog, "item_named", AsyncMock(side_effect=lambda *_: state["item"]))
    unpublish = AsyncMock()
    monkeypatch.setattr(versions, "unpublish", unpublish)
    tool = _tool("catalog_unpublish")

    def elsewhere():
        state["item"] = item(item_id="other-item", org_id="org-b", live_version=2, maintainer=True)

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", tool_call_id="call-16"), APPROVE, between=elsewhere
    )
    unpublish.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_a_new_skill_approved_in_one_organization_is_not_published_in_another(cards, publish_env):
    from src.server.services.account_contract import Account, Org
    from src.server.services.features import Member

    publish_env.item = None

    def moved():
        account = Account(org=Org("org-b", "Other", admin=True))
        cards.viewer = type(cards.viewer)("u", Member(account, account.org, cards.viewer.member.policy))

    result = await cards.answer(publish_env.run, APPROVE, between=moved)
    publish_env.publish.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("draft", "said"),
    [
        (True, "Published dcf v1, a draft as a new skill that only the user gets."),
        (False, "Published dcf v1, live as a new skill, which reaches no one until an admin deploys it."),
    ],
    ids=["draft", "live"],
)
async def test_a_new_skill_says_who_gets_it(monkeypatch, cards, publish_env, draft, said):
    publish_env.item = None
    publish_env.publish.return_value = publish.Published({"item_id": "item-1"}, 1, True)
    tool = _tool("catalog_publish")

    result = await cards.answer(
        lambda: tool.coroutine(folder="dcf", note="First", tool_call_id="call-17", draft=draft),
        APPROVE,
    )
    assert result == said


@pytest.mark.asyncio
async def test_a_version_made_live_after_the_answer_is_read_refuses_the_write(monkeypatch, cards):
    """The live version moved between the resumed run's read and the
    service's lock: the service refuses, and the model is told to ask again."""
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(live_version=2, maintainer=True)))
    unpublish = AsyncMock(side_effect=CatalogRefusal(409, "changed", "This skill changed since you looked."))
    monkeypatch.setattr(versions, "unpublish", unpublish)
    tool = _tool("catalog_unpublish")

    result = await cards.answer(lambda: tool.coroutine(skill="dcf", tool_call_id="call-12"), APPROVE)

    assert unpublish.await_args.kwargs == {"expected": {"live_version": 2}}
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_an_address_outside_the_organization_is_refused_before_the_card(monkeypatch, cards):
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(maintainer=True)))
    monkeypatch.setattr(db, "list_maintainers", AsyncMock(return_value=[]))
    alice = {"user_id": "u-a", "name": "Alice", "email": "alice@x.test"}
    monkeypatch.setattr(
        maintainers.users_db, "user_by_email",
        AsyncMock(side_effect=lambda email: alice if email == "alice@x.test" else None),
    )
    monkeypatch.setattr(maintainers.account, "active_in", AsyncMock(return_value=True))
    change = AsyncMock()
    monkeypatch.setattr(maintainers, "change", change)
    tool = _tool("catalog_maintainers")

    result = await tool.coroutine(
        skill="dcf", add=["alice@x.test", "bob@typo"], tool_call_id="call-7"
    )

    assert cards.shown == []
    change.assert_not_awaited()
    assert result.startswith("Refused") and "bob@typo" in result


@pytest.mark.asyncio
async def test_an_approved_maintainer_change_is_made_in_one_write(monkeypatch, cards):
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(maintainer=True)))
    monkeypatch.setattr(
        db, "list_maintainers",
        AsyncMock(return_value=[{"user_id": "u-me", "email": "me@x.test", "name": "Me"}]),
    )
    monkeypatch.setattr(maintainers, "members", AsyncMock(return_value=[{"user_id": "u-a"}]))
    change = AsyncMock()
    monkeypatch.setattr(maintainers, "change", change)
    tool = _tool("catalog_maintainers")

    await cards.answer(
        lambda: tool.coroutine(
            skill="dcf", add=["alice@x.test"], remove=["me@x.test"], tool_call_id="call-8"
        ),
        APPROVE,
    )

    change.assert_awaited_once()
    # The people the card stood for, by id: the addresses are not resolved again.
    assert change.await_args.kwargs == {"add_ids": ["u-a"], "remove": ["u-me"]}


@pytest.mark.asyncio
async def test_open_requests_are_dismissed_in_one_write(monkeypatch, cards):
    open_now = [
        {"request_id": r, "team_ids": [], "requested_by_name": "Ann", "note": "pls"}
        for r in ("r1", "r2")
    ]
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item()))
    monkeypatch.setattr(db, "list_open_requests", AsyncMock(return_value=open_now))
    dismiss_open = AsyncMock()
    monkeypatch.setattr(requests, "dismiss_open", dismiss_open)
    tool = _tool("catalog_dismiss_requests")

    result = await cards.answer(lambda: tool.coroutine(skill="dcf", tool_call_id="call-9"), APPROVE)

    dismiss_open.assert_awaited_once()
    assert dismiss_open.await_args.args[1:] == (item()["item_id"], ["r1", "r2"])
    assert result == "Dismissed 2 request(s) for dcf."


@pytest.mark.asyncio
async def test_a_team_admin_adds_their_team_and_keeps_one_they_cannot_name(monkeypatch, cards):
    """The item reaches t9, which the caller is not in; naming it as the
    item shows it keeps it while t1 is added."""
    cards.viewer = viewer(teams=(("t1", "admin"),), user_id="ta-1")
    reaching = item(live_version=1, audience_team_ids=["t9"], audience_team_names={"t9": "Nine"})
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=reaching))
    set_audience = AsyncMock()
    monkeypatch.setattr(audience, "set_audience", set_audience)
    tool = _tool("catalog_set_audience")

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", teams=["T1", "nine"], tool_call_id="call-10"), APPROVE
    )

    assert set_audience.await_args.args[1:] == (reaching["item_id"], False, ["t1", "t9"])
    assert set_audience.await_args.kwargs == {"expected": audience.as_expected(False, ["t9"])}
    assert cards.shown[0]["reaches now"] == "Nine"
    assert result == "dcf now reaches T1, nine."


@pytest.mark.asyncio
async def test_an_audience_for_a_skill_with_nothing_live_reaches_them_once_one_is(monkeypatch, cards):
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(last_version=1)))
    monkeypatch.setattr(audience, "set_audience", AsyncMock())
    tool = _tool("catalog_set_audience")

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", organization=True, tool_call_id="call-18"), APPROVE
    )
    assert result == (
        "dcf's audience is set to the whole organization; it reaches them once a version is live."
    )


@pytest.mark.asyncio
async def test_a_team_name_that_names_another_team_on_resume_is_not_applied(monkeypatch, cards):
    """The card shows the names the model gave; what they resolve to is
    pinned, so a team renamed while the card waited is not deployed to."""
    cards.viewer = viewer(teams=(("t1", "admin"),), user_id="ta-1")
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=item(live_version=1)))
    set_audience = AsyncMock()
    monkeypatch.setattr(audience, "set_audience", set_audience)
    tool = _tool("catalog_set_audience")

    def swapped():
        # t2 now carries the name "T1" the card showed; t1 is another name.
        from src.server.services.account_contract import Account, Team

        account = Account(
            org=cards.viewer.member.org,
            teams=(Team("t1", "Old", "admin"), Team("t2", "T1", "admin")),
        )
        cards.viewer = type(cards.viewer)(
            "ta-1", type(cards.viewer.member)(account, account.org, cards.viewer.member.policy)
        )

    result = await cards.answer(
        lambda: tool.coroutine(skill="dcf", teams=["T1"], tool_call_id="call-13"),
        APPROVE,
        between=swapped,
    )

    set_audience.assert_not_awaited()
    assert "changed before they answered" in result


@pytest.mark.asyncio
async def test_a_team_reached_by_neither_the_user_nor_the_skill_is_unknown(monkeypatch, cards):
    cards.viewer = viewer(teams=(("t1", "admin"),), user_id="ta-1")
    reaching = item(live_version=1, audience_team_ids=["t9"], audience_team_names={"t9": "Nine"})
    monkeypatch.setattr(catalog, "item_named", AsyncMock(return_value=reaching))
    tool = _tool("catalog_set_audience")

    result = await tool.coroutine(skill="dcf", teams=["Eight"], tool_call_id="call-11")

    assert cards.shown == []
    assert result == "Refused: No team named Eight among yours or the skill's: Nine, T1."


# --- refusals as the model reads them -------------------------------------------------


@pytest.mark.asyncio
async def test_an_outage_reads_as_one_to_retry(monkeypatch, cards, publish_env):
    monkeypatch.setattr(publish, "publish", AsyncMock(side_effect=storage_failed("store")))
    result = await cards.answer(publish_env.run, APPROVE)
    assert not result.startswith("Refused")
    assert "try again" in result
    assert "try again" in catalog.account_refusal_text(HTTPException(503, {"message": "down"}))


def test_a_refusal_keeps_only_what_the_model_can_use():
    text = catalog.refusal_text(
        CatalogRefusal(
            403, "not_maintainer", "Someone else maintains this skill.", maintainers=["Ann", "Bo"]
        )
    )
    assert text == "Refused: Someone else maintains this skill. Its maintainers: Ann, Bo."
    team = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
    text = catalog.refusal_text(
        CatalogRefusal(403, "not_team_admin", "You can deploy only to teams you admin.", team_ids=[team])
    )
    assert team not in text


# --- the folder on the computer ---------------------------------------------------------


class LocalSandbox:
    """A computer that is this machine, under ``root``: the folder read runs
    its real script here."""

    runtime = object()

    def __init__(self, root: Path):
        self._work_dir = str(root)

    async def _exec_call(self, command, timeout=60, *, env=None, retry_policy=None, **_):
        proc = await asyncio.create_subprocess_shell(
            command,
            env={**os.environ, **(env or {})},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await proc.communicate()
        return SimpleNamespace(stdout=out.decode(), stderr=err.decode(), exit_code=proc.returncode)

    async def adownload_file_bytes_capped(self, path, cap):
        return Path(path).read_bytes()


def _backend(root: Path):
    return SimpleNamespace(
        sandbox=LocalSandbox(root),
        validate_path=lambda path: True,
        normalize_path=lambda path: str(root / path),
    )


def _skill(folder: Path) -> Path:
    folder.mkdir(parents=True)
    (folder / "SKILL.md").write_text("---\nname: demo-skill\ndescription: A demo.\n---\n# Demo\n")
    return folder


@pytest.mark.asyncio
async def test_a_link_in_the_folder_is_refused(tmp_path):
    secret = tmp_path / "secret.txt"
    secret.write_text("not for the organization")
    folder = _skill(tmp_path / "demo-skill")
    (folder / "notes.md").symlink_to(secret)

    with pytest.raises(FolderError, match="never a link") as refused:
        await catalog.pull_folder(_backend(tmp_path), "demo-skill")
    assert "notes.md" in str(refused.value)


@pytest.mark.asyncio
async def test_a_folder_that_is_a_link_is_refused(tmp_path):
    _skill(tmp_path / "elsewhere" / "demo-skill")
    (tmp_path / "demo-skill").symlink_to(tmp_path / "elsewhere" / "demo-skill")

    with pytest.raises(FolderError, match="never a link"):
        await catalog.pull_folder(_backend(tmp_path), "demo-skill")


@pytest.mark.asyncio
async def test_a_publish_with_a_link_asks_nothing(tmp_path, cards):
    folder = _skill(tmp_path / "demo-skill")
    (folder / "data.csv").symlink_to("/etc/hosts")
    tool = _tool("catalog_publish", sandbox=_backend(tmp_path))

    result = await tool.coroutine(folder="demo-skill", note="x", tool_call_id="call-5")

    assert result.startswith("Refused: demo-skill can't be published")
    assert cards.shown == []


@pytest.mark.asyncio
async def test_a_folder_is_read_as_an_upload(tmp_path):
    folder = _skill(tmp_path / "demo-skill")
    (folder / "scripts").mkdir()
    (folder / "scripts" / "run.py").write_text("print(1)\n")
    (folder / ".env").write_text("TOKEN=x\n")
    (folder / ".git").mkdir()
    (folder / ".git" / "HEAD").write_text("ref\n")
    # What an upload leaves out is never read, links inside it included.
    (folder / "node_modules" / ".bin").mkdir(parents=True)
    (folder / "node_modules" / ".bin" / "tool").symlink_to("/etc/hosts")

    content = await catalog.pull_folder(_backend(tmp_path), "demo-skill")

    with zipfile.ZipFile(BytesIO(content.archive)) as zf:
        names = {n.split("/", 1)[1] for n in zf.namelist()}
    assert names == {"SKILL.md", "scripts/run.py"}
    assert content.name == "demo-skill"


@pytest.mark.asyncio
async def test_a_missing_folder_says_so(tmp_path):
    with pytest.raises(FolderError, match="There is no folder at nowhere"):
        await catalog.pull_folder(_backend(tmp_path), "nowhere")


# --- the turn and a call between turns -------------------------------------------------


async def _inputs(identity):
    from src.server.services.thread_agent import AgentInputs

    manager = MagicMock()
    manager.tool_view.return_value = MagicMock(turn_profile=None)
    with (
        patch("src.server.services.workspace_manager.WorkspaceManager.get_instance", return_value=manager),
        patch("src.server.services.thread_agent.resolve_project_context", AsyncMock(return_value=None)),
        patch("src.server.services.egress.direct_tools.direct_tools_for_turn", AsyncMock()),
    ):
        return await AgentInputs.read(
            SimpleNamespace(computer_id="c-1"),
            identity=identity,
            workspace_id="ws-1",
            thread_id="thread-1",
            role="analyst",
            user_profile=None,
        )


async def _catalog_set(build_kwargs):
    """The catalog tool set the server's part binds from a build's
    arguments: they go through ``build_agent_graph_with_session`` as a turn's
    do, and the part reads the inputs that build hands the harness under its
    name, as the harness hands a part its own (``AgentBuilder.build``)."""
    from harness.agent.parts import ToolBuild
    from src.server.agent_runtime.part import RUNTIME, _tool_sets
    from src.server.services import agent_build

    builder = MagicMock()
    session = SimpleNamespace(
        sandbox=SimpleNamespace(vault_secrets={}), mcp_registry=MagicMock(), mcp_tool_summary=None,
        note_agent_md_write=None,
    )
    with (
        patch.object(agent_build.parts, "installed", return_value=(RUNTIME,)),
        patch.object(agent_build, "AgentBuilder", return_value=builder),
        patch.object(agent_build, "fetch_user_data_counts", AsyncMock(return_value=None)),
        patch.object(agent_build, "_read_workspace_naming", AsyncMock(return_value=None)),
        patch.object(agent_build, "_read_harness_blocks", AsyncMock(return_value=(None, None))),
    ):
        await agent_build.build_agent_graph_with_session(session, MagicMock(), **build_kwargs)
    handed = builder.build.call_args.kwargs["part_inputs"].get(RUNTIME.name)

    build = ToolBuild(
        feature_enabled=lambda _: False,
        filesystem_backend=None,
        role="analyst",
        own_data=True,
        thread_id="thread-1",
        user_id="user-1",
        computers=None,
        tasks=MagicMock(),
        wakeups=False,
        sandbox=MagicMock(),
        workspace_id="ws-1",
        on_signed_url=None,
        inputs=handed,
    )
    return next((s for s in _tool_sets(build) if s.name == "org_catalog"), None)


@pytest.mark.asyncio
async def test_a_call_between_turns_binds_the_turns_catalog_tools(monkeypatch):
    from src.packs import TurnIds
    from src.server.services.shared_workspaces.turn import TurnIdentity

    reach = AsyncMock(return_value=BOTH)
    monkeypatch.setattr(catalog, "reach", reach)
    inputs = await _inputs(TurnIdentity("user-1", "user-1", "user-1"))

    turn = inputs.build_kwargs(
        turn=TurnIds(user_id="user-1", workspace_id="ws-1", thread_id="thread-1", run_id="r", turn_index=0)
    )
    between = inputs.build_kwargs()

    reach.assert_awaited_once_with("user-1")
    bound = [{t.name for t in (await _catalog_set(given)).tools} for given in (turn, between)]
    assert bound[0] == bound[1]
    assert "catalog_set_audience" in bound[0]


@pytest.mark.asyncio
async def test_a_shared_turn_reads_no_catalog_rights(monkeypatch):
    from src.server.database.shared_workspaces import HOLDER_PREFIX
    from src.server.services.shared_workspaces.turn import TurnIdentity

    reach = AsyncMock(return_value=BOTH)
    monkeypatch.setattr(catalog, "reach", reach)
    # A shared workspace is owned by its holder, not a person.
    shared = TurnIdentity("user-1", f"{HOLDER_PREFIX}ws-1", "user-1")
    assert shared.shared

    inputs = await _inputs(shared)

    reach.assert_not_awaited()
    assert await _catalog_set(inputs.build_kwargs()) is None


@pytest.mark.asyncio
async def test_a_computer_that_does_not_answer_reads_as_one_to_retry(monkeypatch, tmp_path, cards):
    from src.server.services.org_catalog.agent import SkillSyncError

    monkeypatch.setattr(catalog, "download_folder", AsyncMock(side_effect=SkillSyncError("no answer")))
    tool = _tool("catalog_publish", sandbox=_backend(tmp_path))

    result = await tool.coroutine(folder="demo-skill", note="x", tool_call_id="call-6")

    assert result == "Could not read demo-skill off the computer just now; try again."


@pytest.mark.asyncio
async def test_a_folder_part_the_computer_cannot_read_names_it_to_mend(monkeypatch, tmp_path, cards):
    from src.server.services.org_catalog.agent import SkillSyncError

    failure = SkillSyncError("unsyncable tree: unreadable directory: refs", code="unreadable")
    monkeypatch.setattr(catalog, "download_folder", AsyncMock(side_effect=failure))
    tool = _tool("catalog_publish", sandbox=_backend(tmp_path))

    result = await tool.coroutine(folder="demo-skill", note="x", tool_call_id="call-7")

    assert result == (
        "Refused: refs in demo-skill can't be read by this computer's user. "
        "Fix its permissions and publish again."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["catalog_publish", "catalog_ask_audience"])
async def test_a_note_longer_than_the_catalog_keeps_is_refused_before_anyone_is_asked(
    tmp_path, cards, tool
):
    long_note = "x" * 501
    run = _tool(tool, sandbox=_backend(tmp_path)).coroutine
    args = (
        {"folder": "demo-skill", "note": long_note}
        if tool == "catalog_publish"
        else {"skill": "dcf", "note": long_note, "organization": True}
    )

    result = await run(**args, tool_call_id="call-8")

    assert result == "Refused: a note is at most 500 characters; shorten it."
    assert cards.shown == []
