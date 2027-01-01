"""The knowledge base's routes: a computer's token waits for the user's OK in
the app to publish or unpublish (``cli_approval``), asked only once nothing
would refuse it; a person's session is never held; a computer's token
unpublishes by POST; a new entry's path is one name; an entry is named by
its id or its path; an update with no source reads the one it was last
published from; and what a source was published as."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.dependencies import cli_approval
from src.server.dependencies.principal import Principal
from src.server.services.drive import knowledge
from src.server.services.drive.service import DriveError
from tests.unit.server.services.drive.test_knowledge import KB_ALPHA, USER, _member

COMPUTER = Principal(USER, "computer", scopes=("drive:read", "drive:write"), computer_id="c-1")
SESSION = Principal(USER, "session")
ROOT = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
THREAD_ID = "77777777-7777-4777-8777-777777777777"
SOURCE_ENTRY = "99999999-9999-4999-8999-999999999999"
SOURCE = replace(KB_ALPHA, space_id="eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee", folder="personal",
                 kind="personal", purpose="files", user_id=USER, org_id=None, team_id=None)
AT = datetime(2026, 12, 1, tzinfo=timezone.utc)
#: An entry's newest publish as ``publications`` reads it (``_ENTRY``'s columns).
ROW = {
    "publication_id": "p-3", "root_entry_id": ROOT, "title": "Playbook", "summary": "",
    "note": None, "seq": 3, "publisher_id": USER, "first_publisher_id": USER,
    "source_kind": "drive", "source_space_id": SOURCE.space_id, "source_entry_id": "src-1",
    "source_path": "notes/playbook.md", "source_thread_id": None, "produced": {},
    "published_at": AT, "first_published_at": AT, "space_id": KB_ALPHA.space_id,
    "org_id": "o1", "path": "playbook.md", "kind": "file", "memo": False,
}
THREAD = {"title": "Q3 review", "metadata": {}}
URL = "/api/v1/knowledge/kb-team-alpha"


@pytest.fixture
def client(monkeypatch):
    from src.server.app.knowledge import router
    from src.server.dependencies.principal import get_principal
    from tests.conftest import create_test_app

    monkeypatch.setattr("src.server.services.membership.teams_door_open", lambda: False)
    monkeypatch.setattr(knowledge, "org_member", AsyncMock(return_value=_member()))
    monkeypatch.setattr(
        "src.server.services.features.flags_for_account",
        AsyncMock(return_value={"org_library": True, "drive": True}),
    )
    spaces = {
        "kb-team-alpha": KB_ALPHA, KB_ALPHA.space_id: KB_ALPHA,
        "personal": SOURCE, SOURCE.space_id: SOURCE,
    }

    async def reach(user_id, ref):
        if ref not in spaces:
            raise DriveError("not_found", "No such space")
        return spaces[ref]

    monkeypatch.setattr("src.server.services.drive.service.reach", reach)
    done = knowledge.Outcome(ROOT, ROW, True)
    calls = SimpleNamespace(
        publish=AsyncMock(return_value=done),
        unpublish=AsyncMock(return_value="trash-1"),
        asks=[],
        row=ROW,
        reached=AsyncMock(return_value=SimpleNamespace(shared=None)),
    )
    monkeypatch.setattr(knowledge, "publish", calls.publish)
    monkeypatch.setattr(knowledge, "unpublish", calls.unpublish)
    async def entry(space_id, *, root=None, path=None):
        row = calls.row
        if row is not None and (root == row["root_entry_id"] or path == row["path"]):
            return row
        return None

    async def versions(space_id, root=None, *, path=None):
        found = await entry(space_id, root=root, path=path)
        return [found] if found is not None else []

    monkeypatch.setattr(knowledge.publications, "entry", entry)
    monkeypatch.setattr(knowledge.publications, "versions", AsyncMock(side_effect=versions))
    monkeypatch.setattr(knowledge.publications, "sources_differ", AsyncMock(return_value={}))
    monkeypatch.setattr(knowledge.publications, "files_of", AsyncMock(return_value={}))
    monkeypatch.setattr(knowledge.drive, "names", AsyncMock(return_value={USER: "Me"}))
    # What the checks before the ask read: the source a file, its entry a
    # file, no new entry's name taken, a finished turn.
    calls.entries = {
        (SOURCE.space_id, "notes/playbook.md"): _at("src-1", "notes/playbook.md"),
        (KB_ALPHA.space_id, ROOT): _at(ROOT, "playbook.md"),
    }

    async def live_entry(space_id, *, path=None, entry_id=None, conn=None):
        return calls.entries.get((space_id, entry_id or path))

    monkeypatch.setattr("src.server.database.drive.reads.live_entry", live_entry)
    calls.turns = [{"status": "completed"}]
    monkeypatch.setattr(
        "src.server.database.conversation.responses.get_recent_responses_for_thread",
        AsyncMock(side_effect=lambda *_a, **_k: calls.turns),
    )
    monkeypatch.setattr("src.server.app.knowledge.thread_access", calls.reached)
    monkeypatch.setattr(
        "src.server.app.knowledge.thread_reach.shared_since",
        AsyncMock(side_effect=lambda ids: {t: None for t in ids}),
    )
    monkeypatch.setattr("src.server.app.knowledge.share_out.refuse_publish", AsyncMock())
    monkeypatch.setattr(
        "src.server.app.knowledge.get_thread_by_id", AsyncMock(return_value=THREAD)
    )

    async def gate(request, principal, build):
        if not cli_approval.held_for_approval(principal):
            return
        calls.asks.append(await build(None))
        raise HTTPException(403, {"type": "approval_pending", "approval_id": "a-1"})

    monkeypatch.setattr(cli_approval.core, "gate", gate)

    def make(principal) -> AsyncClient:
        app = create_test_app(router)
        app.dependency_overrides[get_principal] = lambda: principal
        return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

    calls.make = make
    return calls


def _at(entry_id: str, path: str, kind: str = "file") -> SimpleNamespace:
    return SimpleNamespace(entry_id=entry_id, path=path, kind=kind)


PUBLISH = {"source": {"kind": "drive", "space": "personal", "path": "notes/playbook.md"}}
FROM_THREAD = {"source": {"kind": "thread", "thread_id": THREAD_ID}}


# --- publishing ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_computers_publish_waits_for_the_users_ok_and_publishes_nothing_meanwhile(client):
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH)
    assert resp.status_code == 403 and resp.json()["detail"]["type"] == "approval_pending"
    client.publish.assert_not_awaited()
    (ask,) = client.asks
    assert ask.action == "knowledge_publish"
    assert ask.target == {"id": KB_ALPHA.space_id, "name": "Alpha", "folder": "kb-team-alpha"}
    assert ask.details["source"] == "personal/notes/playbook.md"
    assert ask.details["source_kind"] == "drive"
    assert ask.details["update_of"] is None


@pytest.mark.asyncio
async def test_a_persons_publish_is_never_held(client):
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH)
    assert resp.status_code == 200 and resp.json()["created"] is True
    assert resp.json()["entry"]["root_entry_id"] == ROOT
    assert client.asks == []
    (space, _actor, source), kwargs = client.publish.await_args
    assert (space, source) == (KB_ALPHA, knowledge.DriveSource(SOURCE, "notes/playbook.md"))
    assert (kwargs["to"], kwargs["update"]) == (None, None)


@pytest.mark.asyncio
async def test_a_picked_item_is_asked_about_and_published_where_it_is_now(client):
    picked = str(uuid4())
    # Moved since, with another file at the path it was picked at.
    moved = _at(picked, "archive/playbook.md")
    client.entries |= {
        (SOURCE.space_id, picked): moved,
        (SOURCE.space_id, "archive/playbook.md"): moved,
        (SOURCE.space_id, "notes/playbook.md"): _at("another", "notes/playbook.md"),
    }
    body = {**PUBLISH, "source": {**PUBLISH["source"], "entry_id": picked}}
    async with client.make(SESSION) as c:
        assert (await c.post(f"{URL}/publish", json=body)).status_code == 200
    assert client.publish.await_args.args[2] == knowledge.DriveSource(
        SOURCE, "archive/playbook.md", picked, picked=True
    )
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json=body)
    assert client.asks[0].details["source"] == "personal/archive/playbook.md"


@pytest.mark.asyncio
async def test_a_publish_answers_with_the_entry_it_committed_not_a_later_read(client):
    """Unpublished, or published again, between the commit and the answer:
    the answer is still the publish this request made."""

    async def publish(*_args, **_kwargs):
        client.row = None  # Unpublished as soon as it committed.
        return knowledge.Outcome(ROOT, ROW, True)

    client.publish.side_effect = publish
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH)
    assert resp.status_code == 200
    entry = resp.json()["entry"]
    assert (entry["root_entry_id"], entry["seq"], entry["path"]) == (ROOT, 3, "playbook.md")


@pytest.mark.asyncio
async def test_an_update_reads_the_entry_once_and_again_only_after_an_ok(client):
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH | {"entry": ROOT})
    assert resp.status_code == 200
    assert knowledge.publications.versions.await_count == 1
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json=PUBLISH | {"entry": ROOT})
    # The route's read is the one asked about; nothing was approved to read again.
    assert knowledge.publications.versions.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", [ROOT, "playbook.md"])
async def test_an_update_asks_with_the_entry_it_changes_named_by_id_or_path(client, entry):
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json=PUBLISH | {"entry": entry})
    (ask,) = client.asks
    assert ask.details["update_of"] == ROOT
    assert ask.details["update_title"] == "Playbook"
    assert ask.intent["acts_on"] == {
        "root": ROOT, "seq": 3, "source_space": SOURCE.space_id
    }
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH | {"entry": entry})
    assert resp.status_code == 200
    assert client.publish.await_args.kwargs["update"] == [ROW]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["dir/new.md", "a/b"])
async def test_a_nested_path_is_refused_before_anything_is_asked(client, path):
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH | {"path": path})
    assert resp.status_code == 422 and resp.json()["detail"]["type"] == "invalid"
    assert client.asks == []


@pytest.mark.asyncio
async def test_an_update_the_caller_may_not_make_is_refused_before_anything_is_asked(client):
    client.row = ROW | {"publisher_id": "someone-else", "first_publisher_id": "someone-else"}
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH | {"entry": ROOT})
    assert resp.status_code == 403 and resp.json()["detail"]["type"] == "forbidden"
    assert client.asks == []


@pytest.mark.asyncio
async def test_a_computer_publishes_no_thread_of_a_shared_workspace(client, monkeypatch):
    from src.server.dependencies.cli_approval import turns

    monkeypatch.setattr("src.server.services.membership.teams_door_open", lambda: True)
    monkeypatch.setattr(turns, "in_shared_workspace", AsyncMock(return_value=True))
    monkeypatch.setattr(turns, "reaches_shared", AsyncMock(return_value=True))
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=FROM_THREAD)
    assert resp.status_code == 403
    assert resp.json()["detail"]["message"] == "A computer's token does not reach a shared workspace"
    # Refused before anything of the thread is read.
    client.reached.assert_not_awaited()
    client.publish.assert_not_awaited()
    assert client.asks == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "entries", "turns", "status", "type_"),
    [
        # A new entry's name taken.
        (PUBLISH, {(KB_ALPHA.space_id, "playbook.md"): _at("kb-1", "playbook.md")}, None,
         409, "exists"),
        # A folder now where the entry is a file.
        (PUBLISH | {"entry": ROOT},
         {(SOURCE.space_id, "notes/playbook.md"): _at("src-1", "notes/playbook.md", "folder")},
         None, 422, "invalid"),
        # Its source moved, another file in its place.
        (PUBLISH | {"entry": ROOT},
         {(SOURCE.space_id, "notes/playbook.md"): _at("src-2", "notes/playbook.md"),
          (SOURCE.space_id, "src-1"): _at("src-1", "old/playbook.md")},
         None, 409, "source_moved"),
        # Nothing at the source's path.
        (PUBLISH | {"source": PUBLISH["source"] | {"path": "gone.md"}}, {}, None,
         404, "not_found"),
        # A thread with no finished turn.
        (FROM_THREAD, {}, [], 409, "not_ready"),
        # A thread's title taken as a new entry's name.
        (FROM_THREAD | {"title": "Q3 review"},
         {(KB_ALPHA.space_id, "Q3 review.md"): _at("kb-1", "Q3 review.md")}, None,
         409, "exists"),
        # A thread's page published over a folder.
        (FROM_THREAD | {"entry": ROOT},
         {(KB_ALPHA.space_id, ROOT): _at(ROOT, "playbook", "folder")}, None, 422, "invalid"),
    ],
    ids=[
        "exists", "other-kind", "source-moved", "no-source", "not-ready", "thread-name-taken",
        "thread-over-folder",
    ],
)
async def test_a_publish_bound_to_fail_is_refused_before_anything_is_asked(
    client, body, entries, turns, status, type_
):
    client.entries |= entries
    if turns is not None:
        client.turns = turns
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=body)
    assert resp.status_code == status and resp.json()["detail"]["type"] == type_
    assert client.asks == []
    client.publish.assert_not_awaited()


# --- an update from the stored source ------------------------------------------------


@pytest.mark.asyncio
async def test_an_update_with_no_source_follows_its_drive_source_to_where_it_is_now(client):
    client.entries |= {
        (SOURCE.space_id, "src-1"): _at("src-1", "moved/playbook.md"),
        (SOURCE.space_id, "moved/playbook.md"): _at("src-1", "moved/playbook.md"),
    }
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json={"entry": ROOT})
    (ask,) = client.asks
    assert (ask.details["source_kind"], ask.details["source"]) == (
        "drive", "personal/moved/playbook.md"
    )
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json={"entry": "playbook.md"})
    assert resp.status_code == 200
    (_space, _actor, source), kwargs = client.publish.await_args
    # The recorded entry, which the publish finds again by its id under the lock.
    assert source == knowledge.DriveSource(SOURCE, "moved/playbook.md", "src-1")
    assert kwargs["update"] == [ROW]


@pytest.mark.asyncio
async def test_an_update_with_no_source_whose_source_is_gone_reads_the_path_it_left(client):
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json={"entry": ROOT})
    assert resp.status_code == 200
    assert client.publish.await_args.args[2] == knowledge.DriveSource(
        SOURCE, "notes/playbook.md"
    )


@pytest.mark.asyncio
async def test_an_update_from_a_space_the_caller_no_longer_reaches_asks_for_a_source(client):
    client.row = ROW | {"source_space_id": "ffffffff-ffff-4fff-8fff-ffffffffffff"}
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json={"entry": ROOT})
    assert resp.status_code == 404
    assert "name the source" in resp.json()["detail"]["message"]
    client.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_update_with_no_source_republishes_its_thread(client):
    client.row = ROW | {
        "source_kind": "thread", "source_thread_id": THREAD_ID, "source_space_id": None,
        "source_entry_id": None, "source_path": None,
    }
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json={"entry": ROOT})
    (ask,) = client.asks
    assert (ask.details["source_kind"], ask.details["source"]) == ("thread", "Q3 review")
    async with client.make(SESSION) as c:
        resp = await c.post(f"{URL}/publish", json={"entry": ROOT})
    assert resp.status_code == 200
    (_space, _actor, source), kwargs = client.publish.await_args
    assert source == knowledge.ThreadSource(THREAD_ID, THREAD, {THREAD_ID: None})
    assert kwargs["update"] == [client.row]
    # The thread is reached again as the caller, as a named one is.
    assert client.reached.await_args.args == (THREAD_ID, USER)


@pytest.mark.asyncio
async def test_a_thread_publish_carries_what_its_commit_asks_again(client, monkeypatch):
    # When the fork and each thread it borrows from were shared, read before
    # its page is. The auth service's part of the caller's say as a manager
    # is not read here: the publish reads it right before its commit.
    from src.server.services.drive import thread_page

    at = datetime(2026, 12, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(thread_page, "borrowed_threads", lambda thread: ["b-1"])
    monkeypatch.setattr(
        "src.server.app.knowledge.thread_reach.shared_since",
        AsyncMock(side_effect=lambda ids: {t: at for t in ids}),
    )
    asked = AsyncMock(side_effect=AssertionError("asked before the render"))
    monkeypatch.setattr(knowledge, "inactive_managers", asked)
    monkeypatch.setattr(knowledge, "manager_say", asked)
    async with client.make(SESSION) as c:
        resp = await c.post(
            f"{URL}/publish", json={"source": {"kind": "thread", "thread_id": THREAD_ID}}
        )
    assert resp.status_code == 200
    (_space, _actor, source), _kwargs = client.publish.await_args
    assert source.shared_at == {THREAD_ID: at, "b-1": at}
    asked.assert_not_awaited()


BOT_CONVERSATION = {**THREAD, "bot_id": "b-1", "bot_role": "conversation"}


@pytest.mark.asyncio
async def test_a_bots_own_conversation_is_refused_before_anything_is_asked(client, monkeypatch):
    """Its replies are messages its page would not hold, so it is never
    published; the refusal comes before a computer's publish asks the user."""
    monkeypatch.setattr(
        "src.server.app.knowledge.get_thread_by_id", AsyncMock(return_value=BOT_CONVERSATION)
    )
    async with client.make(COMPUTER) as c:
        resp = await c.post(
            f"{URL}/publish", json={"source": {"kind": "thread", "thread_id": THREAD_ID}}
        )
    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "forbidden"
    assert client.asks == []
    client.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_what_a_bots_conversation_was_published_as_reads_without_refusing(
    client, monkeypatch
):
    """A page that opens it must not error: it was published nowhere."""
    monkeypatch.setattr(
        "src.server.app.knowledge.get_thread_by_id", AsyncMock(return_value=BOT_CONVERSATION)
    )
    monkeypatch.setattr(knowledge.drive, "spaces", AsyncMock(return_value=[KB_ALPHA]))
    monkeypatch.setattr(knowledge.publications, "published_as", AsyncMock(return_value=[]))
    async with client.make(SESSION) as c:
        resp = await c.get(f"/api/v1/knowledge/published-as?thread_id={THREAD_ID}")
    assert resp.status_code == 200 and resp.json() == {"knowledge_bases": []}


# --- unpublishing --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_computer_unpublishes_by_post_once_the_user_approves(client):
    async with client.make(COMPUTER) as c:
        held = await c.post(f"{URL}/entries/{ROOT}/unpublish")
        deleted = await c.delete(f"{URL}/entries/{ROOT}")
    assert held.status_code == 403 and held.json()["detail"]["type"] == "approval_pending"
    (ask,) = client.asks
    assert (ask.action, ask.target) == ("knowledge_unpublish", {"id": ROOT, "name": "Playbook"})
    # A DELETE from a computer's token is refused before the route runs.
    assert deleted.status_code == 403
    client.unpublish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computers_unpublish_by_path_asks_for_the_entry_the_path_names(client):
    async with client.make(COMPUTER) as c:
        held = await c.post(f"{URL}/entries/playbook.md/unpublish")
        gone = await c.post(f"{URL}/entries/gone.md/unpublish")
    assert held.status_code == 403
    (ask,) = client.asks
    assert ask.target == {"id": ROOT, "name": "Playbook"}
    assert gone.status_code == 404
    client.unpublish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computers_unpublish_of_someone_elses_entry_asks_nothing(client):
    client.row = ROW | {"publisher_id": "someone-else"}
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/entries/{ROOT}/unpublish")
    assert resp.status_code == 403 and resp.json()["detail"]["type"] == "forbidden"
    assert "unpublishes it" in resp.json()["detail"]["message"]
    assert client.asks == []


@pytest.mark.asyncio
async def test_a_person_unpublishes_by_either_route(client):
    async with client.make(SESSION) as c:
        posted = await c.post(f"{URL}/entries/{ROOT}/unpublish")
        deleted = await c.delete(f"{URL}/entries/playbook.md")
    assert posted.json() == deleted.json() == {"trash_id": "trash-1"}
    assert [call.args[1] for call in client.unpublish.await_args_list] == [[ROW], [ROW]]
    assert client.asks == []


@pytest.mark.asyncio
async def test_the_check_after_the_ok_reads_the_entry_again(client, monkeypatch):
    # A republish while the request is held moves the entry's count, so the
    # OK given for the count it had does not carry over.
    rows = AsyncMock(side_effect=[[ROW], [ROW | {"seq": 4}]])
    monkeypatch.setattr(knowledge.publications, "versions", rows)
    built = []

    async def gate(request, principal, build):
        built.extend([await build(None), await build(None)])

    monkeypatch.setattr(cli_approval.core, "gate", gate)
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/entries/{ROOT}/unpublish")
    assert [a.intent["acts_on"] for a in built] == [{"seq": 3}, {"seq": 4}]
    assert built[0].digest != built[1].digest


@pytest.mark.asyncio
@pytest.mark.parametrize("replaced", [False, True])
async def test_an_update_by_path_holds_its_ok_only_while_the_path_names_its_entry(
    client, monkeypatch, replaced
):
    # While held, the entry is unpublished and another published at its path,
    # its count the same: the OK given for the first does not carry over.
    other = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    later = ROW | {"root_entry_id": other} if replaced else ROW
    client.entries[(KB_ALPHA.space_id, other)] = _at(other, "playbook.md")
    monkeypatch.setattr(
        knowledge.publications, "versions", AsyncMock(side_effect=[[ROW], [later]])
    )
    built = []

    async def gate(request, principal, build):
        built.extend([await build(None), await build(None)])

    monkeypatch.setattr(cli_approval.core, "gate", gate)
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json=PUBLISH | {"entry": "playbook.md"})
    assert (built[0].digest != built[1].digest) is replaced


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", [False, True])
async def test_a_drive_publish_holds_its_ok_only_while_its_source_names_the_same_space(
    client, monkeypatch, moved
):
    # While held, a team's folder name comes to name another team's space: the
    # OK given for the first does not carry over to publishing from the second.
    other = replace(SOURCE, space_id="ffffffff-ffff-4fff-8fff-ffffffffffff")
    client.entries[(other.space_id, "notes/playbook.md")] = _at("src-2", "notes/playbook.md")
    named = [SOURCE]

    async def reach(user_id, ref):
        return KB_ALPHA if ref == "kb-team-alpha" else named[0]

    monkeypatch.setattr("src.server.services.drive.service.reach", reach)
    built = []

    async def gate(request, principal, build):
        built.append(await build(None))
        named[0] = other if moved else SOURCE
        built.append(await build(None))

    monkeypatch.setattr(cli_approval.core, "gate", gate)
    async with client.make(COMPUTER) as c:
        await c.post(f"{URL}/publish", json=PUBLISH)
    assert built[0].intent["acts_on"] == {"source_space": SOURCE.space_id}
    assert (built[0].digest != built[1].digest) is moved


def _approved_after(monkeypatch, meanwhile) -> None:
    """A gate the user approves, ``meanwhile`` run while the request waits."""

    async def gate(request, principal, build):
        await build(None)
        meanwhile()
        await build(None)

    monkeypatch.setattr(cli_approval.core, "gate", gate)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "send",
    [
        lambda c: c.post(f"{URL}/publish", json=PUBLISH),
        lambda c: c.post(f"{URL}/publish", json=PUBLISH | {"entry": ROOT}),
        lambda c: c.post(f"{URL}/entries/{ROOT}/unpublish"),
    ],
)
async def test_a_caller_who_left_the_team_while_held_changes_nothing(client, monkeypatch, send):
    async def reach(user_id, ref):
        if ref in ("personal", SOURCE.space_id):
            return SOURCE
        raise DriveError("not_found", "No such space")

    _approved_after(
        monkeypatch,
        lambda: monkeypatch.setattr("src.server.services.drive.service.reach", reach),
    )
    async with client.make(COMPUTER) as c:
        resp = await send(c)
    assert resp.status_code == 404
    client.publish.assert_not_awaited()
    client.unpublish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_manager_who_lost_their_say_while_held_unpublishes_nothing(client, monkeypatch):
    client.row = ROW | {"publisher_id": "someone-else"}
    managed = replace(KB_ALPHA, manager=True)

    async def reach(user_id, ref):
        return managed

    monkeypatch.setattr("src.server.services.drive.service.reach", reach)

    async def demoted(user_id, ref):
        return KB_ALPHA

    _approved_after(
        monkeypatch,
        lambda: monkeypatch.setattr("src.server.services.drive.service.reach", demoted),
    )
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/entries/{ROOT}/unpublish")
    assert resp.status_code == 403 and resp.json()["detail"]["type"] == "forbidden"
    client.unpublish.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_approved_publish_acts_on_what_the_check_after_the_ok_read(client, monkeypatch):
    renamed = replace(KB_ALPHA, name="Alpha team")
    later = ROW | {"title": "Playbook v2"}

    def meanwhile():
        async def reach(user_id, ref):
            return renamed if ref in ("kb-team-alpha", KB_ALPHA.space_id) else SOURCE

        monkeypatch.setattr("src.server.services.drive.service.reach", reach)
        client.row = later

    _approved_after(monkeypatch, meanwhile)
    async with client.make(COMPUTER) as c:
        resp = await c.post(f"{URL}/publish", json=PUBLISH | {"entry": ROOT})
    assert resp.status_code == 200
    (space, _actor, _source), kwargs = client.publish.await_args
    assert space == renamed and kwargs["update"] == [later]


# --- reading -------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_entry_reads_by_its_path_as_by_its_id(client):
    async with client.make(SESSION) as c:
        by_id = await c.get(f"{URL}/entries/{ROOT}")
        by_path = await c.get(f"{URL}/entries/playbook.md")
        gone = await c.get(f"{URL}/entries/gone.md")
    assert by_id.status_code == by_path.status_code == 200
    assert by_id.json() == by_path.json()
    assert by_path.json()["root_entry_id"] == ROOT
    assert gone.status_code == 404


@pytest.mark.asyncio
async def test_an_entry_says_it_is_a_memo_and_its_source_to_its_publisher_alone(client):
    client.row = ROW | {"memo": True}
    async with client.make(SESSION) as c:
        mine = (await c.get(f"{URL}/entries/{ROOT}")).json()
    assert mine["memo"] is True
    assert mine["source"] == {
        "kind": "drive", "space_id": SOURCE.space_id, "entry_id": "src-1",
        "path": "notes/playbook.md",
    }
    client.row = ROW | {"memo": True, "publisher_id": "someone-else"}
    async with client.make(SESSION) as c:
        theirs = (await c.get(f"{URL}/entries/{ROOT}")).json()
    assert theirs["memo"] is True and theirs["source"] is None


@pytest.mark.asyncio
async def test_a_thread_entry_names_its_thread_as_its_source(client):
    client.row = ROW | {"source_kind": "thread", "source_thread_id": THREAD_ID}
    async with client.make(SESSION) as c:
        found = (await c.get(f"{URL}/entries/{ROOT}")).json()
    assert found["source"] == {"kind": "thread", "thread_id": THREAD_ID}


@pytest.mark.asyncio
async def test_an_entrys_history_reads_by_its_path_as_by_its_id(client):
    async with client.make(SESSION) as c:
        by_id = await c.get(f"{URL}/entries/{ROOT}/history")
        by_path = await c.get(f"{URL}/entries/playbook.md/history")
        gone = await c.get(f"{URL}/entries/gone.md/history")
    assert by_id.status_code == by_path.status_code == 200
    assert by_id.json() == by_path.json()
    assert [p["seq"] for p in by_path.json()["publications"]] == [3]
    assert gone.status_code == 404


# --- what a source was published as --------------------------------------------------


@pytest.fixture
def published_as(client, monkeypatch):
    bases = AsyncMock(return_value=[KB_ALPHA])
    rows = AsyncMock(return_value=[ROW])
    monkeypatch.setattr(knowledge.drive, "spaces", bases)
    monkeypatch.setattr(knowledge.publications, "published_as", rows)
    return SimpleNamespace(bases=bases, rows=rows)


@pytest.mark.asyncio
async def test_a_drive_source_says_what_it_was_published_as(client, published_as):
    async with client.make(SESSION) as c:
        resp = await c.get(
            f"/api/v1/knowledge/published-as?space=personal&entry_id={SOURCE_ENTRY}"
        )
    assert resp.status_code == 200
    (kb,) = resp.json()["knowledge_bases"]
    assert (kb["space_id"], kb["folder"], kb["name"]) == (
        KB_ALPHA.space_id, "kb-team-alpha", "Alpha"
    )
    assert [e["root_entry_id"] for e in kb["entries"]] == [ROOT]
    published_as.bases.assert_awaited_once_with(USER, "knowledge")
    published_as.rows.assert_awaited_once_with(
        [KB_ALPHA.space_id], source_space_id=SOURCE.space_id, source_entry_id=SOURCE_ENTRY,
        thread_id=None,
    )


@pytest.mark.asyncio
async def test_a_thread_says_what_it_was_published_as_once_the_caller_reaches_it(
    client, published_as
):
    published_as.rows.return_value = []
    async with client.make(SESSION) as c:
        resp = await c.get(f"/api/v1/knowledge/published-as?thread_id={THREAD_ID}")
    # A knowledge base with nothing published from it is left out.
    assert resp.status_code == 200 and resp.json() == {"knowledge_bases": []}
    assert client.reached.await_args.args == (THREAD_ID, USER)
    published_as.rows.assert_awaited_once_with(
        [KB_ALPHA.space_id], source_space_id=None, source_entry_id=None, thread_id=THREAD_ID
    )


@pytest.mark.asyncio
async def test_a_thread_the_caller_does_not_reach_says_nothing_of_where_it_went(
    client, published_as
):
    client.reached.side_effect = HTTPException(404, "No such thread")
    async with client.make(SESSION) as c:
        resp = await c.get(f"/api/v1/knowledge/published-as?thread_id={THREAD_ID}")
    assert resp.status_code == 404
    published_as.rows.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        "",
        "space=personal",
        f"entry_id={SOURCE_ENTRY}",
        f"space=personal&entry_id={SOURCE_ENTRY}&thread_id={THREAD_ID}",
    ],
)
async def test_published_as_takes_a_drive_source_or_a_thread_and_not_both(
    client, published_as, query
):
    async with client.make(SESSION) as c:
        resp = await c.get(f"/api/v1/knowledge/published-as?{query}")
    assert resp.status_code == 422
    published_as.rows.assert_not_awaited()


@pytest.mark.asyncio
async def test_published_as_answers_not_found_while_the_knowledge_base_is_off(
    client, published_as
):
    with patch.object(knowledge, "org_member", AsyncMock(return_value=None)):
        async with client.make(SESSION) as c:
            resp = await c.get(
                f"/api/v1/knowledge/published-as?space=personal&entry_id={SOURCE_ENTRY}"
            )
    assert resp.status_code == 404
    published_as.rows.assert_not_awaited()
