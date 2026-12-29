"""What a bot keeps for itself: who may add to it, through the file tools and
the file mount alike, what an older bot brings from Home, and what the
settings page's edits do to it.

The rule held here is that a turn saves only what its own person may teach: a
teammate's call to a person's bot saves nothing of the owner's, and a shared
bot learns its job from its editors.
"""

from __future__ import annotations

import time
from posixpath import normpath
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from langchain_core.messages import HumanMessage
from langgraph.store.memory import InMemoryStore

from harness.agent import parts
from harness.agent.backends import workspace_memory_namespace
from harness.agent.backends.results import RouteRefused
from harness.agent.backends.rewrite_guards import StaleRewriteError
from harness.agent.bot_memory import (
    NOT_THE_BOT,
    OUTSIDE,
    BotMemory,
    bot_memory_namespace,
    file_refusal,
    folder_name,
)
from harness.agent.filesystem_routes import (
    SUBAGENT_MEMORY_REFUSAL,
    build_filesystem_backend,
    for_subagent,
    refusing,
    resolve_identity_gates,
    subagent_refusals,
)
from harness.agent.middleware.runtime_context.baseline import BaselineContextMiddleware
from harness.agent.prompts import (
    get_loader,
    guidance_template_vars,
    release,
    workspace_path_vars,
)
from harness.core.paths import SandboxLayout
from harness.core.sandbox.livefs_mount import CallContext
from src.server import runtime
from src.server.services.bots import memory
from src.server.services.livefs.routes import LivefsError
from src.server.services.livefs.tokens import LivefsIdentity
from src.server.services.livefs.tree import LivefsTree, _PathOnlySandbox

OWNER, HOME = "ana", "home-ws"
ATLAS = "4994ebdb-e6d5-4746-b2be-65340a76da7a"
QUILL = "d352f964-9e6f-4f38-8d32-29e7658e884a"
ROOT = "/home/workspace"
FOLDER = f"{ROOT}/.agents/bots/{folder_name(ATLAS)}"


@pytest.fixture
def store(monkeypatch) -> InMemoryStore:
    store = InMemoryStore()
    monkeypatch.setattr(runtime, "store", store)
    monkeypatch.setattr(memory.bots_db, "set_owed_from_home", AsyncMock())
    monkeypatch.setattr(memory.bots_db, "owed_from_home", AsyncMock(return_value="all"))
    monkeypatch.setattr("src.server.database.bots.bot_ids", AsyncMock(return_value=[ATLAS, QUILL]))
    return store


def _put(store, namespace, **files: str) -> None:
    for key, content in files.items():
        store.put(namespace, key.replace("__", "/") + ".md", {"content": content, "modified_at": "t1"})


def _kept(store, bot_id: str = ATLAS) -> dict[str, str]:
    return {i.key: i.value["content"] for i in store.search(bot_memory_namespace(bot_id))}


# --- who may teach it


def _turn(*, shared: bool, chat: object | None = "a group chat"):
    return SimpleNamespace(bot=SimpleNamespace(memory=BotMemory(ATLAS, shared=shared)), chat=chat)


@pytest.mark.asyncio
async def test_the_owner_teaches_their_bot():
    assert await memory.refusals(_turn(shared=False), sender=OWNER, teammate=None) is None


@pytest.mark.asyncio
async def test_a_teammates_call_closes_all_the_owner_keeps():
    refused = await memory.refusals(_turn(shared=False), sender=OWNER, teammate="ben")
    assert set(refused) == {"user", "workspace", "bot", "open_work", "agent_md"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("edits", "closed"),
    [
        (AsyncMock(return_value=True), None),
        (AsyncMock(return_value=False), {"bot"}),
        (AsyncMock(side_effect=RuntimeError("unread")), {"bot"}),
    ],
    ids=["editor", "member", "rights-unread"],
)
async def test_only_its_editors_teach_a_shared_bot_and_members_still_teach_the_workspace(
    monkeypatch, edits, closed
):
    viewer = SimpleNamespace(may_edit=edits)
    monkeypatch.setattr("src.server.services.bots.shared_rights.audience_of", AsyncMock(return_value=viewer))
    monkeypatch.setattr("src.server.database.shared_bots.get_workspace_bot", AsyncMock(return_value={}))
    refused = await memory.refusals(_turn(shared=True), sender="cara", teammate=None)
    assert (set(refused) if refused else None) == closed
    # All the workspace reads its open work, so nobody's private chat goes in.
    private = await memory.refusals(
        _turn(shared=True, chat=None), sender="cara", teammate=None
    )
    assert set(private) == (closed or set()) | {"open_work"}


# --- the file tools


def _files(store, bot: BotMemory, refused=None):
    gates = resolve_identity_gates(
        store=store, user_id=OWNER, own_data=True, workspace_id=HOME, disable_subagents=True
    )
    sandbox = _PathOnlySandbox(ROOT)
    sandbox.workspace_dir = f"{ROOT}/Home"
    files, sources = build_filesystem_backend(
        backend=sandbox, gates=gates, store=store, user_id=OWNER, workspace_id=HOME,
        layout=SandboxLayout.for_root(ROOT).for_workspace("Home"), bot=bot,
    )
    return refusing(files, bot.refusals(refused)), sources


@pytest.mark.parametrize("in_home", [True, False])
def test_every_bot_is_shown_its_index_and_open_work_and_homes_only_to_the_chief(store, in_home):
    _, sources = _files(store, BotMemory(ATLAS, in_home=in_home))
    shown = {tier: s.display_path for tier, s in sources.memory.items()}
    assert shown["bot"] == f"{FOLDER}/memory/memory.md"
    assert shown["open_work"] == f"{FOLDER}/open_work.md"
    assert ("workspace" in shown, sources.agent_md) == (not in_home, not in_home)


@pytest.mark.asyncio
async def test_a_bot_with_its_own_memory_is_sent_there_from_homes(store):
    """Its conversation from before still names Home's files as its own."""
    files, _ = _files(store, BotMemory(ATLAS, in_home=True))
    with pytest.raises(RouteRefused, match=folder_name(ATLAS)):
        await files.awrite_text(f"{ROOT}/Home/.agents/memory/a.md", "x")
    assert await files.awrite_text(f"{FOLDER}/memory/a.md", "x")
    assert _kept(store) == {"memory/a.md": "x"}


@pytest.mark.asyncio
async def test_each_of_a_bots_files_is_refused_for_its_own_reason_and_a_stray_one_always(store):
    files, _ = _files(store, BotMemory(ATLAS), {"open_work": "private chat"})
    assert await files.awrite_text(f"{FOLDER}/memory/a.md", "x")
    with pytest.raises(RouteRefused, match="private chat"):
        await files.awrite_text(f"{FOLDER}/open_work.md", "x")
    for stray in ("agent.md", "OPEN_WORK.md", "Memory/a.md"):
        with pytest.raises(RouteRefused, match="holds only"):
            await files.awrite_text(f"{FOLDER}/{stray}", "x")
    assert _kept(store) == {"memory/a.md": "x"}


@pytest.mark.parametrize(
    ("path", "caller", "refused"),
    [
        ("agent.md", None, True),
        (".agents/memory/a.md", None, True),
        ("../Macro/agent.md", None, False),
        ("../Macro/.agents/memory/a.md", None, False),
        ("../Macro/agent.md", "ben", True),
        ("../Macro/AGENT.md", "ben", True),
        ("../Macro/.agents/memory/a.md", "ben", True),
        ("../.agents/user/memory/a.md", "ben", True),
        ("../Macro/notes/agent.md", "ben", False),
        ("../../../tmp/agent.md", "ben", False),
    ],
)
@pytest.mark.asyncio
async def test_what_a_bot_in_home_may_not_write_on_the_whole_computer(path, caller, refused):
    """Its owner sends it to any project's files but Home's, which are the
    Chief of Staff's; a teammate sends it to none."""
    given = await memory.refusals(_turn(shared=False), sender=OWNER, teammate=caller)
    said = _said(path, BotMemory(ATLAS, in_home=True).refusals(given))
    assert (said is not None) == refused


def _said(path: str, refusals) -> str | None:
    return file_refusal(
        normpath(f"{ROOT}/Home/{path}"), refusals, workspace_dir=f"{ROOT}/Home", computer_root=ROOT
    )


@pytest.mark.parametrize(
    "path",
    [
        ".agents/memory/a.md", "../Macro/.agents/memory/a.md", "../.agents/user/memory/a.md",
        f"{FOLDER}/memory/a.md".replace(ROOT, ".."), f"{FOLDER}/open_work.md".replace(ROOT, ".."),
    ],
)
def test_a_subagent_saves_no_memory_and_edits_the_agent_md_its_parent_may(path):
    assert _said(path, subagent_refusals(None)) == SUBAGENT_MEMORY_REFUSAL
    assert _said("agent.md", subagent_refusals(None)) is None
    assert _said("agent.md", subagent_refusals({"agent_md": "no"})) == "no"


@pytest.mark.asyncio
async def test_what_a_subagent_reads_its_parent_has_not_seen(store):
    """Else the parent's rewrite from its older copy would undo a line another
    conversation saved, on the strength of the subagent's Read."""
    _put(store, bot_memory_namespace(ATLAS), open_work="- another conversation's", memory__memory="- theirs")
    files, _ = _files(store, BotMemory(ATLAS))
    theirs = for_subagent(files, None)
    for name in ("open_work.md", "memory/memory.md"):
        assert await theirs.aread_range(f"{FOLDER}/{name}")
        with pytest.raises(RouteRefused, match="Nothing was written"):
            await files.awrite_text(f"{FOLDER}/{name}", "- mine")
    with pytest.raises(RouteRefused, match="parent agent's"):
        await theirs.awrite_text(f"{FOLDER}/open_work.md", "x")


@pytest.mark.asyncio
async def test_a_rewrite_of_open_work_starts_from_the_file_as_it_stands(store):
    """Two of a bot's conversations hold the same list. One moves a task; the
    other's rewrite would put it back, though it drops no line."""
    path, was = f"{FOLDER}/open_work.md", "## Working on\n- Report\n\n## Waiting on\n"
    (one, _), (other, _) = (_files(store, BotMemory(ATLAS)) for _ in range(2))
    assert await one.awrite_text(path, was)
    assert await other.aread_range(path) == was
    moved = "## Working on\n\n## Waiting on\n- Report\n"
    assert await one.awrite_text(path, moved)
    with pytest.raises(StaleRewriteError, match="(?s)Nothing was written.*## Waiting on\n- Report"):
        await other.awrite_text(path, f"{was}- CPI\n")
    assert _kept(store)["open_work.md"] == moved
    # The refusal showed it, so what it writes next is its choice.
    assert await other.awrite_text(path, f"{moved}- CPI\n")
    assert (await other.aedit_text(path, "- CPI", "- PPI"))["success"]
    assert await other.awrite_text(path, moved)
    store.delete(BotMemory(ATLAS).namespace, "open_work.md")
    with pytest.raises(StaleRewriteError, match="empty now"):
        await other.awrite_text(path, moved)


@pytest.mark.asyncio
async def test_the_open_work_a_turn_opened_with_is_rewritten_without_a_read(store):
    path, bot = f"{FOLDER}/open_work.md", BotMemory(ATLAS)
    _put(store, bot.namespace, open_work="- Report")
    turns = []
    for _ in range(2):
        files, sources = _files(store, bot)
        sources.memory["open_work"].shown("- Report")
        turns.append(files)
    one, other = turns
    assert (await one.aedit_text(path, "Report", "Report, sent"))["success"]
    assert await one.awrite_text(path, "- CPI")
    # The other turn opened with the same list, which is no longer the file.
    with pytest.raises(StaleRewriteError):
        await other.awrite_text(path, "- Report\n- PPI")


@pytest.mark.asyncio
@pytest.mark.parametrize(("added", "seen"), [(3, True), (100, False)], ids=["shown", "cut-short"])
async def test_a_change_the_turn_was_not_shown_whole_is_read_before_a_rewrite(store, added, seen):
    """The row for a long change shows its start alone, and a rewrite made
    from that would drop the rest."""
    path, bot = f"{FOLDER}/open_work.md", BotMemory(ATLAS)
    _put(store, bot.namespace, open_work="- Report")
    state: dict = {"messages": [HumanMessage("hi")]}
    for text in ("- Report", "- Report\n" + "\n".join(f"- {n}" for n in range(added))):
        _put(store, bot.namespace, open_work=text)
        files, sources = _files(store, bot)
        opened = BaselineContextMiddleware(session=None, guidance="lean", sources=sources)
        state |= await opened.abefore_agent(state)
    # A subagent's context reads the same sources, and is not the turn's.
    theirs = BaselineContextMiddleware(session=None, guidance="lean", sources=sources, subagent=True)
    await theirs.abefore_agent({"messages": [HumanMessage("hi")]})
    if seen:
        assert await files.awrite_text(path, "- mine")
        return
    with pytest.raises(StaleRewriteError):
        await files.awrite_text(path, "- mine")


@pytest.mark.asyncio
async def test_a_cleared_list_read_empty_is_written_and_one_never_read_is_not(store):
    path, bot = f"{FOLDER}/open_work.md", BotMemory(ATLAS)
    _put(store, bot.namespace, open_work="- Report\n- CPI")
    (reader, _), (editor, _) = (_files(store, bot) for _ in range(2))
    await reader.aread_range(path)
    assert (await editor.aedit_text(path, "Report", "Report, sent"))["success"]
    _put(store, bot.namespace, open_work="")
    assert await reader.aread_range(path) == ""
    assert await reader.awrite_text(path, "- new")
    _put(store, bot.namespace, open_work="")
    # Its edit showed it no list: what it writes would bring back a cleared one.
    with pytest.raises(StaleRewriteError):
        await editor.awrite_text(path, "- Report, sent\n- CPI")


def test_a_conversation_from_before_rebuilds_its_prompt_once():
    before = release.configuration()
    with parts.scope(None, bot_memory=BotMemory(ATLAS, in_home=True)):
        atlas = release.configuration()
    with parts.scope(None, bot_memory=BotMemory(QUILL, in_home=True)):
        assert release.configuration() == atlas != before


# --- the file mount


def _mount(store, context: CallContext | None) -> LivefsTree:
    return LivefsTree(LivefsIdentity("computer-1", OWNER, ROOT), store, context)


async def _save(tree: LivefsTree, path: str) -> str | None:
    """What refused the save, or None once it is made."""
    try:
        await tree.write(path, b"x", if_match=None, if_none_match="*")
    except LivefsError as exc:
        return exc.message
    return None


TEAMMATE = dict.fromkeys(("user", "workspace", "bot", "open_work"), memory.TEAMMATE_REFUSAL)
_OWN = f"bots/{folder_name(ATLAS)}/memory/a.md"
_OPEN_WORK = f"bots/{folder_name(ATLAS)}/open_work.md"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("context", "path", "refused"),
    [
        (CallContext(bot_id=ATLAS, agent="main"), _OWN, None),
        (CallContext(bot_id=ATLAS, memory_refusals=TEAMMATE), _OWN, memory.TEAMMATE_REFUSAL),
        (CallContext(bot_id=ATLAS, memory_refusals=TEAMMATE), "user/memory/a.md", memory.TEAMMATE_REFUSAL),
        (CallContext(bot_id=ATLAS, memory_refusals=TEAMMATE), _OPEN_WORK, memory.TEAMMATE_REFUSAL),
        (CallContext(bot_id=ATLAS), f"bots/{folder_name(ATLAS)}/agent.md", OUTSIDE),
        (CallContext(bot_id=QUILL), _OWN, NOT_THE_BOT),
        (CallContext(bot_id=ATLAS, agent="general-purpose"), _OWN, SUBAGENT_MEMORY_REFUSAL),
        (CallContext(agent="general-purpose"), "user/memory/a.md", SUBAGENT_MEMORY_REFUSAL),
        (CallContext(), _OWN, NOT_THE_BOT),
        (None, _OWN, NOT_THE_BOT),
    ],
    ids=["itself", "teammate", "teammate-user-tier", "teammate-open-work", "stray-file", "another-bot", "its-subagent", "subagent-user-tier", "no-bot", "unfiled"],
)
async def test_the_mount_saves_to_a_bot_only_from_its_own_turn(store, context, path, refused):
    assert await _save(_mount(store, context), path) == refused
    assert _kept(store) == ({} if refused else {"memory/a.md": "x"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("teammate", "refused"), [(False, {HOME}), (True, {HOME, "macro-ws"})], ids=["owner", "teammate"]
)
async def test_the_mount_tells_homes_memory_from_another_workspaces(store, monkeypatch, teammate, refused):
    """A bot in Home keeps nothing in Home's memory, and may in a project's
    where its owner sends it."""
    async def placed(workspace_id):
        name = {HOME: "Home", "macro-ws": "Macro"}[workspace_id]
        return {"workspace_id": workspace_id, "user_id": OWNER, "computer_id": "computer-1", "dir_name": name}

    monkeypatch.setattr("src.server.services.livefs.tree.workspace_db.get_workspace_placement", placed)
    said = BotMemory(ATLAS, in_home=True).refusals(TEAMMATE if teammate else None)
    tree = _mount(store, CallContext(workspace_id=HOME, bot_id=ATLAS, memory_refusals=said))
    for workspace_id in (HOME, "macro-ws"):
        path = f"workspaces/{workspace_id}/memory/a.md"
        assert (await _save(tree, path) is not None) == (workspace_id in refused)
        if workspace_id in refused:
            with pytest.raises(LivefsError, match="Not saved"):
                await tree.delete(path)
            with pytest.raises(LivefsError, match="Not saved"):
                await tree.rename("user/memory/b.md", path)


@pytest.mark.asyncio
async def test_the_mount_lists_each_bots_folder_before_it_has_saved_anything(store):
    tree = _mount(store, None)
    assert [e["name"] for e in (await tree.list("bots")).entries] == sorted(
        [folder_name(ATLAS), folder_name(QUILL)]
    )
    own = await tree.list(f"bots/{folder_name(ATLAS)}")
    assert [e["name"] for e in own.entries] == ["memory"]
    empty = await tree.list(f"bots/{folder_name(ATLAS)}/memory")
    # A listing is asked with no word of whose call it is; a save is.
    assert (empty.entries, empty.writable) == ([], True)
    with pytest.raises(LivefsError):
        await tree.list("bots/00000000")


# --- what a bot from before brings from Home


@pytest.mark.asyncio
async def test_a_bot_from_before_starts_with_homes_and_loses_nothing_of_its_own(store):
    _put(store, workspace_memory_namespace(OWNER, HOME), memory="home index", a="home a")
    _put(store, bot_memory_namespace(ATLAS), memory__a="its own")
    sandbox = SimpleNamespace(aread_file_text=AsyncMock(return_value="home agent.md"))
    await memory.copy_from_home(
        SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME,
        project=SimpleNamespace(dir_name="Home"),
    )
    sandbox.aread_file_text.assert_awaited_once_with("Home/agent.md")
    assert _kept(store) == {
        "memory/memory.md": "home index", "memory/a.md": "its own", "open_work.md": "home agent.md",
    }
    assert [c.args[1] for c in memory.bots_db.set_owed_from_home.await_args_list] == ["open_work", None]


@pytest.mark.asyncio
async def test_a_home_memory_kept_as_lines_is_copied_and_shown_whole(store):
    home = workspace_memory_namespace(OWNER, HOME)
    store.put(home, "memory.md", {"content": ["- [A](a.md)", "- [B](b.md)"]})
    store.put(home, "a.md", {"content": ["one", "two"]})
    sandbox = SimpleNamespace(aread_file_text=AsyncMock(return_value=None))
    await memory.copy_from_home(
        SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None
    )
    shown = {f.key: f.content for f in (await memory.read(ATLAS)).files}
    assert shown == {"memory/memory.md": "- [A](a.md)\n- [B](b.md)", "memory/a.md": "one\ntwo"}


@pytest.mark.asyncio
async def test_a_home_nobody_wrote_in_gives_no_open_work(store):
    from src.server.services.computer_manager._types import _OLDER_SEEDED_AGENT_MD

    sandbox = SimpleNamespace(aread_file_text=AsyncMock(return_value=_OLDER_SEEDED_AGENT_MD))
    await memory.copy_from_home(
        SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None
    )
    assert _kept(store) == {}


@pytest.mark.asyncio
async def test_what_the_bot_saved_before_the_copy_is_in_is_added_to(store):
    """Home's disk fails to read once: the memory is in at once, and the open
    work comes after what the bot wrote meanwhile."""
    home = workspace_memory_namespace(OWNER, HOME)
    _put(store, home, memory="- [A](a.md)\n- [B](b.md)\n", a="home a", b="home b")
    _put(store, bot_memory_namespace(ATLAS), memory__memory="- [B](b.md)\n- [New](new.md)", memory__b="its own")
    sandbox = SimpleNamespace(aread_file_text=AsyncMock(side_effect=OSError("away")))

    async def copy():
        await memory.copy_from_home(
            SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None
        )

    await copy()
    lessons = {
        "memory/memory.md": "- [B](b.md)\n- [New](new.md)\n- [A](a.md)\n",
        "memory/a.md": "home a", "memory/b.md": "its own",
    }
    assert _kept(store) == lessons
    memory.bots_db.set_owed_from_home.assert_awaited_once_with(ATLAS, "open_work")

    memory.bots_db.owed_from_home.return_value = "open_work"
    _put(store, bot_memory_namespace(ATLAS), open_work="## Working on")
    sandbox.aread_file_text.side_effect = None
    sandbox.aread_file_text.return_value = "home agent.md"
    await copy()
    assert _kept(store) == {**lessons, "open_work.md": "## Working on\nhome agent.md"}


@pytest.mark.asyncio
async def test_a_copy_stopped_partway_leaves_no_lesson_unlisted(store, monkeypatch):
    _put(store, workspace_memory_namespace(OWNER, HOME), memory="- [A](a.md)\n- [B](b.md)\n", a="a", b="b")
    _put(store, bot_memory_namespace(ATLAS), memory__memory="- [New](new.md)")
    put, puts = memory.store_files.aput, []

    async def stops_once(*args):
        puts.append(args[2])
        if len(puts) == 3:
            raise OSError("store away")
        await put(*args)

    monkeypatch.setattr(memory.store_files, "aput", stops_once)
    sandbox = SimpleNamespace(aread_file_text=AsyncMock(return_value=None))
    for _ in range(2):
        await memory.copy_from_home(
            SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None
        )
    assert _kept(store) == {
        "memory/memory.md": "- [New](new.md)\n- [A](a.md)\n- [B](b.md)\n",
        "memory/a.md": "a", "memory/b.md": "b",
    }


@pytest.mark.asyncio
async def test_a_turn_on_homes_stand_in_copies_the_memory_and_stays_owed_the_rest(store):
    _put(store, workspace_memory_namespace(OWNER, HOME), memory="home index")
    sandbox = SimpleNamespace(aread_file_text=AsyncMock(return_value="the stand-in's"))
    await memory.copy_from_home(
        SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None, away=True
    )
    assert _kept(store) == {"memory/memory.md": "home index"}
    memory.bots_db.set_owed_from_home.assert_awaited_once_with(ATLAS, "open_work")

    # Deleted before Home is back: it stays deleted, and the rest comes.
    store.delete(bot_memory_namespace(ATLAS), "memory/memory.md")
    memory.bots_db.owed_from_home.return_value = "open_work"
    sandbox.aread_file_text.return_value = "home agent.md"
    await memory.copy_from_home(
        SimpleNamespace(sandbox=sandbox), ATLAS, owner_id=OWNER, home_id=HOME, project=None
    )
    assert _kept(store) == {"open_work.md": "home agent.md"}


@pytest.mark.asyncio
async def test_a_bot_cleared_while_home_is_read_stays_empty(store):
    _put(store, workspace_memory_namespace(OWNER, HOME), memory="home index")

    async def cleared_meanwhile(_path):
        await memory.clear(ATLAS)
        memory.bots_db.owed_from_home.return_value = None
        return "home agent.md"

    await memory.copy_from_home(
        SimpleNamespace(sandbox=SimpleNamespace(aread_file_text=cleared_meanwhile)),
        ATLAS, owner_id=OWNER, home_id=HOME, project=None,
    )
    assert _kept(store) == {}


# --- the settings page


@pytest.mark.asyncio
async def test_an_edit_over_a_newer_save_is_refused(store):
    _put(store, bot_memory_namespace(ATLAS), memory__a="now")
    with pytest.raises(HTTPException) as refused:
        await memory.write(ATLAS, "memory/a.md", "mine", "t0")
    assert (refused.value.status_code, refused.value.detail["type"]) == (409, "memory_changed")
    assert (await memory.write(ATLAS, "memory/a.md", "mine", "t1")).content == "mine"


@pytest.mark.asyncio
async def test_deleting_a_lesson_drops_its_line_and_saving_it_again_adds_one(store):
    _put(
        store, bot_memory_namespace(ATLAS),
        memory__memory="- [A](a.md) — one\n- [AB](ab.md) — two\n", memory__a="a", memory__ab="b",
    )
    await memory.delete(ATLAS, "memory/a.md")
    assert _kept(store)["memory/memory.md"] == "- [AB](ab.md) — two\n"
    await memory.write(ATLAS, "memory/a.md", "---\nname: Lesson A\ndescription: why\n---\nx", None)
    assert _kept(store)["memory/memory.md"] == "- [AB](ab.md) — two\n- [Lesson A](a.md) — why\n"


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["other/x.md", "../x.md", "memory/", "agent.md"])
async def test_only_a_file_the_bot_keeps_is_written(store, key):
    with pytest.raises(HTTPException) as refused:
        await memory.write(ATLAS, key, "x", None)
    assert refused.value.status_code == 400


@pytest.mark.asyncio
async def test_clearing_empties_that_bot_alone_and_brings_nothing_more_from_home(store):
    _put(store, bot_memory_namespace(ATLAS), open_work="n", memory__a="a")
    _put(store, bot_memory_namespace(QUILL), memory__a="kept")
    await memory.clear(ATLAS)
    assert (_kept(store), _kept(store, QUILL)) == ({}, {"memory/a.md": "kept"})
    memory.bots_db.set_owed_from_home.assert_awaited_once_with(ATLAS, None)


def test_a_bot_with_its_own_open_work_is_told_homes_files_are_not_its():
    base = {
        **guidance_template_vars("lean"), **workspace_path_vars(None, root=ROOT),
        "role": "chief_of_staff", "memory_enabled": True, "files_mounted": True,
    }
    home = get_loader().render("system.md.j2", **base)
    own = get_loader().render(
        "system.md.j2", **base, bot_memory=True, **BotMemory(ATLAS, in_home=True).prompt_vars()
    )
    assert "Home's long-term memory, yours alone" in home
    assert "Home's long-term memory" not in own and "| Workspace |" not in own
    assert folder_name(ATLAS) not in own  # bots share a prefix


def test_a_files_title_is_read_in_one_pass_and_stays_on_its_line():
    assert memory._FIELD.findall("name:\ndescription: b") == [("name", ""), ("description", " b")]
    started = time.perf_counter()
    memory._FIELD.findall(f"name: x{' ' * 200_000}y")
    assert time.perf_counter() - started < 1
