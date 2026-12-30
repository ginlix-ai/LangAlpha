"""Feed-local wire vocabulary contract.

The lifecycle feed is a SEPARATE SSE surface from the chat wire: no replay, no
checkpoint home, outside the event ledger's scan roots (like the workspace
bring-up stream). Classifying its events in the chat ledger would be a category
error — but the wire shape still needs a guard, because the client switches on
these exact strings. This is that guard.

A pack's own events are an open set the base never lists, typed
``<pack>.<name>``: no base type has a dot, and only the pack builder makes one.
"""

import ast
import re
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from src.packs import Pack
from src.server.app import user_events
from src.server.contracts.notices import Notice
from src.server.ports import thread_lifecycle_feed
from src.server.services import automation_settlement, pack_feed, thread_feed
from src.server.services.runs import user_feed

_FEED_SRC = Path(thread_lifecycle_feed.__file__)
_SERVER_SRC = _FEED_SRC.parents[1]
_ENDPOINT_SRC = Path(user_events.__file__)

# SSE `event:` names the endpoint emits.
SSE_EVENTS = {"snapshot", "thread_lifecycle", "timeout"}

# Inner `type` of every payload carried by a `thread_lifecycle` frame.
LIFECYCLE_TYPES = {
    "run_started",
    "run_settled",
    "thread_title",
    "thread_pinned",
    "thread_subagents",
    "thread_tuning",
    # A summary written while the thread sat idle, which no stream carries.
    "thread_compacted",
    # The next message predicted after a turn, for its sender's composer.
    "prompt_suggestion",
    "thread_deleted",
    "thread_archived",
    "thread_unarchived",
    "automation_waiting",
    "automation_waiting_ended",
    # A turn stopped waiting for its computer without running.
    "turn_wait_ended",
    # A settle the push executor judged news, which the desktop app shows.
    "notification",
    # A running job's live progress, from its computer's follower.
    "command_progress",
    # A post in a shared workspace's thread: a member calling a bot, or its answer.
    "thread_post",
    # A post's file was put in the shared workspace's folder.
    "thread_post_file",
}


def test_endpoint_emits_exactly_the_pinned_sse_events():
    text = _ENDPOINT_SRC.read_text()
    emitted = set(re.findall(r'"?event: ([a-z_]+)', text))
    emitted |= set(
        re.findall(r'^LIFECYCLE_EVENT = "([a-z_]+)"', _FEED_SRC.read_text(), re.M)
    )
    # LIFECYCLE_EVENT is referenced by name in the f-string, not spelled out.
    assert emitted == SSE_EVENTS, emitted


def test_lifecycle_event_name_is_the_one_the_client_switches_on():
    assert thread_lifecycle_feed.LIFECYCLE_EVENT == "thread_lifecycle"


def _built_types() -> dict[str, set[str]]:
    """Every ``build_lifecycle_event`` call in the server, by file. A domain
    publishes its own events from its own module, so the scan is the whole
    server and a type that is not a literal fails here."""
    built: dict[str, set[str]] = {}
    for path in sorted(_SERVER_SRC.rglob("*.py")):
        text = path.read_text()
        if "build_lifecycle_event" not in text:
            continue
        for node in ast.walk(ast.parse(text)):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = getattr(func, "id", None) or getattr(func, "attr", None)
            if name != "build_lifecycle_event":
                continue
            kind = next((k.value for k in node.keywords if k.arg == "type"), None)
            assert isinstance(kind, ast.Constant) and isinstance(kind.value, str), (
                f"{path}:{node.lineno} builds a feed event whose type is not a literal"
            )
            built.setdefault(str(path.relative_to(_SERVER_SRC)), set()).add(kind.value)
    return built


def test_publishers_emit_exactly_the_pinned_inner_types():
    built = _built_types()
    emitted = set().union(*built.values())
    assert emitted == LIFECYCLE_TYPES, built


@pytest.mark.parametrize("type_name", sorted(LIFECYCLE_TYPES))
def test_every_pinned_type_builds_the_one_wire_shape(type_name):
    event = thread_lifecycle_feed.build_lifecycle_event(
        type=type_name, thread_id="t-1", workspace_id="ws-1"
    )
    assert set(event) == {
        "v",
        "type",
        "thread_id",
        "workspace_id",
        "run_id",
        "run_seq",
        "status",
        "interrupt_reason",
    }
    assert event["v"] == thread_lifecycle_feed.EVENT_VERSION


@pytest.mark.asyncio
@pytest.mark.parametrize("waiting", [True, False])
async def test_automation_wait_events_name_their_firing(waiting):
    with patch.object(automation_settlement, "publish_user_event", AsyncMock()) as sent:
        await automation_settlement.publish_automation_wait(
            user_id="user-1",
            thread_id="t-1",
            automation_execution_id="exec-1",
            waiting=waiting,
        )
    user_id, event = sent.await_args.args
    assert user_id == "user-1"
    assert event["type"] == (
        "automation_waiting" if waiting else "automation_waiting_ended"
    )
    assert event["automation_execution_id"] == "exec-1"
    assert set(event) == {
        "v",
        "type",
        "thread_id",
        "workspace_id",
        "run_id",
        "run_seq",
        "status",
        "interrupt_reason",
        "automation_execution_id",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False, None])
async def test_subagent_switch_event_carries_the_switch(allowed):
    with patch.object(thread_feed, "publish_user_event", AsyncMock()) as sent:
        await thread_feed.publish_thread_subagents(
            user_id="user-1", thread_id="t-1", workspace_id="ws-1", allowed=allowed
        )
    user_id, event = sent.await_args.args
    assert user_id == "user-1"
    assert event["type"] == "thread_subagents"
    # Present even as null, which tells a tab the thread follows the default.
    assert "subagents_allowed" in event
    assert event["subagents_allowed"] is allowed


def test_interrupt_reason_is_nulled_off_the_interrupted_status():
    settled = thread_lifecycle_feed.build_lifecycle_event(
        type="run_settled",
        thread_id="t-1",
        status="completed",
        interrupt_reason="user_question",
    )
    assert settled["interrupt_reason"] is None

    interrupted = thread_lifecycle_feed.build_lifecycle_event(
        type="run_settled",
        thread_id="t-1",
        status="interrupted",
        interrupt_reason="user_question",
    )
    assert interrupted["interrupt_reason"] == "user_question"


def test_the_feed_stays_out_of_the_chat_event_ledger():
    """If the feed ever lands inside a ledger scan root, its no-replay events
    would demand a replay home they can never have."""
    from tests.unit.server.services.history import test_event_ledger

    for root in test_event_ledger._SCAN_ROOTS:
        assert root not in _FEED_SRC.parents
        assert root not in _ENDPOINT_SRC.parents


@pytest.mark.asyncio
async def test_run_started_says_where_the_run_came_from():
    notice = Notice("started", "NVDA", "Checking back in…")
    with patch.object(user_feed, "publish_user_event", AsyncMock()) as sent:
        await user_feed.publish_run_started(
            user_id="user-1",
            thread_id="t-1",
            workspace_id="ws-1",
            run_id="r-1",
            run_seq=3,
            origin="wakeup",
            notification=notice,
        )
    _, event = sent.await_args.args
    assert event == {
        "v": thread_lifecycle_feed.EVENT_VERSION,
        "type": "run_started",
        "thread_id": "t-1",
        "workspace_id": "ws-1",
        "run_id": "r-1",
        "run_seq": 3,
        "status": "running",
        "interrupt_reason": None,
        "origin": "wakeup",
        "notification": {"kind": "started", "title": "NVDA", "body": "Checking back in…"},
    }


# ---------------------------------------------------------------------------
# A pack's own events: ``<pack>.<name>``, which no base type can be
# ---------------------------------------------------------------------------


def _feed_modules() -> list[tuple[Path, ast.Module]]:
    """The feed's port and every server module that imports it: the ones
    that build a payload for the feed."""
    found = []
    for path in sorted(_SERVER_SRC.rglob("*.py")):
        text = path.read_text()
        if path == _FEED_SRC or "thread_lifecycle_feed" in text:
            found.append((path, ast.parse(text)))
    return found


def _module_strings(tree: ast.Module) -> dict[str, str]:
    """A module's top-level string constants, by name."""
    found = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        else:
            continue
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            for target in targets:
                if isinstance(target, ast.Name):
                    found[target.id] = value.value
    return found


def _dict_types(tree: ast.Module):
    """Each dict literal's ``"type"`` value, with the function it sits in."""

    def walk(node: ast.AST, function: ast.FunctionDef | ast.AsyncFunctionDef | None):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values):
                if isinstance(key, ast.Constant) and key.value == "type":
                    yield value, function
        for child in ast.iter_child_nodes(node):
            yield from walk(child, function)

    yield from walk(tree, None)


def _passed_for(
    tree: ast.Module, function: ast.FunctionDef | ast.AsyncFunctionDef, name: str
) -> list[ast.expr] | None:
    """What every call in the module passes for ``function``'s parameter
    ``name``, or None when a call's argument cannot be read off it (no call,
    a default, or a spread)."""
    args = function.args
    positional = [a.arg for a in (*args.posonlyargs, *args.args)]
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (getattr(node.func, "id", None) or getattr(node.func, "attr", None))
        == function.name
    ]
    if not calls:
        return None
    passed = []
    for call in calls:
        if any(isinstance(a, ast.Starred) for a in call.args) or any(
            kw.arg is None for kw in call.keywords
        ):
            return None
        at = positional.index(name) if name in positional else None
        if at is not None and at < len(call.args):
            passed.append(call.args[at])
            continue
        given = [kw.value for kw in call.keywords if kw.arg == name]
        if not given:
            return None
        passed.append(given[0])
    return passed


def _type_values(value, function, tree, modules) -> set[str] | None:
    """The types a dict's ``"type"`` value can be: a literal, a module
    constant (its own module's or one it imports: every module's by that name,
    which can only widen what the tests hold), or a parameter of the function
    it sits in, read through what each call in the module passes. None for a
    value the scan cannot read, which only the pack builder may write."""

    def named(node) -> set[str] | None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return {node.value}
        if isinstance(node, ast.Name):
            found = {strings[node.id] for _, strings in modules if node.id in strings}
            return found or None
        return None

    found = named(value)
    if found is not None or not isinstance(value, ast.Name) or function is None:
        return found
    params = {a.arg for a in (*function.args.posonlyargs, *function.args.args)}
    params |= {a.arg for a in function.args.kwonlyargs}
    if value.id not in params:
        return None
    passed = _passed_for(tree, function, value.id)
    if passed is None:
        return None
    values: set[str] = set()
    for arg in passed:
        read = named(arg)
        if read is None:
            return None
        values |= read
    return values


def _base_raw_types() -> set[str]:
    """The types the base writes into a feed payload by hand: dict literals'
    ``"type"`` values, read as ``_type_values`` reads them, and every constant
    named as an event type."""
    modules = [(tree, _module_strings(tree)) for _, tree in _feed_modules()]
    found: set[str] = set()
    for tree, strings in modules:
        found |= {
            value
            for name, value in strings.items()
            if name.endswith("_EVENT") or name == "EVENT_TYPE"
        }
        for value, function in _dict_types(tree):
            found |= _type_values(value, function, tree, modules) or set()
    return found


def test_no_base_type_has_a_dot():
    raw = _base_raw_types()
    # The scan sees the hand-built payloads, not only the lifecycle builder's.
    assert {"thread_visibility", "vendor_terms", "cli_approval", "shared_reach"} <= raw
    dotted = sorted(t for t in LIFECYCLE_TYPES | raw if "." in t)
    assert not dotted, f"a base feed type with a dot could be a pack's: {dotted}"


def test_only_the_pack_builder_builds_a_dotted_type():
    """Every other feed payload's type is a literal, a name for one, or a
    parameter every call fills with one, so a computed type, the only way to
    make a pack's, is the pack builder's."""
    feed = _feed_modules()
    modules = [(tree, _module_strings(tree)) for _, tree in feed]
    computed = sorted(
        f"{path.relative_to(_SERVER_SRC)}:{value.lineno} in {function.name if function else None}"
        for path, tree in feed
        for value, function in _dict_types(tree)
        if _type_values(value, function, tree, modules) is None
    )
    assert computed == [
        f"{_FEED_SRC.relative_to(_SERVER_SRC)}:{_pack_builder_line()} in build_pack_event"
    ], computed


def test_a_type_passed_into_a_helper_is_read_from_each_call():
    tree = ast.parse(
        'SAVED = "saved"\n'
        "def _event(type_, x):\n    return {'type': type_, 'x': x}\n"
        "def a():\n    return _event(SAVED, 1)\n"
        "def b():\n    return _event(type_='a.b', x=2)\n"
    )
    modules = [(tree, _module_strings(tree))]
    [(value, function)] = list(_dict_types(tree))
    assert _type_values(value, function, tree, modules) == {"saved", "a.b"}

    computed = ast.parse(
        "def _event(type_):\n    return {'type': type_}\n"
        "def a(kind):\n    return _event(kind + 'x')\n"
    )
    [(value, function)] = list(_dict_types(computed))
    assert _type_values(value, function, computed, [(computed, {})]) is None


def _pack_builder_line() -> int:
    tree = ast.parse(_FEED_SRC.read_text())
    builder = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "build_pack_event"
    )
    return next(value.lineno for value, _ in _dict_types(builder))


def test_a_pack_event_is_the_packs_fields_under_its_namespaced_type():
    event = thread_lifecycle_feed.build_pack_event(
        "notes", "note_saved", {"note_id": "n-1", "name": "kept"}
    )

    assert event == {
        "v": thread_lifecycle_feed.EVENT_VERSION,
        "type": "notes.note_saved",
        "note_id": "n-1",
        "name": "kept",
    }


@pytest.mark.parametrize(
    ("pack", "name", "fields", "words"),
    [
        ("Notes", "saved", {}, "pack name"),
        ("notes.x", "saved", {}, "pack name"),
        ("notes", "note.saved", {}, "event name"),
        ("notes", "Saved", {}, "event name"),
        ("notes", "", {}, "event name"),
        ("notes", "saved", {"type": "run_settled"}, "cannot set type"),
        ("notes", "saved", {"v": 2}, "cannot set v"),
    ],
)
def test_a_malformed_pack_event_is_refused(pack, name, fields, words):
    with pytest.raises(ValueError, match=words):
        thread_lifecycle_feed.build_pack_event(pack, name, fields)


@pytest.mark.asyncio
async def test_a_running_pack_publishes_to_the_one_user(deploy):
    deploy("notes", on_disk=[Pack(name="notes")])

    with patch.object(pack_feed, "publish_user_event", AsyncMock()) as sent:
        # The publisher's own parameter names are free for the pack's fields.
        await pack_feed.publish_pack_event(
            "user-1", "notes", "note_saved", note_id="n-1", pack="kept"
        )

    sent.assert_awaited_once_with(
        "user-1",
        {
            "v": thread_lifecycle_feed.EVENT_VERSION,
            "type": "notes.note_saved",
            "note_id": "n-1",
            "pack": "kept",
        },
    )


@pytest.mark.asyncio
async def test_a_pack_that_does_not_run_publishes_nothing(deploy):
    deploy(on_disk=[Pack(name="notes")])

    with patch.object(pack_feed, "publish_user_event", AsyncMock()) as sent:
        with pytest.raises(ValueError, match="not a pack this deployment runs"):
            await pack_feed.publish_pack_event("user-1", "notes", "note_saved")

    sent.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_lost_pack_publish_is_logged_not_raised(deploy):
    deploy("notes", on_disk=[Pack(name="notes")])

    with patch.object(
        thread_lifecycle_feed,
        "publish_user_event_strict",
        AsyncMock(side_effect=ConnectionError("redis down")),
    ) as strict:
        await pack_feed.publish_pack_event("user-1", "notes", "note_saved")

    strict.assert_awaited_once()
