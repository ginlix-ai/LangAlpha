"""
Unit tests for restore_to_sandbox on the relay path.

Rows that still carry inline bytes (and every file row when blob transfer
is ``relay``) are uploaded from this process. That path:

1. Uploads every file to a staging name through a semaphore-bounded worker
   pool, so the next upload starts the instant any slot frees up.
2. Hands the staged names to one runtime op that verifies, places and
   stamps them, with directory modes applied after the last file is in.

These tests pin that behavior so regressions of the restore latency
budget are visible in CI.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.core.paths import SandboxLayout, WorkspaceLayout
from harness.core.sandbox.assets import _read_unified_manifest
from src.server.database.conversation import ThreadPrefixes
from src.server.database.workspace_file import WorkspaceSyncBusy
from src.server.database.blob_keys import RELAY_MAX_BYTES
from src.server.services.persistence import restore
from src.server.services.persistence.resolve import FileBytesUnavailable
from src.server.services.persistence.transfer import (
    DEFERRED_LEDGER,
    DEFERRED_MARKER,
)
from src.server.services.persistence.runtime_call import TransferRuntimeError

import hashlib
from tests.unit.sandbox_call_fakes import with_call_helpers

ROOT = "/workspace"
DIR_NAME = "relay-ab12"
# The folder this workspace owns on its computer. Staging names and the sync
# marker are reserved at the root of the walk, which is this folder.
LAYOUT = SandboxLayout.for_root(ROOT).for_workspace(DIR_NAME)


@pytest.fixture(autouse=True)
def restore_flag():
    """Restore records its own completeness in Postgres; unit tests have no DB."""
    with patch(
        "src.server.services.persistence.restore.set_files_restore_incomplete",
        new_callable=AsyncMock,
    ) as flag:
        yield flag


@pytest.fixture(autouse=True)
def flag_state():
    """maybe_restore reads the flag beside a marker; unit tests have no DB."""
    with patch(
        "src.server.services.persistence.restore.files_restore_incomplete",
        new=AsyncMock(return_value=False),
    ) as read:
        yield read


@pytest.fixture(autouse=True)
def owner():
    """Restore resolves the owning user once per pass; unit tests have no DB."""
    with patch(
        "src.server.services.persistence.restore.workspace_owner",
        new=AsyncMock(return_value="user-restore"),
    ):
        yield


@pytest.fixture(autouse=True)
def sync_lock():
    """Restore serializes on a Postgres advisory lock; unit tests have no DB."""

    @asynccontextmanager
    async def _lock(_workspace_id, *, conn=None):
        yield "conn"

    @asynccontextmanager
    async def _hold(_workspace_id, *, wait_s):
        yield "conn"

    with (
        patch("src.server.services.persistence.restore.workspace_sync_lock", _lock),
        patch("src.server.services.persistence.restore.hold_workspace_skill_sync", _hold),
    ):
        yield


def _place_everything(_sandbox, items, **_kw):
    """What the runtime answers when every staged file verifies."""
    out = {}
    for i in items:
        if i.get("kind") == "pack":
            out.update({m["path"]: {"status": "ok"} for m in i["members"]})
        else:
            out[i["path"]] = {"status": "ok"}
    return out


@pytest.fixture(autouse=True)
def no_runtime():
    """The placement op runs the sandbox runtime; these tests have none."""
    with patch(
        "src.server.services.persistence.restore.pull_direct",
        new=AsyncMock(side_effect=_place_everything),
    ) as pull:
        yield pull


def _file(path: str, text: str = "hello") -> dict:
    return {
        "file_path": path,
        "is_binary": False,
        "content_binary": None,
        "content_text": text,
        "content_hash": hashlib.sha256(text.encode()).hexdigest(),
        "file_size": len(text),
    }


def _mock_sandbox(manifest: dict | None = None) -> MagicMock:
    sandbox = with_call_helpers(MagicMock())
    sandbox.working_dir = ROOT
    sandbox.acreate_directories = AsyncMock(return_value=True)
    sandbox.acreate_directory = AsyncMock(return_value=True)
    sandbox.aupload_file_bytes = AsyncMock(return_value=True)
    raw = None if manifest is None else json.dumps(manifest).encode()
    # No sync marker: the folder is unrestored, as a restore finds it.
    sandbox.adownload_file_bytes = AsyncMock(
        side_effect=lambda path: raw if path is sandbox._unified_manifest_path else None
    )
    # Through the real reader: the lookup sees only what it lets through.
    sandbox._runtime_call = AsyncMock(return_value=raw)
    sandbox._read_unified_manifest = lambda: _read_unified_manifest(sandbox)
    return sandbox


def _synced(*names: str, collisions: tuple[str, ...] = ()) -> dict:
    """The manifest of an asset sync that delivered ``names`` to the tier."""
    return {
        "schema_version": 1,
        "modules": {
            "skills": {
                "version": "v",
                "files": {f"{n}/SKILL.md": "h" for n in (*names, *collisions)},
                "skills": {n: {} for n in (*names, *collisions)},
                "collisions": list(collisions),
            }
        },
    }


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_restore_never_asks_for_rows_under_the_drive(mock_get, no_runtime):
    """CR153: every server-held folder is left out, the Drive's as much as the file mount's."""
    mock_get.return_value = []
    await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)
    await restore._folder_keeps_backed_up_files("ws-1", _mock_sandbox(), LAYOUT, None)
    asked = [c.kwargs["outside"] for c in mock_get.await_args_list if "outside" in c.kwargs]
    assert len(asked) >= 2
    assert all(SandboxLayout.DRIVE_DIR in outside for outside in asked)


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_relayed_files_are_staged_then_placed_by_the_runtime(mock_get, no_runtime):
    """Nothing is uploaded to its final path. Each file goes to a scan-excluded
    staging name, and one runtime op verifies it against the manifest, moves it
    into place and stamps it, carrying the directory items so their modes land
    after the last file. A truncated upload can then never be mistaken for the
    file's next content."""
    mock_get.return_value = [
        _file("a/one.txt", "one"),
        _file("two.txt", "two"),
        {"file_path": "a", "kind": "dir", "permissions": "0555"},
    ]
    sandbox = _mock_sandbox()

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    uploads = {c.args[0]: c.args[1] for c in sandbox.aupload_file_bytes.await_args_list}
    staged = {p: b for p, b in uploads.items() if not p.endswith(".file_sync_marker")}
    assert set(staged.values()) == {b"one", b"two"}
    assert all(p.startswith(f"{LAYOUT.workspace}/.wsfiles-relay-") for p in staged)
    # No final path was ever written directly.
    assert f"{LAYOUT.workspace}/a/one.txt" not in uploads
    assert f"{LAYOUT.workspace}/two.txt" not in uploads

    structure, placement = [c.args[1] for c in no_runtime.await_args_list]
    assert [i["path"] for i in structure] == ["a"]
    assert no_runtime.await_args_list[0].kwargs == {
        "defer_dir_modes": True,
        "layout": LAYOUT,
    }
    by_path = {i["path"]: i for i in placement}
    assert set(by_path) == {"a/one.txt", "two.txt", "a"}
    one = by_path["a/one.txt"]
    staged_one = f"{LAYOUT.workspace}/{one['file']}"
    assert staged_one in staged and staged[staged_one] == b"one"
    assert one["sha256"] == hashlib.sha256(b"one").hexdigest() and one["size"] == 3
    assert by_path["a"]["kind"] == "dir" and by_path["a"]["mode"] == 0o555
    assert result == {"restored": 3, "errors": 0}


@pytest.mark.asyncio
async def test_a_relay_stamps_only_the_deferred_dirs_the_structure_op_made(no_runtime):
    """The relay places the files after the structure op made their dirs, and
    so finds every deferred dir standing. It stamps those the structure op
    reported making, after their files; one standing before it is the turn's."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [
        _file(f"{base}/mine/x.md", "x"),
        {"file_path": f"{base}/mine", "kind": "dir", "permissions": "0750"},
        {"file_path": f"{base}/theirs", "kind": "dir", "permissions": "0750"},
    ]

    def _place(sandbox, items, **kw):
        out = _place_everything(sandbox, items, **kw)
        if kw.get("defer_dir_modes"):
            out[f"{base}/mine"]["made"] = True
        return out

    no_runtime.side_effect = _place
    made: set[str] = set()

    await restore._transfer_rows(
        "ws-1", _mock_sandbox(), rows, user_id="u", layout=LAYOUT, made=made
    )

    placement = no_runtime.await_args_list[1].args[1]
    dirs = [(i["path"], i.get("made")) for i in placement if i["kind"] == "dir"]
    assert dirs == [(f"{base}/mine", True)]
    assert made == {f"{base}/mine"}


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_row_whose_file_size_disagrees_with_its_bytes_is_still_placed(
    mock_get, no_runtime
):
    """The placement check asks whether the upload arrived whole, so it has to
    describe what was sent. A row written before ``file_size`` was taken from
    the content itself can state a length its own bytes disagree with, and
    checking against the column would refuse that file on every start, which
    also leaves the manifest unable to ever prune."""
    row = _file("stale.txt", "hello")
    row["file_size"] = 999_999
    mock_get.return_value = [row]

    result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    item = no_runtime.await_args_list[0].args[1][0]
    assert item["size"] == 5
    assert item["sha256"] == hashlib.sha256(b"hello").hexdigest()
    assert result == {"restored": 1, "errors": 0}


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_bytes_that_miss_their_own_hash_are_placed_but_named(
    mock_get, no_runtime, caplog
):
    """Deriving the digest from the bytes drops the only reading the column
    could still have given, so the disagreement is logged rather than lost."""
    row = _file("drifted.txt", "hello")
    row["content_hash"] = "0" * 64
    mock_get.return_value = [row]

    with caplog.at_level(logging.WARNING):
        result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    item = no_runtime.await_args_list[0].args[1][0]
    assert item["sha256"] == hashlib.sha256(b"hello").hexdigest()
    assert "does not reproduce" in caplog.text or "do not reproduce" in caplog.text
    assert result == {"restored": 1, "errors": 0}


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_failed_directory_stamp_in_a_relay_restore_is_an_error(mock_get, no_runtime, restore_flag):
    """The structure pass creates the directory, the placement op applies its
    final mode and mtime. When that last step fails the files are back but the
    metadata is not, and a restore that clears the flag anyway lets the next
    backup record the wrong mode as the user's own."""
    mock_get.return_value = [
        _file("a/one.txt", "one"),
        _file("two.txt", "two"),
        {"file_path": "a", "kind": "dir", "permissions": "0555"},
    ]

    def _place(sandbox, items, **kw):
        out = _place_everything(sandbox, items, **kw)
        if not kw.get("defer_dir_modes"):
            out["a"] = {"status": "failed", "error": "chmod: EPERM"}
        return out

    no_runtime.side_effect = _place
    sandbox = _mock_sandbox()

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    # The structure pass already counted the directory; the failed stamp
    # adds an error rather than taking that count back.
    assert result == {"restored": 3, "errors": 1}
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]
    assert not any(
        c.args[0].endswith(".file_sync_marker") for c in sandbox.aupload_file_bytes.await_args_list
    )


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_directory_modes_are_still_applied_when_every_file_fails_to_stage(mock_get, no_runtime, restore_flag):
    """The structure pass leaves the directories open for the relay pass to
    place files under, and only the placement op closes them again. Returning
    early because no file survived staging strands them at their working modes,
    and the next backup records those as the user's own."""
    mock_get.return_value = [
        _file("a/one.txt", "one"),
        _file("two.txt", "two"),
        {"file_path": "a", "kind": "dir", "permissions": "0555"},
    ]
    sandbox = _mock_sandbox()
    sandbox.aupload_file_bytes = AsyncMock(
        side_effect=lambda path, _content: ".wsfiles-relay-" not in path
    )

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    structure, placement = [c.args[1] for c in no_runtime.await_args_list]
    assert [i["path"] for i in structure] == ["a"]
    assert no_runtime.await_args_list[0].kwargs == {
        "defer_dir_modes": True,
        "layout": LAYOUT,
    }
    # Nothing but the directory items, and the op ran all the same.
    assert [(i["path"], i["kind"], i["mode"]) for i in placement] == [("a", "dir", 0o555)]
    assert result == {"restored": 1, "errors": 2}
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_staged_file_the_runtime_rejects_is_an_error_and_keeps_the_flag(mock_get, no_runtime, restore_flag):
    mock_get.return_value = [_file("a.txt", "aaa"), _file("b.txt", "bbb")]
    no_runtime.side_effect = lambda sb, items, **kw: {
        i["path"]: {"status": "mismatch" if i["path"] == "a.txt" else "ok", "error": "got bytes=1"} for i in items
    }

    result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert result == {"restored": 1, "errors": 1}
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
@pytest.mark.parametrize("mode", ["relay", "direct"])
async def test_a_file_its_computer_can_never_be_given_is_left_out_and_ends_the_restore(
    mock_get, restore_flag, mode
):
    """Counted as failed, it would be tried again at every start, and no start
    that needs all its files would ever finish. One a computer could be given
    another time still counts."""
    rows = [_file("a.txt"), _file("big.bin"), _file("p/.git/HEAD"), _file("p/.git/objects/pack/x.pack")]
    for row in (rows[1], rows[3]):
        row["file_size"] = RELAY_MAX_BYTES + 1
    mock_get.return_value = rows
    with (
        patch("src.server.services.persistence.transfer.get_blob_transfer_mode", return_value=mode),
    ):
        result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    flags = [c.args for c in restore_flag.await_args_list]
    if mode == "relay":
        assert result == {"restored": 2, "errors": 0}
        assert flags == [("ws-1", True), ("ws-1", False)]
    else:
        assert result == {"restored": 2, "errors": 2} and flags == [("ws-1", True)]


@pytest.mark.asyncio
async def test_a_transfer_reports_which_paths_it_placed(no_runtime):
    """The deferred pass lists them in its ledger even when a sibling fails."""
    no_runtime.side_effect = lambda sb, items, **kw: {
        i["path"]: {"status": "mismatch" if i["path"] == "a.txt" else "ok"} for i in items
    }
    placed: set[str] = set()

    result = await restore._transfer_rows(
        "ws-1",
        _mock_sandbox(),
        [_file("a.txt", "aaa"), _file("b.txt", "bbb")],
        user_id="user-1",
        layout=LAYOUT,
        placed=placed,
    )

    assert result == {"restored": 1, "errors": 1}
    assert placed == {"b.txt"}


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_placement_op_that_raises_counts_every_staged_file(mock_get, no_runtime, restore_flag):
    mock_get.return_value = [_file("a.txt"), _file("b.txt")]
    no_runtime.side_effect = TransferRuntimeError("sandbox went away")

    result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert result == {"restored": 0, "errors": 2}
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_restore_isolates_per_file_failures(mock_get, restore_flag):
    """A single failed upload doesn't block the rest. 5 files, one
    raises, one returns False — healthy 3 still restore, error count
    tallied correctly, method does not raise.

    Incompleteness is recorded in Postgres and the sandbox marker is
    WITHHELD. Pruning against a sandbox that failed to restore deletes the
    manifest rows for exactly the files that never came back, losing them
    from both tiers, so the flag that prevents it has to be durable and
    visible to another worker. The marker only claims "this sandbox has
    been populated"; withholding it makes the next start retry.
    """
    mock_get.return_value = [_file(f"f_{i}.txt") for i in range(5)]
    sandbox = _mock_sandbox()

    call_count = {"n": 0}

    async def flaky_upload(_path, _content):
        call_count["n"] += 1
        if call_count["n"] == 2:
            raise RuntimeError("transient network blip")
        if call_count["n"] == 3:
            return False
        return True

    sandbox.aupload_file_bytes = AsyncMock(side_effect=flaky_upload)

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    assert result["restored"] == 3
    assert result["errors"] == 2
    # 5 file uploads and no marker — restore stays retryable next start.
    assert sandbox.aupload_file_bytes.await_count == 5
    upload_paths = [c.args[0] for c in sandbox.aupload_file_bytes.await_args_list]
    assert not any(p.endswith(".file_sync_marker") for p in upload_paths)
    # Raised up front and never cleared.
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_clean_restore_raises_the_flag_then_clears_it(mock_get, restore_flag):
    """The flag is durable before the first byte moves, not after the last one."""
    mock_get.return_value = [_file("a.txt")]
    result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert result == {"restored": 1, "errors": 0}
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True), ("ws-1", False)]


@pytest.mark.asyncio
async def test_the_notes_of_threads_that_keep_their_scratchpad_come_in_the_first_pass(
    no_runtime, restore_flag
):
    """A resumed turn reads its note by the path its summary names; one still
    waiting on the deferred pass would read as missing and be written afresh.
    The rest of the scratchpad, and an archived thread's notes, wait. A
    folder no thread names is never pruned, so its notes come back too: the
    deferred pass skips every note, and the backup would drop one left out."""
    note = WorkspaceLayout.scratchpad_subdir("abcd1234", "note", "plan.md")
    shared = WorkspaceLayout.scratchpad_subdir("shared", "note", "y.md")
    scratch = [
        _file(note, "the plan"),
        _file(shared, "kept"),
        _file(WorkspaceLayout.scratchpad_subdir("abcd1234", "tmp.csv"), "1,2"),
        _file(WorkspaceLayout.scratchpad_subdir("ef012345", "note", "x.md"), "old"),
    ]

    async def get_files(_workspace_id, *, under=None, paths=None, **_kw):
        if under is not None:
            return [r for r in scratch if r["file_path"].startswith(under + "/")]
        if paths is not None:
            return [r for r in scratch if r["file_path"] in paths]
        return [_file("a.txt")]

    archived = ThreadPrefixes(
        all=frozenset({"abcd1234", "ef012345"}), open=frozenset({"abcd1234"})
    )
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=archived),
        ),
    ):
        result = await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    placed = {i["path"]: i for c in no_runtime.await_args_list for i in c.args[1]}
    assert set(placed) == {"a.txt", note, shared}
    assert not any(item["keep_existing"] for item in placed.values())
    assert result == {"restored": 3, "errors": 0}


@pytest.fixture
def served(monkeypatch):
    """``scopes["ws-1"]`` is the workspace's own rows and ``disabled["ws-1"]``
    the inherited names it switched off, both read on the restore's lock
    connection."""
    scopes = {"ws-1": []}
    disabled = {"ws-1": set()}
    calls = []
    disable_calls = []

    async def _list(user_id, *, workspace_id=None, conn=None):
        calls.append((user_id, workspace_id, conn))
        return scopes[workspace_id]

    async def _disables(workspace_id, *, conn=None):
        disable_calls.append((workspace_id, conn))
        return disabled[workspace_id]

    monkeypatch.setattr(restore, "list_user_skills", _list)
    monkeypatch.setattr(restore, "list_workspace_skill_disables", _disables)
    return SimpleNamespace(
        scopes=scopes, disabled=disabled, calls=calls, disable_calls=disable_calls
    )


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_skills_the_shared_tier_serves_are_left_out(mock_get, no_runtime, served):
    """A backup taken while the workspace lived at the computer root carries
    the skills the shared tier served it there, and a copy restored into a
    folder outranks the shared skill for good. The backup's own ledger names
    them; a name it says nothing about is shared when the sync delivered it."""
    ledger = {
        "pdf": {"owner": "platform", "sourceType": "platform"},
        "house-style": {"owner": "user", "sourceType": "langalpha-user"},
        "mine": {"owner": "user", "sourceType": "local"},
        "docx": {"owner": "user", "sourceType": "local"},
        "synced": {
            "owner": "user",
            "sourceType": "langalpha-user",
            "sync": {"linkedSkillId": "row-1"},
        },
    }
    mock_get.return_value = [
        _file(
            ".agents/skills/skills-lock.json",
            json.dumps({"version": 1, "skills": ledger}),
        ),
        {"file_path": ".agents/skills/pdf", "kind": "dir", "permissions": "0755"},
        _file(".agents/skills/pdf/SKILL.md"),
        _file(".agents/skills/house-style/SKILL.md"),
        _file(".agents/skills/mine/SKILL.md"),
        _file(".agents/skills/docx/SKILL.md"),
        _file(".agents/skills/synced/SKILL.md"),
        _file(".agents/skills/unledgered/SKILL.md"),
        _file(".agents/skills/team-voice/SKILL.md"),
        {
            "file_path": ".agents/skills/xlsx",
            "kind": "symlink",
            "symlink_target": "../../../.agents/skills/xlsx",
        },
        _file(".agents/skills-archive/pdf/SKILL.md"),
        _file("work/notes.md"),
    ]
    sandbox = _mock_sandbox(_synced("docx", "pdf", "xlsx", "team-voice"))

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed == {
        ".agents/skills/skills-lock.json",
        ".agents/skills/mine/SKILL.md",
        ".agents/skills/docx/SKILL.md",
        ".agents/skills/synced/SKILL.md",
        ".agents/skills/unledgered/SKILL.md",
        ".agents/skills/xlsx",
        ".agents/skills-archive/pdf/SKILL.md",
        "work/notes.md",
    }
    assert result == {"restored": 8, "errors": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("unreadable", ["unfetchable", "oversized"])
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_without_a_ledger_the_delivered_names_are_left_out(
    mock_get, no_runtime, served, unreadable
):
    """A ledger the store cannot hand back, or one too large for the server to
    read whole, names no skill. Holding every skill back would wait forever on
    a lost blob, and restoring them all pins stale copies, so what the last
    sync delivered stands in for it."""
    ledger_row = _file(
        ".agents/skills/skills-lock.json",
        json.dumps({"version": 1, "skills": {"mine": {"owner": "platform"}}}),
    )
    if unreadable == "oversized":
        ledger_row["file_size"] = restore._LEDGER_MAX_BYTES + 1
    mock_get.return_value = [
        ledger_row,
        _file(".agents/skills/docx/SKILL.md"),
        _file(".agents/skills/team-voice/SKILL.md"),
        _file(".agents/skills/mine/SKILL.md"),
    ]
    real_resolve = restore.resolve_file_bytes

    async def _resolve(row, *, user_id):
        if unreadable == "unfetchable" and row is ledger_row:
            raise FileBytesUnavailable("store unreachable")
        return await real_resolve(row, user_id=user_id)

    with patch.object(restore, "resolve_file_bytes", _resolve):
        await restore.restore_to_sandbox(
            "ws-1", _mock_sandbox(_synced("docx", "team-voice")), layout=LAYOUT
        )

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed - {".agents/skills/skills-lock.json"} == {
        ".agents/skills/mine/SKILL.md"
    }
    assert served.calls == [("user-restore", "ws-1", "conn")]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_an_unledgered_name_the_sync_did_not_deliver_is_kept(
    mock_get, no_runtime, served
):
    """Only what the sync delivered stands in for a lost entry. A user-tier
    skill whose archive it could not fetch, a disabled skill or one only the
    retired Flash agent loaded, and a name a collision kept from upload never reached the tier as a
    delivery, so a copy under that name may be the only one there is."""
    mock_get.return_value = [
        _file(".agents/skills/docx/SKILL.md"),
        _file(".agents/skills/broken-archive/SKILL.md"),
        _file(".agents/skills/pdf/SKILL.md"),
        _file(".agents/skills/collided/SKILL.md"),
    ]
    sandbox = _mock_sandbox(_synced("docx", collisions=("collided",)))

    await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed == {
        ".agents/skills/broken-archive/SKILL.md",
        ".agents/skills/pdf/SKILL.md",
        ".agents/skills/collided/SKILL.md",
    }


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_an_unledgered_name_the_workspace_switched_off_is_kept(
    mock_get, no_runtime, served
):
    """The shared tier holds a skill the workspace switched off for its
    siblings, but no pass links it into this folder, so a copy under that
    name is no delivery that lost its entry, and nothing replaces it."""
    served.disabled["ws-1"] = {"docx"}
    mock_get.return_value = [
        _file(".agents/skills/docx/SKILL.md"),
        _file(".agents/skills/pdf/SKILL.md"),
    ]

    await restore.restore_to_sandbox(
        "ws-1", _mock_sandbox(_synced("docx", "pdf")), layout=LAYOUT
    )

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed == {".agents/skills/docx/SKILL.md"}
    assert served.disable_calls == [("ws-1", "conn")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "manifest",
    [
        None,
        {"schema_version": 1, "modules": ["skills"]},
        {"schema_version": 1, "modules": {"skills": ["docx"]}},
        {"schema_version": 1, "modules": {"skills": {"files": [1]}}},
        {
            "schema_version": 1,
            "modules": {
                "skills": {"files": {"docx/SKILL.md": "x"}, "collisions": [["pdf"]]}
            },
        },
        {"schema_version": 1, "modules": {"skills": {"files": ["docx/SKILL.md"]}}},
        {
            "schema_version": 1,
            "modules": {
                "skills": {"files": {"docx/SKILL.md": "x"}, "collisions": "pdf"}
            },
        },
    ],
    ids=[
        "unreadable",
        "modules-list",
        "skills-list",
        "file-not-a-path",
        "collision-list",
        "files-list",
        "collisions-string",
    ],
)
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_with_no_record_of_the_sync_unledgered_copies_are_restored(
    mock_get, no_runtime, served, manifest
):
    """A sandbox whose manifest cannot be read, or holds a shape no sync
    writes, says nothing about what it was delivered. The ledger still decides
    the names it covers; the rest are restored, since a stale copy pinned in
    the folder costs less than a lost one."""
    ledger = {"pdf": {"owner": "platform", "sourceType": "platform"}}
    mock_get.return_value = [
        _file(
            ".agents/skills/skills-lock.json",
            json.dumps({"version": 1, "skills": ledger}),
        ),
        _file(".agents/skills/pdf/SKILL.md"),
        _file(".agents/skills/docx/SKILL.md"),
    ]

    await restore.restore_to_sandbox("ws-1", _mock_sandbox(manifest), layout=LAYOUT)

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed == {
        ".agents/skills/skills-lock.json",
        ".agents/skills/docx/SKILL.md",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("ledger", ["shared entry", "unfetchable"])
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_skill_the_workspace_owns_is_never_left_out(
    mock_get, no_runtime, served, ledger
):
    """A workspace row shadowing a user-tier skill keeps its copy whatever the
    ledger says or fails to say. Left out, its linked entry would come back
    over a missing directory, which the reconcile reads as a deletion."""
    served.scopes["ws-1"] = [{"name": "team-voice"}]
    entry = {"owner": "user", "sourceType": "langalpha-user"}
    ledger_row = _file(
        ".agents/skills/skills-lock.json",
        json.dumps({"version": 1, "skills": {"team-voice": entry, "docx": entry}}),
    )
    mock_get.return_value = [
        ledger_row,
        _file(".agents/skills/team-voice/SKILL.md"),
        _file(".agents/skills/docx/SKILL.md"),
    ]
    real_resolve = restore.resolve_file_bytes

    async def _resolve(row, *, user_id):
        if ledger == "unfetchable" and row is ledger_row:
            raise FileBytesUnavailable("store unreachable")
        return await real_resolve(row, user_id=user_id)

    with patch.object(restore, "resolve_file_bytes", _resolve):
        await restore.restore_to_sandbox(
            "ws-1", _mock_sandbox(_synced("docx", "team-voice")), layout=LAYOUT
        )

    placed = {i["path"] for c in no_runtime.await_args_list for i in c.args[1]}
    assert placed - {".agents/skills/skills-lock.json"} == {
        ".agents/skills/team-voice/SKILL.md"
    }


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.pull_direct", new_callable=AsyncMock)
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_transfer_that_raises_leaves_the_workspace_flagged(
    mock_get, mock_pull, restore_flag
):
    """The workspace manager swallows a TransferRuntimeError from a restore
    as a warning. If the flag were written after the transfers, the sandbox would
    be left a partial mirror with nothing recording it, and the next sync would
    prune the manifest rows for every file that never arrived."""
    mock_get.return_value = [{"file_path": "d", "kind": "dir", "permissions": "0755"}]
    mock_pull.side_effect = TransferRuntimeError("sandbox went away")

    with pytest.raises(TransferRuntimeError):
        await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
async def test_a_lock_wait_that_times_out_still_flags_the_workspace(restore_flag):
    """The lock wait is the one step before the flag is raised. Both restore
    paths end ``WorkspaceSyncBusy`` in a warning, so without the flag the sandbox
    starts as an empty mirror of a full manifest and the next sync prunes it."""

    @asynccontextmanager
    async def _busy(_workspace_id, *, conn=None):
        raise WorkspaceSyncBusy("held")
        yield  # pragma: no cover

    with patch("src.server.services.persistence.restore.workspace_sync_lock", _busy):
        with pytest.raises(WorkspaceSyncBusy):
            await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_maybe_restore_counts_structural_rows_as_files_to_restore(mock_get):
    """A workspace of directories and symlinks is not an empty one. Reading it as
    empty writes the marker and clears the flag, and the next backup then prunes
    the structural rows the sandbox was never given."""
    mock_get.return_value = [{"file_path": "d", "kind": "dir", "permissions": "0755"}]
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=None)  # no sync marker

    with patch.object(
        restore, "restore_to_sandbox", new_callable=AsyncMock
    ) as restore_fn:
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    restore_fn.assert_awaited_once_with(
        "ws-1", sandbox, expected_sandbox_id=sandbox.sandbox_id, layout=LAYOUT
    )
    assert mock_get.await_args.kwargs["all_kinds"] is True


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_restore_caps_concurrency_at_semaphore_size(mock_get):
    """Worker pool semaphore caps concurrent uploads at 16. With 40
    files each taking a tick, peak in-flight must never exceed 16."""
    mock_get.return_value = [_file(f"f_{i}.txt") for i in range(40)]
    sandbox = _mock_sandbox()

    inflight = 0
    peak = 0

    async def tracking_upload(_path, _content):
        nonlocal inflight, peak
        inflight += 1
        peak = max(peak, inflight)
        await asyncio.sleep(0.002)
        inflight -= 1
        return True

    sandbox.aupload_file_bytes = AsyncMock(side_effect=tracking_upload)

    await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    assert peak <= 16, f"Concurrency cap breached: peak={peak}"
    # Sanity: parallelism actually happened (not forced to 1).
    assert peak > 1, f"Expected parallel uploads but peak={peak}"


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_restore_empty_file_list_is_noop(mock_get, restore_flag):
    """Zero files → no transfer, no errors, the marker, and nothing left flagged.

    The marker matters when every row is deferred: without it each start
    would find no marker and run this restore again."""
    mock_get.return_value = []
    sandbox = _mock_sandbox()

    result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    assert result == {"restored": 0, "errors": 0}
    sandbox.acreate_directories.assert_not_awaited()
    assert [c.args[0] for c in sandbox.aupload_file_bytes.await_args_list] == [
        restore._sync_marker_path(LAYOUT)
    ]
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True), ("ws-1", False)]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_manifest_read_that_raises_leaves_the_workspace_flagged(
    mock_get, restore_flag
):
    """The window the flag has to cover starts at the manifest read, not at the
    first transfer: a sandbox that was recreated is empty either way."""
    mock_get.side_effect = RuntimeError("db blip")

    with pytest.raises(RuntimeError):
        await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", True)]


@pytest.mark.asyncio
async def test_the_flag_is_raised_before_the_lock_is_requested(restore_flag):
    """A worker whose wait times out must not flag a restore another worker
    completed meanwhile. The holder clears the flag as its last write before
    releasing the lock, so a flag written before the wait began is always the
    older of the two; one written after the timeout could be the newer."""
    order: list[str] = []
    restore_flag.side_effect = lambda *a, **k: order.append(f"flag={a[1]}") or True

    @asynccontextmanager
    async def _busy(_workspace_id, *, conn=None):
        order.append("lock")
        raise WorkspaceSyncBusy("held")
        yield  # pragma: no cover

    with patch("src.server.services.persistence.restore.workspace_sync_lock", _busy):
        with pytest.raises(WorkspaceSyncBusy):
            await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert order == ["flag=True", "lock"]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_clean_restore_clears_the_flag_after_the_marker(mock_get, restore_flag):
    """The clear is the holder's last write: see the test above."""
    mock_get.return_value = [_file("a.txt", "a")]
    order: list[str] = []
    restore_flag.side_effect = lambda *a, **k: order.append(f"flag={a[1]}") or True
    sandbox = _mock_sandbox()

    async def upload(path, _data):
        if path.endswith(".file_sync_marker"):
            order.append("marker")
        return True

    sandbox.aupload_file_bytes = AsyncMock(side_effect=upload)

    await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    assert order == ["flag=True", "marker", "flag=False"]


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_restore_queued_behind_one_that_finished_lays_nothing(mock_get, restore_flag):
    """Acquisitions that each found the marker missing queue on the lock; once
    the first has laid the folder, the next must not lay it all again. Prod
    2026-12-07: a second pass re-laid 1,225 files over a slow tunnel."""
    order: list[str] = []
    restore_flag.side_effect = lambda *a, **k: order.append(f"flag={a[1]}") or True
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    with patch.object(restore, "_transfer_rows", new_callable=AsyncMock) as transfer:
        result = await restore.restore_to_sandbox("ws-1", sandbox, layout=LAYOUT)

    transfer.assert_not_awaited()
    mock_get.assert_not_awaited()
    assert result == {"restored": 0, "errors": 0}
    # Its own raise is cleared, as a completed restore clears it.
    assert order == ["flag=True", "flag=False"]


@pytest.mark.asyncio
async def test_a_flag_left_standing_beside_a_marker_is_cleared(restore_flag, flag_state):
    """A restore writes the marker and then clears the flag; a process that dies
    between the two leaves a populated sandbox whose every later backup would
    withhold pruning. The marker is written only after a zero-error restore, so
    the flag beside it is stale."""
    flag_state.return_value = True
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    restore_fn.assert_not_awaited()
    assert [c.args for c in restore_flag.await_args_list] == [("ws-1", False)]


@pytest.mark.asyncio
async def test_a_marker_with_no_flag_writes_nothing(restore_flag):
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    restore_fn.assert_not_awaited()
    restore_flag.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_flag_write_that_fails_aborts_before_the_lock(restore_flag):
    """Without the guard an empty sandbox reads as an emptied workspace. The
    caller has to abort provisioning, so the failure must not look like any
    other restore error, which the callers swallow."""
    restore_flag.side_effect = RuntimeError("db away")
    requested = []

    @asynccontextmanager
    async def _lock(_workspace_id, *, conn=None):
        requested.append(True)
        yield "conn"

    with patch("src.server.services.persistence.restore.workspace_sync_lock", _lock):
        with pytest.raises(restore.RestoreGuardUnavailable):
            await restore.restore_to_sandbox("ws-1", _mock_sandbox(), layout=LAYOUT)

    assert requested == []


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_the_raise_and_the_clear_each_name_their_sandbox(mock_get, restore_flag):
    """A restore runs on a provisional sandbox before the identity CAS. The
    raise names the sandbox the CAS expects to replace; the clear lands only
    while the row names this sandbox, so a clean restore that then loses the
    race cannot vouch for the winner."""
    mock_get.return_value = [_file("a.txt")]
    sandbox = _mock_sandbox()
    sandbox.sandbox_id = "sb-provisional"

    await restore.restore_to_sandbox(
        "ws-1", sandbox, expected_sandbox_id="sb-previous", layout=LAYOUT
    )

    raised, cleared = restore_flag.await_args_list
    assert raised.args == ("ws-1", True)
    assert raised.kwargs["sandbox_id"] == "sb-previous"
    assert cleared.args == ("ws-1", False)
    assert cleared.kwargs["sandbox_id"] == "sb-provisional"


@pytest.mark.asyncio
async def test_a_raise_that_lands_nowhere_aborts_as_identity_lost(restore_flag):
    """Another provisioner bound the workspace while this one was still
    building; a restore now would fill a sandbox the CAS is about to discard,
    and its flag would stand on the winner's row with nothing left to clear it."""
    restore_flag.return_value = False
    requested = []

    @asynccontextmanager
    async def _lock(_workspace_id, *, conn=None):
        requested.append(True)
        yield "conn"

    with patch("src.server.services.persistence.restore.workspace_sync_lock", _lock):
        with pytest.raises(restore.RestoreIdentityLost):
            await restore.restore_to_sandbox(
                "ws-1",
                _mock_sandbox(),
                expected_sandbox_id="sb-previous",
                layout=LAYOUT,
            )

    assert requested == []
    assert issubclass(restore.RestoreIdentityLost, restore.RestoreGuardUnavailable)


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_reconcile_on_a_bound_sandbox_expects_the_row_to_name_it(mock_get, restore_flag):
    mock_get.return_value = [_file("a.txt")]
    sandbox = _mock_sandbox()
    sandbox.sandbox_id = "sb-bound"
    sandbox.adownload_file_bytes = AsyncMock(return_value=None)

    await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    raised = restore_flag.await_args_list[0]
    assert raised.args == ("ws-1", True)
    assert raised.kwargs["sandbox_id"] == "sb-bound"


@pytest.mark.asyncio
async def test_a_stale_flag_beside_a_marker_is_cleared_for_that_sandbox(restore_flag, flag_state):
    flag_state.return_value = True
    sandbox = _mock_sandbox()
    sandbox.sandbox_id = "sb-bound"
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    assert restore_flag.await_args.kwargs["sandbox_id"] == "sb-bound"


@pytest.mark.asyncio
async def test_a_failed_clear_beside_the_marker_is_retried(restore_flag, flag_state):
    """The reconcile after the bind is the last one a warm session gets; a
    single transient failure there must not leave pruning withheld until the
    sandbox is recreated, when the restore would bring deleted files back."""
    flag_state.return_value = True
    restore_flag.side_effect = [RuntimeError("db away"), True]
    sandbox = _mock_sandbox()
    sandbox.sandbox_id = "sb-bound"
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    with patch("src.server.services.persistence.restore._FLAG_CLEAR_BACKOFF_S", 0):
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    assert restore_flag.await_count == 2
    assert all(c.args == ("ws-1", False) for c in restore_flag.await_args_list)


@pytest.mark.asyncio
async def test_a_clear_that_keeps_failing_is_logged_as_an_error(restore_flag, flag_state, caplog):
    flag_state.return_value = True
    restore_flag.side_effect = RuntimeError("db away")
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=b"2026")

    with patch("src.server.services.persistence.restore._FLAG_CLEAR_BACKOFF_S", 0):
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)

    assert restore_flag.await_count == restore._FLAG_CLEAR_ATTEMPTS
    assert any(
        r.levelname == "ERROR" and "completeness flag" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_maybe_restore_lets_a_missing_guard_reach_the_caller(mock_get, restore_flag):
    """On the lazy-start and reconnect paths this is the only restore; the
    generic handler must not turn the guard's absence into a warning."""
    mock_get.return_value = [_file("a.txt")]
    restore_flag.side_effect = RuntimeError("db away")
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=None)

    with pytest.raises(restore.RestoreGuardUnavailable):
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_maybe_restore_treats_an_unreadable_manifest_as_a_missing_guard(mock_get, restore_flag):
    """A manifest read that fails leaves the flag unraised and the sandbox
    empty, so it has to unwind provisioning the same way a failed raise does."""
    mock_get.side_effect = RuntimeError("db away")
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=None)

    with pytest.raises(restore.RestoreGuardUnavailable):
        await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT)
    restore_flag.assert_not_awaited()


@pytest.fixture
def offer():
    """The workspace row's restore offer: none standing, a backup to restore
    whose files are gone from the folder, and recording one lands."""
    with (
        patch.object(restore, "files_restore_offered", AsyncMock(return_value=False)) as offered,
        patch.object(restore, "offer_files_restore", AsyncMock(return_value=True)) as record,
        patch.object(restore, "settle_files_restore_offer", AsyncMock(return_value=True)) as settle,
        patch.object(restore, "workspace_has_backup", AsyncMock(return_value=True)) as backup,
        patch.object(
            restore, "_folder_keeps_backed_up_files", AsyncMock(return_value=False)
        ) as kept,
    ):
        yield SimpleNamespace(
            offered=offered, record=record, settle=settle, backup=backup, kept=kept
        )


def _owners_folder(*present: str) -> MagicMock:
    """A folder on a machine its owner brought, holding ``present`` and
    keeping what is written to it."""
    sandbox = _mock_sandbox()
    sandbox.recreatable = False
    held = {path: b"2026" for path in present}

    async def upload(path, data):
        held[path] = data
        return True

    sandbox.adownload_file_bytes = AsyncMock(side_effect=lambda path: held.get(path))
    sandbox.aupload_file_bytes = AsyncMock(side_effect=upload)
    return sandbox


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_folder_gone_from_an_owners_machine_is_offered_not_restored(
    mock_get, offer, restore_flag
):
    """The owner may have removed the folder on purpose, and laying the backup
    there unasked would bring back what they removed. Neither the flag nor the
    marker is written: either would read as a restore under way or done."""
    mock_get.return_value = [_file("a.txt")]
    sandbox = _owners_folder()

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore(
            "ws-1", sandbox, layout=LAYOUT, ask_first=True
        ) is False

    offer.record.assert_awaited_once_with("ws-1", conn="conn")
    restore_fn.assert_not_awaited()
    restore_flag.assert_not_awaited()
    sandbox.aupload_file_bytes.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_standing_offer_waits_without_reading_the_backup(offer):
    """Every acquisition and every backup runs this check while the owner has
    not chosen."""
    offer.offered.return_value = True

    assert await restore.maybe_restore(
        "ws-1", _owners_folder(), layout=LAYOUT, ask_first=True
    ) is False

    offer.backup.assert_not_awaited()
    offer.record.assert_not_awaited()


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_restore_already_owed_runs_without_asking(mock_get, offer, flag_state):
    """A move landing, a rollback or the owner's own choice owes the folder its
    files, which is not the owner's to decline again."""
    flag_state.return_value = True
    mock_get.return_value = [_file("a.txt")]

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore(
            "ws-1", _owners_folder(), layout=LAYOUT, ask_first=True
        ) is True

    restore_fn.assert_awaited_once()
    offer.offered.assert_not_awaited()
    offer.record.assert_not_awaited()


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_an_offer_refused_by_a_restore_owed_since_restores(mock_get, offer, flag_state):
    """The offer write refuses beside the flag, which a move may raise between
    the flag's read and that write; the restore it owes then runs here."""
    offer.record.return_value = False
    flag_state.side_effect = [False, True, True]
    mock_get.return_value = [_file("a.txt")]

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore(
            "ws-1", _owners_folder(), layout=LAYOUT, ask_first=True
        ) is True

    restore_fn.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_folder_its_owner_put_back_ends_the_offer(offer):
    """The marker came back with the folder, so the choice the offer waited on
    is made, and the backup it was holding may run again."""
    offer.offered.return_value = True
    sandbox = _owners_folder(restore._sync_marker_path(LAYOUT))

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore(
            "ws-1", sandbox, layout=LAYOUT, ask_first=True
        ) is True

    offer.settle.assert_awaited_once_with("ws-1", restore=False, conn="conn")
    restore_fn.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_folder_that_lost_only_its_marker_is_marked_not_offered(offer):
    """A ``git clean`` or a stray delete takes the dotfile alone, and the
    folder still holding its files is the owner's to mirror, not to be told it
    is missing."""
    offer.kept.return_value = True
    sandbox = _owners_folder()

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore(
            "ws-1", sandbox, layout=LAYOUT, ask_first=True
        ) is True

    offer.record.assert_not_awaited()
    restore_fn.assert_not_awaited()
    assert [c.args[0] for c in sandbox.aupload_file_bytes.await_args_list] == [
        restore._sync_marker_path(LAYOUT)
    ]


@pytest.mark.asyncio
async def test_a_folder_in_place_opens_without_the_sync_lock(offer):
    """A post-turn backup holds the lock for its whole pass, and an open with
    nothing to decide would wait out that pass."""

    @asynccontextmanager
    async def lock(_workspace_id, *, conn=None):
        raise AssertionError("took the sync lock")
        yield

    sandbox = _owners_folder(restore._sync_marker_path(LAYOUT))
    with patch.object(restore, "workspace_sync_lock", lock):
        assert await restore.maybe_restore(
            "ws-1", sandbox, layout=LAYOUT, ask_first=True
        ) is True

    offer.record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("present", "answer"), [(("notes/b.txt",), True), ((), False)], ids=["kept", "gone"]
)
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_the_probe_looks_for_backed_up_files_in_the_folder(
    mock_get, tmp_path, present, answer
):
    """Through the shell, as the machine runs it, with names a shell would split."""
    import subprocess

    layout = SandboxLayout.for_root(str(tmp_path)).for_workspace("My Workspace")
    for path in present:
        (tmp_path / "My Workspace" / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / "My Workspace" / path).write_text("b")
    mock_get.return_value = [_file("a b.txt"), _file("notes/b.txt")]

    class _Shell:
        async def exec(self, script):
            ran = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
            return SimpleNamespace(stdout=ran.stdout, exit_code=ran.returncode)

    sandbox = SimpleNamespace(runtime=_Shell())
    assert await restore._folder_keeps_backed_up_files("ws-1", sandbox, layout, "conn") is answer


@pytest.mark.asyncio
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_an_empty_backup_is_marked_rather_than_offered(mock_get, offer):
    """Nothing to restore is nothing to ask about, and without the marker every
    open, and every backup, would find the folder missing again."""
    offer.backup.return_value = False
    sandbox = _owners_folder()

    assert await restore.maybe_restore(
        "ws-1", sandbox, layout=LAYOUT, ask_first=True
    ) is True

    offer.record.assert_not_awaited()
    mock_get.assert_not_awaited()
    assert [c.args[0] for c in sandbox.aupload_file_bytes.await_args_list] == [
        restore._sync_marker_path(LAYOUT)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", [None, b"2026"], ids=["gone", "present"])
@patch("src.server.services.persistence.restore.get_files_for_workspace", new_callable=AsyncMock)
async def test_a_machine_the_server_rebuilds_never_reads_the_offer(mock_get, offer, marker):
    """Its folders are laid again from the backup whenever it is rebuilt, so no
    owner is asked and the offer is no part of that path."""
    mock_get.return_value = [_file("a.txt")]
    sandbox = _mock_sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=marker)

    with patch.object(restore, "restore_to_sandbox", new_callable=AsyncMock) as restore_fn:
        assert await restore.maybe_restore("ws-1", sandbox, layout=LAYOUT) is True

    assert restore_fn.await_count == (1 if marker is None else 0)
    offer.offered.assert_not_awaited()
    offer.record.assert_not_awaited()
    offer.settle.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_offer_is_written_under_the_lock_a_choice_takes(offer):
    """A backup that found the folder gone and a choice settling the offer
    serialize on the sync lock, so no offer lands beside a choice it undoes."""
    events: list[str] = []

    @asynccontextmanager
    async def lock(_workspace_id, *, conn=None):
        events.append("lock")
        yield "conn"
        events.append("unlock")

    offer.record.side_effect = lambda *_a, **_k: events.append("offer") or True
    with patch.object(restore, "workspace_sync_lock", lock):
        assert await restore.maybe_restore(
            "ws-1", _owners_folder(), layout=LAYOUT, ask_first=True
        ) is False

    assert events == ["lock", "offer", "unlock"]


@pytest.mark.asyncio
async def test_keeping_the_folder_marks_it_current_before_the_offer_ends(offer):
    """Both markers, the deferred pass's first: with either one missing once
    the offer is gone, a pass lays backed-up files into the folder the owner
    chose to keep as it is, and a sync marker alone would read to the next
    backup as the folder put back with the offer still standing."""
    offer.offered.return_value = True
    order: list[str] = []

    @asynccontextmanager
    async def lock(_workspace_id, *, conn=None):
        order.append("lock")
        yield "conn"
        order.append("unlock")

    sandbox = _mock_sandbox()
    sandbox.aupload_file_bytes = AsyncMock(
        side_effect=lambda path, _data: order.append(path) or True
    )
    offer.settle.side_effect = lambda *_a, **_k: order.append("settle") or True

    with patch.object(restore, "workspace_sync_lock", lock):
        assert await restore.settle_restore_offer(
            "ws-1", sandbox, layout=LAYOUT, restore=False
        ) is True

    assert order == [
        "lock",
        LAYOUT.join(DEFERRED_MARKER),
        restore._sync_marker_path(LAYOUT),
        "settle",
        "unlock",
    ]
    offer.settle.assert_awaited_once_with("ws-1", restore=False, conn="conn")


@pytest.mark.asyncio
async def test_a_marker_that_does_not_land_leaves_the_offer_standing(offer):
    """The choice holds only once the folder says it is current; ended before
    that, the next open finds no marker and asks again."""
    offer.offered.return_value = True
    sandbox = _mock_sandbox()
    sandbox.aupload_file_bytes = AsyncMock(return_value=False)

    with pytest.raises(RuntimeError, match="could not write"):
        await restore.settle_restore_offer("ws-1", sandbox, layout=LAYOUT, restore=False)

    offer.settle.assert_not_awaited()


@pytest.mark.asyncio
async def test_restoring_clears_the_markers_before_owing_the_files(offer):
    """A keep cut short, or the owner, may have left a marker, beside which the
    attach would take the folder as current and clear the flag the restore
    needs. Removed first, the attach lays every file now owed."""
    offer.offered.return_value = True
    order: list[str] = []
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda cmd: order.append(cmd) or MagicMock(exit_code=0)
    )
    offer.settle.side_effect = lambda *_a, **_k: order.append("settle") or True

    assert await restore.settle_restore_offer(
        "ws-1", sandbox, layout=LAYOUT, restore=True
    ) is True

    removal, settle = order
    assert removal.startswith("rm -f ")
    assert LAYOUT.join(DEFERRED_MARKER) in removal
    assert restore._sync_marker_path(LAYOUT) in removal
    assert settle == "settle"
    offer.settle.assert_awaited_once_with("ws-1", restore=True, conn="conn")
    sandbox.aupload_file_bytes.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("choice", [True, False], ids=["restore", "keep"])
async def test_a_second_answer_finds_the_offer_settled(offer, choice):
    """Two tabs answering at once: the one that takes the lock second sees no
    offer, and touches neither the folder nor the row."""
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock()

    assert await restore.settle_restore_offer(
        "ws-1", sandbox, layout=LAYOUT, restore=choice
    ) is False

    sandbox.aupload_file_bytes.assert_not_awaited()
    sandbox.runtime.exec.assert_not_awaited()
    offer.settle.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_deferred_batch_lays_nothing_while_the_folder_waits():
    """The bring-up's second pass, or a reconnect's, would otherwise lay the
    evicted results into a folder its owner has not chosen to restore."""
    base = f"{WorkspaceLayout.LARGE_TOOL_RESULTS_DIR}/abcd1234"
    rows = [_file(f"{base}/a.txt", "aaaaa")]
    sandbox = _owners_folder()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        return [r for r in rows if r["file_path"].startswith(under + "/")]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock()
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch.object(restore, "folder_waits_on_owner", AsyncMock(return_value=True)) as waits,
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    waits.assert_awaited_once_with("ws-1", sandbox, layout=LAYOUT, conn="conn")
    transfer.assert_not_awaited()
    assert result["done"] is False
    assert LAYOUT.join(DEFERRED_MARKER) not in [
        c.args[0] for c in sandbox.aupload_file_bytes.await_args_list
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("waits", [True, False], ids=["waits", "settled"])
async def test_a_deferred_pass_with_nothing_to_lay_asks_before_its_marker(waits):
    """No batch asks for a workspace with nothing evicted, and the marker
    alone would lay again a folder its owner took away; a restart queues
    this pass for every workspace on the machine."""
    sandbox = _owners_folder()

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    with (
        patch.object(restore, "get_files_for_workspace", AsyncMock(return_value=[])),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(
            restore, "folder_waits_on_owner", AsyncMock(return_value=waits)
        ) as asked,
    ):
        result = await restore.restore_deferred(
            "ws-1",
            sandbox,
            layout=LAYOUT,
            kept=_kept(set()),
            inventory=restore.parse_deferred(_listed()),
        )

    asked.assert_awaited_once_with("ws-1", sandbox, layout=LAYOUT, conn="conn")
    assert result["done"] is not waits
    assert (
        LAYOUT.join(DEFERRED_MARKER)
        in [c.args[0] for c in sandbox.aupload_file_bytes.await_args_list]
    ) is not waits


def _kept(prefixes: set[str]) -> ThreadPrefixes:
    return ThreadPrefixes(all=frozenset(prefixes), open=frozenset(prefixes))


def _listed(*paths: str) -> str:
    """A deferred probe's output for ``paths``, as the sandbox shell sends it."""
    return base64.b64encode("".join(f"{p}\0" for p in paths).encode()).decode() + "\n"


@pytest.mark.asyncio
async def test_a_deferred_batch_sends_only_what_is_still_missing_under_its_lock():
    """Two workers' bring-ups can restore the same folder at once, and a row
    sent twice would undo an edit or a delete made in between, so each batch
    looks again under the lock, at its own paths, before it transfers."""
    base = f"{WorkspaceLayout.LARGE_TOOL_RESULTS_DIR}/abcd1234"
    rows = [_file(f"{base}/a.txt", "aaaaa"), _file(f"{base}/b.txt", "bbbbb")]
    probes = iter(["", _listed(LAYOUT.join(base, "a.txt"))])
    commands = []

    def probe(cmd):
        commands.append(cmd)
        return MagicMock(stdout=next(probes), exit_code=0)

    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(side_effect=probe)
    fetched = []

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        fetched.append(paths)
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock(return_value={"restored": 1, "errors": 0})
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert fetched == [[f"{base}/b.txt"]]
    assert result == {"restored": 1, "errors": 0, "skipped": 1, "done": True}
    recheck = commands[1]
    assert "-maxdepth 0" in recheck
    assert LAYOUT.join(base, "a.txt") in recheck and LAYOUT.join(base, "b.txt") in recheck


@pytest.mark.asyncio
async def test_a_file_an_earlier_batch_placed_is_never_sent_again():
    """Another worker's pass placed it and the turn has deleted it since: the
    ledger says it came back, so its absence is the delete, kept as made."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/gone.md", "aaaaa"), _file(f"{base}/new.md", "bbbbb")]
    probes = iter(["", _listed(f"{base}/gone.md")])
    commands = []

    def probe(cmd):
        commands.append(cmd)
        return MagicMock(stdout=next(probes), exit_code=0)

    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(side_effect=probe)

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock(return_value={"restored": 1, "errors": 0})
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    (sent,) = transfer.await_args.args[2:3]
    assert [r["file_path"] for r in sent] == [f"{base}/new.md"]
    assert result["skipped"] == 1
    assert LAYOUT.join(DEFERRED_LEDGER) in commands[1]
    ledger_writes = [
        c.args for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert [body for _path, body in ledger_writes] == [f"{base}/gone.md\0{base}/new.md\0".encode()]


@pytest.mark.asyncio
async def test_a_retry_lists_only_what_the_ledger_does_not_hold():
    """A pass that did not finish runs again at every bring-up, and finds in
    place all the last one listed; listing that again each time would grow
    the ledger by a copy of itself per retry."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/old.md", "aaaaa"), _file(f"{base}/new.md", "bbbbb")]
    sandbox = _mock_sandbox()

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        return [r for r in rows if r["file_path"].startswith(under + "/")]

    inventory = restore.parse_deferred(
        _listed(f"{base}/old.md", f"{base}/new.md", restore._LEDGER_START, f"{base}/old.md")
    )
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "_transfer_rows", AsyncMock()) as transfer,
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"}), inventory=inventory
        )

    transfer.assert_not_awaited()
    assert result["skipped"] == 2 and result["done"]
    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/new.md\0".encode()]


@pytest.mark.asyncio
async def test_a_name_holding_a_newline_never_passes_for_another_path():
    """Read a line per path, a file named ``x\\n<row>`` would list ``<row>`` as
    there: the pass would skip it, write the marker, and the next backup would
    prune its only copy."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    other = f"{base}/other.md"
    crafted = f"{base}/x\n{other}"
    rows = [_file(other, "aaaaa"), _file(crafted, "bbbbb")]
    probes = iter([_listed(f"{base}/", crafted), _listed(LAYOUT.join(crafted))])
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda _cmd: MagicMock(stdout=next(probes), exit_code=0)
    )

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock(return_value={"restored": 1, "errors": 0})
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        await restore.restore_deferred("ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"}))

    (sent,) = transfer.await_args.args[2:3]
    assert [r["file_path"] for r in sent] == [other]


@pytest.mark.asyncio
async def test_a_batch_reads_the_threads_on_the_session_holding_its_lock():
    """A second pool slot taken under the lock lets concurrent passes, each
    holding one, wait on each other until the pool times them all out."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.md", "aaaaa")]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    prefixes = AsyncMock(return_value=_kept({"abcd1234"}))
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(
            restore, "_transfer_rows", AsyncMock(return_value={"restored": 1, "errors": 0})
        ),
        patch("src.server.database.conversation.get_workspace_thread_prefixes", prefixes),
    ):
        await restore.restore_deferred("ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"}))

    assert prefixes.await_args.kwargs == {"conn": "conn"}


@pytest.mark.asyncio
async def test_the_deferred_pass_never_sends_a_note():
    """The first pass brought the notes, so one the turn has deleted or
    renamed since is missing on purpose."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/note/plan.md", "aaaaa"), _file(f"{base}/tmp.csv", "bbbbb")]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock(return_value={"restored": 1, "errors": 0})
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    (sent,) = transfer.await_args.args[2:3]
    assert [r["file_path"] for r in sent] == [f"{base}/tmp.csv"]
    assert result == {"restored": 1, "errors": 0, "skipped": 0, "done": True}


@pytest.mark.asyncio
async def test_a_pass_that_does_not_finish_lists_what_it_found_in_place():
    """Without the marker, backups keep the rows and the next bring-up runs the
    pass again; a file the turn wrote and has deleted since would come back."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [
        _file(f"{base}/early.md", "aaaaa"),
        _file(f"{base}/late.md", "bbbbb"),
        _file(f"{base}/lost.md", "ccccc"),
    ]
    probes = iter(
        [_listed(f"{base}/early.md"), _listed(LAYOUT.join(base, "late.md")), _listed()]
    )
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda _cmd: MagicMock(stdout=next(probes), exit_code=0)
    )

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(
            restore, "_transfer_rows", AsyncMock(return_value={"restored": 0, "errors": 1})
        ),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert result["errors"] == 1 and not result["done"]
    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/early.md\0".encode(), f"{base}/late.md\0".encode()]


@pytest.mark.asyncio
async def test_the_dirs_the_first_batch_made_are_stamped_after_the_last(no_runtime):
    """The first batch makes every dir and later batches place files beneath
    them, each of which moves the dir's mtime off the backup's."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [
        {"file_path": f"{base}/d", "kind": "dir", "permissions": "0750"},
        _file(f"{base}/d/a.md", "a"),
        _file(f"{base}/d/b.md", "b"),
    ]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    async def transfer(_workspace_id, _sandbox, batch, *, made, **_kw):
        made.update(r["file_path"] for r in batch if r.get("kind") == "dir")
        return {"restored": len(batch), "errors": 0}

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    with (
        patch.object(restore, "DEFERRED_BATCH_ROWS", 1),
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", AsyncMock(side_effect=transfer)),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert result["done"] and not result["errors"]
    [closing] = [c.args[1] for c in no_runtime.await_args_list]
    assert [(i["path"], i["mode"], i["keep_existing"], i["made"]) for i in closing] == [
        (f"{base}/d", 0o750, True, True)
    ]


@pytest.mark.asyncio
async def test_a_batch_with_errors_lists_only_what_landed():
    """The transfer does not say which of its paths came back, and a listed one
    is never sent again, so the batch looks; one it placed and the turn then
    deleted would otherwise come back at the retry."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.md", "aaaaa"), _file(f"{base}/b.md", "bbbbb")]
    probes = iter(["", "", _listed(LAYOUT.join(base, "a.md"))])
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda _cmd: MagicMock(stdout=next(probes), exit_code=0)
    )

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(
            restore, "_transfer_rows", AsyncMock(return_value={"restored": 1, "errors": 1})
        ),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert result["errors"] == 1 and not result["done"]
    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/a.md\0".encode()]


@pytest.mark.asyncio
async def test_a_batch_whose_look_after_errors_fails_still_lists_what_it_placed():
    """The runtime that failed the transfer is the likely reason the look
    fails too, and a placed file left out of the ledger comes back at the
    retry if the turn has deleted it since."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.md", "aaaaa"), _file(f"{base}/b.md", "bbbbb")]
    probes = iter([("", 0), ("", 0), ("", 1)])
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda _cmd: MagicMock(**dict(zip(("stdout", "exit_code"), next(probes))))
    )

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    async def transfer(_workspace_id, _sandbox, _rows, *, placed, **_kw):
        placed.add(f"{base}/a.md")
        return {"restored": 1, "errors": 1}

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", AsyncMock(side_effect=transfer)),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert result["errors"] == 1 and not result["done"]
    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/a.md\0".encode()]


@pytest.mark.asyncio
async def test_a_batch_with_errors_lists_what_was_placed_and_deleted_since():
    """The turn can delete a file the batch placed before the batch's look,
    which then cannot tell it from one that never came: the transfer's own
    report says it was placed."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.md", "aaaaa"), _file(f"{base}/b.md", "bbbbb")]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    async def transfer(*_args, placed, **_kw):
        placed.add(f"{base}/a.md")
        return {"restored": 1, "errors": 1}

    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        await restore.restore_deferred("ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"}))

    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/a.md\0".encode()]


@pytest.mark.asyncio
async def test_a_transfer_that_dies_partway_lists_what_landed_and_the_pass_goes_on():
    """The runtime can time out after placing part of the batch; the rest of
    the pass still runs, and the retry must not resend what the turn deleted."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.md", "aaaaa"), _file(f"{base}/b.md", "bbbbb")]
    probes = iter(["", "", _listed(LAYOUT.join(base, "a.md"))])
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(
        side_effect=lambda _cmd: MagicMock(stdout=next(probes), exit_code=0)
    )

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        if paths is None:
            return [r for r in rows if r["file_path"].startswith(under + "/")]
        return [r for r in rows if r["file_path"] in paths]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    died = AsyncMock(side_effect=TransferRuntimeError("pull exited -1 without a result"))
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", died),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=_kept({"abcd1234"})),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    assert result == {"restored": 0, "errors": 2, "skipped": 0, "done": False}
    ledger_writes = [
        c.args[1] for c in sandbox.aupload_file_bytes.await_args_list
        if c.args[0].startswith(LAYOUT.join(DEFERRED_LEDGER) + "/")
    ]
    assert ledger_writes == [f"{base}/a.md\0".encode()]


@pytest.mark.asyncio
async def test_a_thread_archived_during_the_pass_gets_nothing_more():
    """Its archive prunes beside the pass, so a batch that read the threads
    before it would put the scratchpad back; each batch reads them again."""
    base = WorkspaceLayout.scratchpad_subdir("abcd1234")
    rows = [_file(f"{base}/a.txt", "aaaaa")]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=MagicMock(stdout="", exit_code=0))

    async def get_files(_workspace_id, *, paths=None, under=None, **_kw):
        return [r for r in rows if r["file_path"].startswith(under + "/")]

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    archived = ThreadPrefixes(all=frozenset({"abcd1234"}), open=frozenset())
    transfer = AsyncMock()
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        patch(
            "src.server.database.conversation.get_workspace_thread_prefixes",
            AsyncMock(return_value=archived),
        ),
    ):
        result = await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    transfer.assert_not_awaited()
    assert result["skipped"] == 1


@pytest.mark.asyncio
async def test_a_deferred_pass_leaves_a_file_the_turn_already_rewrote():
    """The pass runs beside the first turn, which writes to its scratchpad at
    fixed paths without the sync lock. Anything at a row's path is that later
    write, and sending the backup's copy over it would undo it."""
    draft = WorkspaceLayout.scratchpad_subdir("abcd1234", "draft.md")
    rows = [_file(draft, "the draft as backed up")]
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock()

    async def get_files(_workspace_id, *, under=None, **_kw):
        return [r for r in rows if r["file_path"].startswith(under + "/")]

    transfer = AsyncMock()
    with (
        patch.object(restore, "get_files_for_workspace", get_files),
        patch.object(restore, "_transfer_rows", transfer),
    ):
        result = await restore.restore_deferred(
            "ws-1",
            sandbox,
            layout=LAYOUT,
            kept=_kept({"abcd1234"}),
            inventory=restore.parse_deferred(_listed(draft)),
        )

    transfer.assert_not_awaited()
    assert result == {"restored": 0, "errors": 0, "skipped": 1, "done": True}


@pytest.mark.asyncio
async def test_a_deferred_batch_whose_probe_failed_sends_nothing():
    """A timed-out exec comes back empty, which would read as every path
    missing and send the backup over what the sandbox holds."""
    base = f"{WorkspaceLayout.LARGE_TOOL_RESULTS_DIR}/abcd1234"
    rows = [_file(f"{base}/a.txt", "aaaaa")]
    probes = iter([MagicMock(stdout="", exit_code=0), MagicMock(stdout="", exit_code=-1)])
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock(side_effect=lambda _cmd: next(probes))

    @asynccontextmanager
    async def lock(_workspace_id, *, wait):
        yield "conn"

    transfer = AsyncMock()
    with (
        patch.object(restore, "get_files_for_workspace", AsyncMock(side_effect=[rows, []])),
        patch.object(restore, "workspace_sync_lock", lock),
        patch.object(restore, "_transfer_rows", transfer),
        pytest.raises(RuntimeError, match="probe failed"),
    ):
        await restore.restore_deferred(
            "ws-1", sandbox, layout=LAYOUT, kept=_kept({"abcd1234"})
        )

    transfer.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_deferred_pass_given_an_inventory_does_not_probe_the_tree_again():
    """The bring-up takes the inventory in the exec that lists the thread
    dirs; a marker already there ends the pass with no exec at all."""
    sandbox = _mock_sandbox()
    sandbox.runtime.exec = AsyncMock()

    with patch.object(restore, "get_files_for_workspace", AsyncMock()) as get_files:
        result = await restore.restore_deferred(
            "ws-1",
            sandbox,
            layout=LAYOUT,
            kept=_kept(set()),
            inventory=restore.parse_deferred("#done\n"),
        )

    assert result["done"] is True
    sandbox.runtime.exec.assert_not_awaited()
    get_files.assert_not_awaited()
