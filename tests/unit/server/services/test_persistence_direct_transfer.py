"""Contracts for sync/restore driven by the sandbox-side transfer runtime.

The persistence service no longer touches file bytes on the blob path: the
sandbox scans and hashes itself, the registry says which digests already have
an object, and only the missing ones move, straight from the sandbox to the
store under a content-bound presigned PUT. These pin the decision table that
was verified live (direct, relay fallback, store rejection, storage off).
"""

from __future__ import annotations

import base64
import gzip
import asyncio
import hashlib
import json
import shlex

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest

from harness.core.paths import SandboxLayout
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox.runtime import ExecResult
from src.server.database.blob_keys import INLINE_MAX_BYTES
from src.server.database.workspace_file import datetime_to_micros, micros_to_datetime
from src.server.services.persistence import backup, blobs, resolve, restore
from src.server.services.persistence import runtime_call as rc
from src.server.services.persistence._rows import (
    _detect_is_binary,
    _mode_int,
    _ns_to_datetime,
    _row_base,
)
from src.server.services.persistence.sync_result import SyncResult, UnsavedFile
from src.server.services.persistence.transfer import SYNC_MARKER_NAME, ScanEntry, ScanResult
from tests.unit.server.services._no_db import NoDbConn
from tests.unit.server.services._persistence_fakes import (  # noqa: F401
    _capped,
    _rows,
    _transfer_mode_from_provider,
)
from tests.unit.sandbox_call_fakes import with_call_helpers


@pytest.fixture(autouse=True)
def _sync_lock():
    """Sync and restore serialize on a Postgres advisory lock; there is no DB here."""

    @asynccontextmanager
    async def _lock(_workspace_id, *, conn=None):
        yield NoDbConn()

    @asynccontextmanager
    async def _hold(_workspace_id, *, wait_s):
        yield None

    with (
        patch.object(backup, "workspace_sync_lock", _lock),
        patch.object(restore, "workspace_sync_lock", _lock),
        patch.object(restore, "hold_workspace_skill_sync", _hold),
    ):
        yield


WS = "ws-direct"
USER = "user-direct"
NS = 1_700_000_000_123_456_789
A = "a" * 64
B = "b" * 64

ROOT = "/workspace"
DIR_NAME = "direct-ab12"
# Every entry point names the folder it mirrors; a bare root would be a claim
# over the siblings sharing this computer.
LAYOUT = SandboxLayout.for_root(ROOT).for_workspace(DIR_NAME)


def _entry(path, sha=A, size=3, mode=0o644, kind="file", target=None, is_binary=False, mtime_ns=NS):
    return ScanEntry(path, kind, size, mtime_ns, mode, sha if kind == "file" else None, target, is_binary)


def _scan(*entries):
    return ScanResult(list(entries), [], [], hashed=len(entries), reused=0)


def _sandbox(provider="daytona"):
    sb = MagicMock()
    sb.working_dir = ROOT
    sb.config.sandbox.provider = provider
    # Every read hands back the bytes but the sync marker's, which is absent:
    # the folder is unrestored, as a restore finds it.
    sb.adownload_file_bytes = AsyncMock(
        side_effect=lambda path: None if path.endswith(SYNC_MARKER_NAME) else b"abc"
    )
    sb.adownload_file_bytes_capped = _capped(sb)
    return sb


CLOCK = datetime(2026, 9, 3, 12, 0, 0, tzinfo=timezone.utc)


@pytest.fixture
def db():
    """Every database and store seam, so each test states only what differs."""
    _upsert = AsyncMock(side_effect=lambda ws, rows, conn=None: len(rows))
    with (
        patch.object(backup, "manifest_clock", new=AsyncMock(return_value=CLOCK)),
        patch.object(backup, "get_file_metadata_for_sync", new=AsyncMock(return_value={})) as meta,
        patch.object(backup, "files_restore_incomplete", new=AsyncMock(return_value=False)),
        patch.object(backup, "delete_removed_files", new=AsyncMock(return_value=0)) as deleter,
        patch.object(backup, "get_workspace_total_size", new=AsyncMock(return_value=0)),
        # The inline path writes its own batches from blobs; both names are
        # the same seam, so a test asserts on the rows, not on which module
        # carried them.
        patch.object(backup, "bulk_upsert_files", new=_upsert) as upsert,
        patch.object(blobs, "bulk_upsert_files", new=_upsert),
        patch.object(backup, "bulk_update_file_stamps", new=AsyncMock()) as mtimes,
        patch.object(backup, "is_storage_enabled", return_value=True),
        patch.object(backup, "workspace_owner", new=AsyncMock(return_value=USER)),
        # These pin the per-object path; the pack set has its own tests.
        patch.object(backup, "PACK_CUTOFF", -1),
        patch.object(blobs, "registered_blobs", new=AsyncMock(return_value=set())) as registered,
        patch.object(blobs, "register_blobs", new=AsyncMock()) as register,
        patch.object(blobs, "get_signed_upload_url", return_value=("https://put", {"h": "v"})) as presign,
        patch.object(blobs, "push_direct", new=AsyncMock(return_value={})) as push,
        patch.object(blobs, "store_blob", new=AsyncMock()) as store,
        patch.object(backup, "scan_workspace", new=AsyncMock(return_value=_scan())) as scan,
    ):
        yield {
            "meta": meta, "deleter": deleter, "upsert": upsert, "mtimes": mtimes,
            "registered": registered, "register": register, "presign": presign,
            "push": push, "store": store, "scan": scan,
        }


# --- timestamps ------------------------------------------------------------


def test_micros_round_trip_is_exact():
    """A float epoch loses the last microsecond on some values; integers do not."""
    dt = datetime(2026, 9, 3, 12, 41, 7, 536614, tzinfo=timezone.utc)
    micros = datetime_to_micros(dt)
    assert micros_to_datetime(micros) == dt
    assert _ns_to_datetime(micros * 1000 + 781) == dt


# --- sync: direct path -----------------------------------------------------


@pytest.mark.asyncio
async def test_new_files_go_direct_and_register_only_what_the_store_took(db):
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.bin", B, size=5, is_binary=True), _entry("dup.txt", A))
    db["push"].return_value = {A: {"status": "ok", "http": 200}, B: {"status": "ok", "http": 200}}

    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    # One presign and one push item per distinct digest, never per path.
    assert db["presign"].call_count == 2
    items = db["push"].await_args.args[1]
    assert sorted(i["sha256"] for i in items) == [A, B]
    assert all(i["url"] == "https://put" and i["headers"] == {"h": "v"} for i in items)
    assert sorted(db["register"].await_args.args[1]) == [(A, 3), (B, 5)]
    db["store"].assert_not_awaited()  # no bytes through this process
    rows = _rows(db)
    assert set(rows) == {"a.txt", "b.bin", "dup.txt"}
    assert rows["a.txt"]["blob_sha256"] == A and rows["a.txt"]["content_text"] is None
    assert rows["b.bin"]["is_binary"] is True and rows["a.txt"]["is_binary"] is False
    assert rows["a.txt"]["permissions"] == "0644"
    assert rows["a.txt"]["sandbox_modified_at"] == micros_to_datetime(NS // 1000)
    assert result == SyncResult(synced=3, pruned=True)


@pytest.mark.asyncio
async def test_registered_digest_skips_upload_entirely(db):
    """The registry is the proof of an object; a hit costs no bytes and no HTTP."""
    db["scan"].return_value = _scan(_entry("a.txt", A))
    db["registered"].return_value = {A}

    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["presign"].assert_not_called()
    db["push"].assert_not_awaited()
    db["register"].assert_not_awaited()
    assert _rows(db)["a.txt"]["blob_sha256"] == A


@pytest.mark.asyncio
async def test_store_rejection_withholds_the_row_and_counts_an_error(db):
    """A reached store that said no is final this pass; the old row survives."""
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    db["push"].return_value = {A: {"status": "failed", "http": 403}, B: {"status": "changed", "http": 400}}

    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["store"].assert_not_awaited()  # no relay after a rejection
    db["upsert"].assert_not_awaited()
    assert result.errors == 2 and result.synced == 0
    assert {(f.path, f.reason) for f in result.unsaved} == {("a.txt", "failed"), ("b.txt", "changed")}
    db["deleter"].assert_awaited_once()
    assert db["deleter"].await_args.args[1] == {"a.txt", "b.txt"}  # paths still active: never pruned


@pytest.mark.asyncio
async def test_unreachable_store_falls_back_to_relay_in_the_same_pass(db):
    db["scan"].return_value = _scan(_entry("a.txt", A))
    db["push"].return_value = {A: {"status": "unreachable"}}
    sb = _sandbox()
    sb.adownload_file_bytes = AsyncMock(return_value=b"\x00" * 3)  # sha256 differs from A

    with patch.object(blobs.hashlib, "sha256") as sha:
        sha.return_value.hexdigest.return_value = A
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)

    sb.adownload_file_bytes.assert_awaited_once_with(f"{LAYOUT.workspace}/a.txt")
    db["store"].assert_awaited_once_with(USER, A, b"\x00" * 3, conn=ANY)
    assert _rows(db)["a.txt"]["blob_sha256"] == A
    assert result.errors == 0


@pytest.mark.asyncio
async def test_no_relayed_upload_outlives_the_backup_that_lent_it_its_connection():
    """One still running would write on a connection another request now has."""
    data = {"a.txt": b"a", "b.txt": b"bb"}
    entries = [_entry(path, hashlib.sha256(d).hexdigest(), size=len(d)) for path, d in data.items()]
    stored = []

    async def store(_user, _sha, content, *, conn):
        if content == b"a":
            asyncio.current_task().cancel()
        await asyncio.sleep(0.01)
        stored.append(content)

    sandbox = _sandbox()
    sandbox.adownload_file_bytes = AsyncMock(side_effect=lambda path: data[path.rsplit("/", 1)[-1]])
    with patch.object(blobs, "store_blob", new=store):
        registered, _ = await blobs._relay_blobs(
            USER, WS, sandbox, entries, {e.sha256 for e in entries}, layout=LAYOUT, conn=object()
        )
    assert stored == [b"bb"]
    assert registered == {entries[1].sha256}


@pytest.mark.asyncio
async def test_relay_holds_no_more_of_a_file_than_its_scan_saw(db):
    """The budget holds the scan's size, and a file can grow after its scan,
    so the read stops there instead of holding whatever the sandbox sends."""
    db["scan"].return_value = _scan(_entry("a.txt", A, size=3))
    db["push"].return_value = {A: {"status": "unreachable"}}
    sb = _sandbox()
    sb.adownload_file_bytes_capped = AsyncMock(side_effect=FileOverCap(3))

    result = await backup.sync_to_db(WS, sb, layout=LAYOUT)

    path, cap = sb.adownload_file_bytes_capped.await_args.args
    assert path == f"{LAYOUT.workspace}/a.txt"
    assert cap(b"") == 3
    db["store"].assert_not_awaited()
    assert result.errors == 1


@pytest.mark.asyncio
async def test_relay_mode_and_unpresignable_store_never_push(db):
    db["scan"].return_value = _scan(_entry("a.txt", A))
    for setup in ({"provider": "docker"}, {"presign": None}):
        db["push"].reset_mock()
        db["store"].reset_mock()
        db["presign"].return_value = ("https://put", {}) if "presign" not in setup else None
        sb = _sandbox(setup.get("provider", "daytona"))
        with patch.object(blobs.hashlib, "sha256") as sha:
            sha.return_value.hexdigest.return_value = A
            await backup.sync_to_db(WS, sb, layout=LAYOUT)
        db["push"].assert_not_awaited()
        db["store"].assert_awaited_once()


# --- sync: classification --------------------------------------------------


@pytest.mark.asyncio
async def test_unchanged_pointer_row_with_new_mode_is_refreshed_without_bytes(db):
    db["scan"].return_value = _scan(_entry("a.txt", A, mode=0o600))
    db["meta"].return_value = {
        "a.txt": {"kind": "file", "file_size": 3, "content_hash": A, "mtime_ns": NS, "permissions": "0644",
                  "blob_sha256": A, "is_binary": False, "mime_type": "text/plain"},
    }

    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["registered"].assert_not_awaited()
    db["push"].assert_not_awaited()
    row = _rows(db)["a.txt"]
    assert row["permissions"] == "0600" and row["blob_sha256"] == A
    assert result.skipped == 1 and result.synced == 1


@pytest.mark.asyncio
async def test_unchanged_inline_row_only_gets_its_mtime_refreshed(db):
    """An inline row cannot be upserted without the bytes it carries."""
    db["scan"].return_value = _scan(_entry("a.txt", A, mtime_ns=NS + 5_000_000))
    db["meta"].return_value = {
        "a.txt": {"kind": "file", "file_size": 3, "content_hash": A, "mtime_ns": NS, "permissions": "0644",
                  "blob_sha256": None},
    }

    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["upsert"].assert_not_awaited()
    db["mtimes"].assert_awaited_once()
    (path, when, perms), = db["mtimes"].await_args.args[1]
    assert path == "a.txt" and when == micros_to_datetime((NS + 5_000_000) // 1000)
    assert perms == "0644"


@pytest.mark.asyncio
async def test_unchanged_inline_row_persists_a_mode_only_change(db):
    """chmod +x on a file whose bytes did not move: the row has no pointer to
    refresh through an upsert, so the stamps update carries the new mode, or
    the file comes back from a recreated sandbox with its old one."""
    db["scan"].return_value = _scan(_entry("a.txt", A, mode=0o755))
    db["meta"].return_value = {
        "a.txt": {"kind": "file", "file_size": 3, "content_hash": A, "mtime_ns": NS, "permissions": "0644",
                  "blob_sha256": None},
    }

    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["upsert"].assert_not_awaited()
    (path, when, perms), = db["mtimes"].await_args.args[1]
    assert path == "a.txt" and when == micros_to_datetime(NS // 1000) and perms == "0755"


def test_a_zero_mode_is_recorded_and_restored_as_zero():
    """0000 is a real mode (a file made unreadable on purpose); only a symlink,
    whose mode is never applied, records none. Absent is what restore reads
    as the 0644 default, so zero must never collapse into it."""
    assert _row_base(_entry("locked", mode=0))["permissions"] == "0000"
    assert _row_base(_entry("l", kind="symlink", target="a", mode=0))["permissions"] is None
    assert _mode_int("0000", "file") == 0
    assert _mode_int(None, "file") == 0o644


def test_a_multibyte_character_split_at_the_scan_window_is_still_text():
    """The probe reads 8KiB of a longer file, so its end can land inside a
    character. Decoding that window on its own made the truncation look like
    invalid UTF-8, and ordinary CJK or accented prose was stored as bytes and
    dropped out of text search. A sequence that is invalid wherever it sits
    still reads as binary.
    """
    # The window ends one byte into the euro sign, which is three bytes long.
    straddles = b"a" * 8191 + "€".encode() + b"b" * 100
    assert _detect_is_binary("notes.txt", straddles) is False
    assert _detect_is_binary("notes.txt", b"a" * 100 + b"\xff\xfe" + b"b" * 9000) is True
    # The whole content decides, not the first window: a blob row is never
    # re-read on the way out.
    assert _detect_is_binary("notes.txt", b"a" * 9000 + b"\xff\xfe") is True
    assert _detect_is_binary("notes.txt", ("caf\u00e9 " * 400_000).encode("utf-8")) is False
    # A NUL is not sampled either: text goes to a column that cannot hold one.
    assert _detect_is_binary("notes.txt", b"a" * 70000 + b"\x00") is True


@pytest.mark.asyncio
async def test_same_microsecond_stamp_is_a_pure_skip(db):
    db["scan"].return_value = _scan(_entry("a.txt", A, mtime_ns=NS + 100))  # same microsecond
    db["meta"].return_value = {
        "a.txt": {"kind": "file", "file_size": 3, "content_hash": A, "mtime_ns": NS, "permissions": "0644",
                  "blob_sha256": A},
    }
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["upsert"].assert_not_awaited()
    db["mtimes"].assert_not_awaited()
    assert result.skipped == 1


@pytest.mark.asyncio
async def test_directories_and_symlinks_become_rows_without_content(db):
    db["scan"].return_value = _scan(
        _entry("empty", kind="dir", mode=0o755),
        _entry("link", kind="symlink", mode=0, target="../t.txt"),
    )
    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["registered"].assert_not_awaited()
    rows = _rows(db)
    assert rows["empty"]["kind"] == "dir" and rows["empty"]["permissions"] == "0755"
    assert rows["empty"]["content_hash"] is None and rows["empty"]["blob_sha256"] is None
    assert rows["link"]["kind"] == "symlink" and rows["link"]["symlink_target"] == "../t.txt"
    assert rows["link"]["file_size"] == 0


@pytest.mark.asyncio
async def test_scan_read_errors_count_against_a_strict_backup(db):
    db["scan"].return_value = ScanResult([_entry("ok.txt", A)], [], [{"path": "bad", "error": "EACCES"}], 1, 0)
    db["push"].return_value = {A: {"status": "ok"}}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert result.errors == 1 and result.synced == 1
    assert result.unsaved == [UnsavedFile("bad", "unreadable")]


@pytest.mark.asyncio
async def test_a_file_over_the_path_cap_is_unsaved_but_not_an_error(db):
    """Every later sync refuses it the same way, so it is reported apart from
    the failures a retry can clear, together with the cap that refused it."""
    db["scan"].return_value = ScanResult([_entry("ok.txt", A)], [{"path": "big.bin", "size": 300}], [], 1, 0)
    db["push"].return_value = {A: {"status": "ok"}}
    with patch.object(backup, "scan_cap_bytes", return_value=100):
        result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert result.unsaved == [UnsavedFile("big.bin", "too_large", 300)]
    assert (result.oversized, result.errors, result.max_file_bytes) == (1, 0, 100)


@pytest.mark.asyncio
async def test_a_folder_this_sandbox_never_had_is_not_an_unsaved_file(db):
    """A sibling that has not rejoined a recreated machine has no folder there.
    Nothing on the sandbox can be lost, so a strict backup must not abort on
    it, and nothing was seen, so no mirror row may be pruned on its account."""
    import errno

    db["scan"].return_value = ScanResult(
        [], [], [{"path": ".", "errno": errno.ENOENT, "error": "ENOENT"}], 0, 0
    )
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert result.root_missing is True and result.unsaved == []
    db["deleter"].assert_not_awaited()


@pytest.mark.asyncio
async def test_storage_off_keeps_bytes_inline(db):
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.bin", B, is_binary=True))
    sb = _sandbox()
    sb.adownload_file_bytes = AsyncMock(side_effect=[b"text", b"\x00\x01"])
    with patch.object(backup, "is_storage_enabled", return_value=False):
        await backup.sync_to_db(WS, sb, layout=LAYOUT)
    db["registered"].assert_not_awaited()
    rows = _rows(db)
    assert rows["a.txt"]["content_text"] == "text" and rows["a.txt"]["blob_sha256"] is None
    assert rows["b.bin"]["content_binary"] == b"\x00\x01" and rows["b.bin"]["is_binary"] is True


@pytest.mark.asyncio
async def test_storage_off_says_why_a_file_went_unsaved(db):
    """A download that finds nothing means the file left after the scan, which
    the next pass settles; one that raises is a failure."""
    db["scan"].return_value = _scan(_entry("gone.txt", A), _entry("broken.txt", B))
    sb = _sandbox()
    sb.adownload_file_bytes = AsyncMock(side_effect=[None, OSError("read failed")])
    with patch.object(backup, "is_storage_enabled", return_value=False):
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)
    assert {(f.path, f.reason) for f in result.unsaved} == {("gone.txt", "changed"), ("broken.txt", "failed")}
    assert result.synced == 0


@pytest.mark.asyncio
async def test_storage_off_reads_no_more_of_a_file_than_a_row_holds(db):
    """The scan held the file to the inline limit, but it can grow after."""
    db["scan"].return_value = _scan(_entry("grown.log", A))
    sb = _sandbox()
    sb.adownload_file_bytes_capped = AsyncMock(side_effect=FileOverCap(INLINE_MAX_BYTES))
    with patch.object(backup, "is_storage_enabled", return_value=False):
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)
    _, cap = sb.adownload_file_bytes_capped.await_args.args
    assert cap(b"") == INLINE_MAX_BYTES
    assert [(f.path, f.reason) for f in result.unsaved] == [("grown.log", "failed")]
    assert result.synced == 0


@pytest.mark.asyncio
async def test_a_late_nul_is_stored_whole_with_no_store_to_fall_back_on(db):
    """The inline row has to reproduce its own digest, and a text column cannot.

    With no object store the row is the only copy, and the text column drops a
    NUL on the way in. A file whose NUL sits past any leading sniff would then
    be stored short of its digest, and restore, which verifies it, would refuse
    to place the file on every start from then on."""
    content = b"a" * 70000 + b"\x00"
    digest = hashlib.sha256(content).hexdigest()
    db["scan"].return_value = _scan(_entry("log.txt", digest, size=len(content)))
    sb = _sandbox()
    sb.adownload_file_bytes = AsyncMock(return_value=content)
    with patch.object(backup, "is_storage_enabled", return_value=False):
        await backup.sync_to_db(WS, sb, layout=LAYOUT)
    row = _rows(db)["log.txt"]
    assert row["is_binary"] is True
    assert row["content_text"] is None and row["content_binary"] == content
    assert row["content_hash"] == digest and row["file_size"] == len(content)


# --- restore ---------------------------------------------------------------


def _row(path, *, kind="file", blob=None, text=None, perms="0644", target=None, size=3):
    return {
        "file_path": path, "kind": kind, "blob_sha256": blob, "content_text": text, "content_binary": None,
        "is_binary": False, "permissions": perms, "symlink_target": target, "file_size": size,
        "content_hash": blob or (hashlib.sha256(text.encode()).hexdigest() if text else None),
        "sandbox_modified_at": micros_to_datetime(NS // 1000),
    }


@pytest.fixture
def restore_db():
    with (
        patch.object(restore, "get_files_for_workspace", new=AsyncMock(return_value=[])) as rows,
        patch.object(restore, "set_files_restore_incomplete", new=AsyncMock()) as flag,
        patch.object(restore, "workspace_owner", new=AsyncMock(return_value=USER)),
        patch.object(restore, "get_signed_url", return_value="https://get") as sign,
        patch.object(restore, "pull_direct", new=AsyncMock(return_value={})) as pull,
    ):
        yield {"rows": rows, "flag": flag, "sign": sign, "pull": pull}


@pytest.mark.asyncio
async def test_restore_pulls_pointer_rows_and_structure_in_one_runtime_call(restore_db):
    restore_db["rows"].return_value = [
        _row("a.txt", blob=A, perms="0600"),
        _row("d", kind="dir", perms="0755"),
        _row("l", kind="symlink", target="a.txt"),
        _row("old.txt", text="inline"),
    ]
    restore_db["pull"].side_effect = [
        {"a.txt": {"status": "ok"}, "d": {"status": "ok"}, "l": {"status": "ok"}},
        {"old.txt": {"status": "ok"}},  # the stamp after the relay upload
    ]
    sb = _sandbox()
    sb.acreate_directories = AsyncMock(return_value=True)
    sb.aupload_file_bytes = AsyncMock(return_value=True)

    result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)

    first = restore_db["pull"].await_args_list[0]
    by_path = {i["path"]: i for i in first.args[1]}
    assert set(by_path) == {"a.txt", "d", "l"}
    assert by_path["a.txt"]["url"] == "https://get" and by_path["a.txt"]["mode"] == 0o600
    assert by_path["a.txt"]["mtime_ns"] == (NS // 1000) * 1000
    assert by_path["d"]["url"] is None and by_path["l"]["symlink_target"] == "a.txt"
    # A relay pass follows, so the first op leaves the directories open.
    assert first.kwargs == {"defer_dir_modes": True, "layout": LAYOUT}
    # The legacy inline row went through the server to a staging name; the
    # placement op verifies and moves it, and closes the directory after it.
    uploads = [c.args[0] for c in sb.aupload_file_bytes.await_args_list]
    assert f"{LAYOUT.workspace}/old.txt" not in uploads
    (staged,) = [
        p for p in uploads if p.startswith(f"{LAYOUT.workspace}/.wsfiles-relay-")
    ]
    placement = restore_db["pull"].await_args_list[1].args[1]
    member = restore._pack_member_item(_row("old.txt", text="inline"))
    # Size and digest describe the bytes relayed, not the row: this fixture's
    # own file_size is stale, the shape a row written before file_size came
    # from the content itself is in.
    digest, size = hashlib.sha256(b"inline").hexdigest(), len(b"inline")
    member.update({"sha256": digest, "size": size})
    old = {
        "kind": "pack",
        "file": staged.removeprefix(f"{LAYOUT.workspace}/"),
        "sha256": digest,
        "size": size,
        "members": [member],
    }
    assert placement == [old, restore._pull_item(_row("d", kind="dir", perms="0755"), url=None)]
    assert result == {"restored": 4, "errors": 0}
    assert [c.args for c in restore_db["flag"].await_args_list] == [(WS, True), (WS, False)]
    assert any(p.endswith(".file_sync_marker") for p in uploads)


@pytest.mark.asyncio
async def test_restore_unreachable_store_relays_and_a_mismatch_is_an_error(restore_db):
    restore_db["rows"].return_value = [_row("a.txt", blob=A), _row("b.txt", blob=B)]
    restore_db["pull"].side_effect = [
        {"a.txt": {"status": "unreachable"}, "b.txt": {"status": "unreachable"}},
        {"a.txt": {"status": "ok"}, "b.txt": {"status": "ok"}},
    ]
    sb = _sandbox()
    sb.acreate_directories = AsyncMock(return_value=True)
    sb.aupload_file_bytes = AsyncMock(return_value=True)
    with patch.object(resolve, "fetch_blob", new=AsyncMock(return_value=b"abc")) as fetch:
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    assert fetch.await_count == 2
    assert result == {"restored": 2, "errors": 0}

    restore_db["pull"].side_effect = [{"a.txt": {"status": "mismatch"}, "b.txt": {"status": "ok"}}]
    result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    assert result == {"restored": 1, "errors": 1}
    assert restore_db["flag"].await_args.args == (WS, True)


@pytest.mark.asyncio
async def test_restore_relay_mode_never_presigns(restore_db):
    restore_db["rows"].return_value = [_row("a.txt", blob=A)]
    restore_db["pull"].return_value = {"a.txt": {"status": "ok"}}
    sb = _sandbox("docker")
    sb.acreate_directories = AsyncMock(return_value=True)
    sb.aupload_file_bytes = AsyncMock(return_value=True)
    with patch.object(resolve, "fetch_blob", new=AsyncMock(return_value=b"abc")):
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    restore_db["sign"].assert_not_called()
    assert result == {"restored": 1, "errors": 0}


# --- the sandbox exchange -----------------------------------------------------


def _ran(stdout: str, exit_code: int = 0, *, truncated: bool = False) -> ExecResult:
    return ExecResult(stdout=stdout, stderr="", exit_code=exit_code, stdout_truncated=truncated)


def _exec_sandbox(*responses):
    """A sandbox whose runtime.exec yields ``responses`` in order."""
    sandbox = with_call_helpers(MagicMock())
    sandbox.working_dir = "/home/workspace"
    sandbox.runtime.exec = AsyncMock(side_effect=[_ran(out, code) for out, code in responses])
    sandbox.runtime.upload_file = AsyncMock()

    async def _call(func, *args, retry_policy=None, **kw):
        return await func(*args)

    sandbox._runtime_call = AsyncMock(side_effect=_call)
    return sandbox


@pytest.mark.asyncio
async def test_transfer_op_is_one_exec_with_the_result_on_stdout():
    sandbox = _exec_sandbox((f"noise\n{rc.RESULT_MARKER}" + '{"results":{"a":{"status":"ok"}}}\n', 0))
    out = await rc.run_transfer_op(sandbox, "pull", {"root": "/home/workspace", "items": []}, timeout_s=30)
    assert out == {"results": {"a": {"status": "ok"}}}
    assert sandbox.runtime.exec.await_count == 1
    sandbox.runtime.upload_file.assert_not_awaited()
    cmd = sandbox.runtime.exec.await_args.args[0]
    assert " pull --spec-b64 " in cmd


@pytest.mark.asyncio
async def test_transfer_op_reships_a_missing_or_stale_runtime_once():
    sandbox = _exec_sandbox(
        ("python3: can't open file: No such file or directory\n", 2),
        (f"{rc.RESULT_MARKER}" + '{"entries":[],"errors":[],"oversized":[],"hashed":0,"reused":0}\n', 0),
    )
    out = await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert out["entries"] == []
    assert sandbox.runtime.exec.await_count == 2
    sandbox.runtime.upload_file.assert_awaited_once()
    assert sandbox.runtime.upload_file.await_args.args[1].endswith("/_internal/src/wsfiles_transfer.py")


@pytest.mark.asyncio
async def test_transfer_op_large_spec_is_uploaded_then_run():
    sandbox = _exec_sandbox((f"{rc.RESULT_MARKER}" + '{"results":{}}\n', 0))
    items = [{"path": f"f{i}", "url": "https://s/" + "x" * 600} for i in range(400)]
    await rc.run_transfer_op(sandbox, "pull", {"root": "/home/workspace", "items": items}, timeout_s=30)
    sandbox.runtime.upload_file.assert_awaited_once()
    assert "/_internal/.wsfiles/pull-" in sandbox.runtime.upload_file.await_args.args[1]
    assert "--spec-b64" not in sandbox.runtime.exec.await_args.args[0]


@pytest.mark.asyncio
async def test_transfer_op_without_a_result_line_is_a_runtime_error():
    sandbox = _exec_sandbox(("Traceback: boom\n", 1))
    with pytest.raises(rc.TransferRuntimeError):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)


@pytest.mark.asyncio
async def test_transfer_op_on_an_unattached_runtime_is_a_sandbox_error():
    """A lazy start names its sandbox before attaching the runtime; reaching
    it then raised an AttributeError, which the error funnel calls a bug."""
    from harness.core.sandbox.runtime import SandboxTransientError

    sandbox = _exec_sandbox()
    sandbox.runtime = None
    with pytest.raises(SandboxTransientError):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)


def _file_line(data: bytes) -> str:
    return f"{rc.RESULT_FILE_MARKER}{hashlib.sha256(data).hexdigest()} {len(data)}\n"


def _result_path_of(cmd: str) -> str:
    return json.loads(base64.b64decode(cmd.rsplit(" ", 1)[1]))["result_file"]


def _asked_result_path(sandbox) -> str:
    return _result_path_of(sandbox.runtime.exec.await_args_list[0].args[0])


def _parsed(monkeypatch) -> list[bytes]:
    """Every document the parser is handed from here on; parsing still runs."""
    seen: list[bytes] = []
    real = json.loads

    def loads(doc, *args, **kwargs):
        seen.append(doc)
        return real(doc, *args, **kwargs)

    monkeypatch.setattr(rc.json, "loads", loads)
    return seen


#: A file beside the result, which removing the result must leave.
_UNRELATED = "/home/workspace/_internal/.wsfiles/other.json"


def _file_sandbox(announced: bytes, on_disk: bytes, *, first: ExecResult | None = None):
    """A computer whose runtime announces ``announced`` as its result file
    and whose disk holds ``on_disk`` there, behind a capped download that
    stops where its cap says. ``first`` answers the first exec instead."""
    sandbox = _exec_sandbox()
    files: dict[str, bytes] = {_UNRELATED: b"kept"}
    runs: list[str] = []

    async def _exec(cmd, timeout=None):
        if cmd.startswith("rm -f "):
            files.pop(shlex.split(cmd)[2], None)
            return _ran("")
        runs.append(cmd)
        if first is not None and len(runs) == 1:
            return first
        # The command being answered, so a retry that asks for no file
        # fails here rather than borrowing the first attempt's path.
        files[_result_path_of(cmd)] = on_disk
        return _ran(_file_line(announced))

    async def _capped(path, cap):
        data = files.get(path)
        if data is not None and len(data) > cap(data):
            raise FileOverCap(cap(data))
        return data

    sandbox.runtime.exec = AsyncMock(side_effect=_exec)
    sandbox.adownload_file_bytes_capped = AsyncMock(side_effect=_capped)
    sandbox.files = files
    return sandbox


@pytest.mark.asyncio
async def test_a_result_announced_as_a_file_is_fetched_checked_and_removed():
    """Past the runtime's inline limit the result is a gzipped file under
    the computer's wsfiles folder, at the path the server asked for."""
    doc = {"entries": [], "errors": [], "oversized": [], "whole_too_large": []}
    data = gzip.compress(json.dumps(doc).encode())
    sandbox = _file_sandbox(data, data)
    out = await rc.run_transfer_op(
        sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30, reports=("whole_too_large",)
    )
    assert out == doc
    asked = _asked_result_path(sandbox)
    assert asked.startswith("/home/workspace/_internal/.wsfiles/scan-")
    assert sandbox.adownload_file_bytes_capped.await_args.args[0] == asked
    assert sandbox.files == {_UNRELATED: b"kept"}


@pytest.mark.asyncio
async def test_a_result_file_that_does_not_match_its_announcement_is_refused():
    data = gzip.compress(b"{}")
    sandbox = _file_sandbox(data, gzip.compress(b'{"x":1}')[: len(data)])
    with pytest.raises(rc.TransferRuntimeError, match="does not match"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert sandbox.files == {_UNRELATED: b"kept"}


@pytest.mark.asyncio
async def test_a_result_file_grown_past_its_announcement_stops_the_download():
    """Code on the machine can rewrite the file after the runtime announced
    it; the download stops at the size announced rather than holding it all."""
    data = gzip.compress(b"{}")
    sandbox = _file_sandbox(data, data + b"x" * (1024 * 1024))
    with pytest.raises(rc.TransferRuntimeError, match="grew past"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert sandbox.files == {_UNRELATED: b"kept"}


@pytest.mark.asyncio
async def test_a_result_file_of_too_many_values_is_refused_before_it_is_parsed(monkeypatch):
    """Parsed JSON costs tens of bytes a value however short its text, so a
    small file of many values is refused by their count, not its size."""
    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 50)
    doc = json.dumps({"entries": ["ab"] * 100}).encode()
    data = gzip.compress(doc)
    sandbox = _file_sandbox(data, data)
    parsed = _parsed(monkeypatch)
    with pytest.raises(rc.TransferResultTooLarge, match="values"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert doc not in parsed


@pytest.mark.asyncio
async def test_values_nested_with_no_separator_count_toward_the_cap(monkeypatch):
    """``[[0]]`` is three values with no comma or colon between them, so
    nesting alone could carry many times the cap past a separator count."""
    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 50)
    doc = json.dumps({"entries": [[[[[[0]]]]]] * 10}).encode()
    data = gzip.compress(doc)
    sandbox = _file_sandbox(data, data)
    parsed = _parsed(monkeypatch)
    with pytest.raises(rc.TransferResultTooLarge, match="values"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert doc not in parsed


def test_a_result_nested_past_the_parser_is_unreadable():
    """The parser raises RecursionError, not ValueError, past its depth."""
    data = gzip.compress(b"[" * 100_000 + b"]" * 100_000)
    with pytest.raises(rc.TransferRuntimeError, match="unreadable result file"):
        rc._decode_result_file(data, _announced(data))


@pytest.mark.asyncio
async def test_commas_and_colons_in_a_name_are_not_counted_as_values(monkeypatch):
    """A file named with many commas is one value, so a scan of such files
    under the cap is not refused as too large."""
    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 50)
    doc = {"entries": ['a,b:c\\",d' * 20, "e"]}
    data = gzip.compress(json.dumps(doc).encode())
    sandbox = _file_sandbox(data, data)
    out = await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert out == doc


@pytest.mark.asyncio
@pytest.mark.parametrize("encoding", ["utf-16-le", "utf-16", "utf-32", "utf-8-sig"])
async def test_a_result_file_in_another_encoding_is_refused(monkeypatch, encoding):
    """The parser takes these too, but the count reads UTF-8 bytes: in
    UTF-16LE a character can hold a quote byte and hide every value."""
    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 50)
    data = gzip.compress(json.dumps({"entries": ["\u2200"] + [0] * 100}, ensure_ascii=False).encode(encoding))
    sandbox = _file_sandbox(data, data)
    with pytest.raises(rc.TransferRuntimeError, match="not UTF-8"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)


def test_counting_values_stays_linear_on_an_unclosed_run_of_escaped_quotes(monkeypatch):
    """The machine's user writes the document; a string pattern that backs
    off at every escaped quote would scan to the end once per quote."""
    import time

    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 50)
    data = b"," * 60 + b'"' + b'\\"' * 200_000
    started = time.monotonic()
    assert rc._value_count(data) == 61
    assert time.monotonic() - started < 1


def _structure_by_hand(text: bytes) -> int:
    count, inside, escaped = 0, False, False
    for byte in text:
        ch = chr(byte)
        if inside:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                inside = False
        elif ch == '"':
            inside = True
        elif ch in ",:[{":
            count += 1
    return count


@pytest.mark.parametrize("window", [1, 2, 3, 7, 64, 1 << 20])
def test_the_second_count_matches_a_count_by_hand_across_window_cuts(monkeypatch, window):
    """Windows cut anywhere in a document of names full of separators,
    escaped quotes and backslashes, and still count only what is outside."""
    import random

    monkeypatch.setattr(rc, "_COUNT_WINDOW", window)
    rng = random.Random(window)
    alphabet = 'ab,:"\\ {}[]'
    names = ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, 12))) for _ in range(60)]
    doc = json.dumps({"entries": [{"path": n, "size": i, "meta": {n: [n, i]}} for i, n in enumerate(names)]})
    data = doc.encode()
    assert rc._structure_outside_strings(data) == _structure_by_hand(data)


def test_the_second_count_holds_no_piece_per_escape(monkeypatch):
    """A string of millions of separated escapes is one value, counted
    without a piece of the document held for each."""
    import tracemalloc

    monkeypatch.setattr(rc, "RESULT_VALUES_MAX", 10)
    data = b'{"a":"' + b",\\n" * 1_000_000 + b'","b":1}'
    tracemalloc.start()
    try:
        assert rc._value_count(data) == 5
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 4 * len(data)


@pytest.mark.parametrize("size", ["\u00b2", "1" * 21, "-1"])
def test_a_result_file_line_with_a_size_that_is_not_plain_digits_is_unreadable(size):
    line = f"{rc.RESULT_FILE_MARKER}{'0' * 64} {size}"
    with pytest.raises(rc.TransferRuntimeError, match="unreadable result file line"):
        rc._parse_result(line, cut=False)


@pytest.mark.asyncio
async def test_a_result_file_announced_past_the_ceiling_is_never_downloaded(monkeypatch):
    monkeypatch.setattr(rc, "RESULT_FILE_MAX", 16)
    data = gzip.compress(json.dumps({"entries": ["x" * 100]}).encode())
    sandbox = _file_sandbox(data, data)
    with pytest.raises(rc.TransferResultTooLarge):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    sandbox.adownload_file_bytes_capped.assert_not_awaited()


def _cut_line(n: int = 500) -> str:
    """The head of an inline result the exec's output cap cut."""
    return f"\n{rc.RESULT_MARKER}" + '{"entries":[{"path":"' + "a" * n


@pytest.mark.asyncio
async def test_a_runtime_from_before_result_files_is_replaced_when_its_answer_is_cut():
    """An old runtime ignores ``result_file`` and prints inline; once the cap
    cuts that, the current runtime is shipped and the op rerun through the file."""
    doc = {"entries": [], "whole_too_large": []}
    data = gzip.compress(json.dumps(doc).encode())
    sandbox = _file_sandbox(data, data, first=_ran(_cut_line(), truncated=True))
    out = await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert out == doc
    sandbox.runtime.upload_file.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["pull", "sweep", "unlink"])
async def test_an_op_that_changed_the_machine_is_not_run_again_for_a_cut_answer(op):
    """Run again it would find its own work done and answer otherwise, so the
    runtime is replaced for the next call and this one fails as too large."""
    sandbox = _exec_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=_ran(_cut_line(), truncated=True))
    with pytest.raises(rc.TransferResultTooLarge):
        await rc.run_transfer_op(sandbox, op, {"root": "/home/workspace"}, timeout_s=30)
    assert sandbox.runtime.exec.await_count == 1
    sandbox.runtime.upload_file.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_cancelled_decode_keeps_its_permit_until_its_thread_ends(monkeypatch):
    """The thread cannot be stopped, so the next decode waits for it rather
    than holding a second document in memory beside it."""
    import threading

    release = threading.Event()
    started = threading.Event()

    def _slow(data, expected):
        started.set()
        release.wait(5)
        return {"entries": []}

    monkeypatch.setattr(rc, "_decode_result_file", _slow)
    data = gzip.compress(b"{}")
    sandbox = _file_sandbox(data, data)
    sandbox.adownload_file_bytes_capped = AsyncMock(return_value=data)
    first = asyncio.ensure_future(rc._fetch_result_file(sandbox, "/r", _announced(data)))
    await asyncio.to_thread(started.wait, 5)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert rc._DECODING.locked()
    release.set()
    for _ in range(100):
        if not rc._DECODING.locked():
            break
        await asyncio.sleep(0.01)
    assert not rc._DECODING.locked()
    assert not rc._HOLDING.locked() and not rc._DECODES


@pytest.mark.asyncio
async def test_a_result_file_waits_for_room_before_it_is_downloaded(monkeypatch):
    """Passes queued behind a decode do not each hold a downloaded file, and
    one cancelled while it waits never downloads or decodes."""
    monkeypatch.setattr(rc, "_HOLDING", asyncio.Semaphore(1))
    decoded = MagicMock()
    monkeypatch.setattr(rc, "_decode_result_file", decoded)
    data = gzip.compress(b"{}")
    sandbox = _file_sandbox(data, data)
    sandbox.adownload_file_bytes_capped = AsyncMock(return_value=data)
    await rc._HOLDING.acquire()
    waiting = asyncio.ensure_future(rc._fetch_result_file(sandbox, "/r", _announced(data)))
    await asyncio.sleep(0.01)
    sandbox.adownload_file_bytes_capped.assert_not_awaited()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    rc._HOLDING.release()
    sandbox.adownload_file_bytes_capped.assert_not_awaited()
    decoded.assert_not_called()
    assert not rc._HOLDING.locked()


@pytest.mark.asyncio
async def test_a_decode_whose_caller_left_before_it_started_is_dropped(monkeypatch):
    """It waits behind another file's decode, and no one is left to answer."""
    monkeypatch.setattr(rc, "_DECODING", asyncio.Semaphore(1))
    decoded = MagicMock()
    monkeypatch.setattr(rc, "_decode_result_file", decoded)
    data = gzip.compress(b"{}")
    sandbox = _file_sandbox(data, data)
    sandbox.adownload_file_bytes_capped = AsyncMock(return_value=data)
    await rc._DECODING.acquire()
    waiting = asyncio.ensure_future(rc._fetch_result_file(sandbox, "/r", _announced(data)))
    for _ in range(100):
        if sandbox.adownload_file_bytes_capped.await_count:
            break
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.01)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    rc._DECODING.release()
    await asyncio.sleep(0.01)
    decoded.assert_not_called()
    assert not rc._HOLDING.locked() and not rc._DECODES


@pytest.mark.asyncio
@pytest.mark.parametrize("stdout", [_cut_line(), "noise\n"], ids=["cut-line", "no-line"])
async def test_an_answer_cut_twice_is_a_result_too_large_error(stdout):
    """Not a JSONDecodeError: the backup records why it failed."""
    sandbox = _exec_sandbox()
    sandbox.runtime.exec = AsyncMock(return_value=_ran(stdout, truncated=True))
    with pytest.raises(rc.TransferResultTooLarge, match="wsfiles_transfer scan: .*output cap"):
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    sandbox.runtime.upload_file.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_malformed_result_under_the_cap_is_a_runtime_error_not_too_large():
    sandbox = _exec_sandbox((f"{rc.RESULT_MARKER}" + "{nope\n", 0))
    with pytest.raises(rc.TransferRuntimeError) as info:
        await rc.run_transfer_op(sandbox, "scan", {"root": "/home/workspace"}, timeout_s=30)
    assert not isinstance(info.value, rc.TransferResultTooLarge)


def test_the_runtime_and_the_server_agree_on_the_result_file(tmp_path, capsys, monkeypatch):
    """The real runtime's announcement, read by the server's parser."""
    from harness.core.sandbox import wsfiles_transfer_runtime as rt

    monkeypatch.setattr(rt, "_RESULT_INLINE_MAX", 100)
    (tmp_path / "ws").mkdir()
    for i in range(10):
        (tmp_path / "ws" / f"f{i}").write_bytes(b"x")
    result_file = str(tmp_path / "out.result")
    spec = base64.b64encode(
        json.dumps({"root": str(tmp_path / "ws"), "result_file": result_file}).encode()
    ).decode()
    assert rt._main(["x", "scan", "--spec-b64", spec]) == 0
    announced = rc._parse_result(capsys.readouterr().out)
    assert isinstance(announced, rc._ResultFile)
    with open(result_file, "rb") as f:
        out = rc._decode_result_file(f.read(), announced)
    assert len(out["entries"]) == 10


def _announced(data: bytes) -> rc._ResultFile:
    return rc._ResultFile(hashlib.sha256(data).hexdigest(), len(data))


def test_a_result_file_that_inflates_past_the_ceiling_is_refused(monkeypatch):
    """A tampered runtime can announce a small gzip that inflates to
    gigabytes; the decode stops at the ceiling rather than inflating it."""
    monkeypatch.setattr(rc, "RESULT_DECODED_MAX", 64 * 1024)
    bomb = gzip.compress(b" " * (8 * 1024 * 1024))
    assert len(bomb) < 64 * 1024
    parsed = _parsed(monkeypatch)
    with pytest.raises(rc.TransferResultTooLarge, match="inflates past"):
        rc._decode_result_file(bomb, _announced(bomb))
    assert parsed == []


def test_a_result_file_inflating_to_exactly_the_ceiling_is_read(monkeypatch):
    doc = json.dumps({"entries": ["x" * 100]}).encode()
    monkeypatch.setattr(rc, "RESULT_DECODED_MAX", len(doc))
    data = gzip.compress(doc)
    assert rc._decode_result_file(data, _announced(data)) == {"entries": ["x" * 100]}


def test_a_cut_gzip_result_file_is_unreadable_not_too_large():
    data = gzip.compress(json.dumps({"entries": list(range(1000))}).encode())[:-12]
    with pytest.raises(rc.TransferRuntimeError) as info:
        rc._decode_result_file(data, _announced(data))
    assert not isinstance(info.value, rc.TransferResultTooLarge)


# --- multipart assembly -------------------------------------------------------

_SHA = "a" * 64


def _multipart_result(sent_sha256, parts=(1, 2, 3)):
    result = {"status": "ok", "etags": [[n, f"etag-{n}"] for n in parts]}
    if sent_sha256 is not None:
        result["sent_sha256"] = sent_sha256
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "status"),
    [
        (_multipart_result(_SHA), "ok"),
        # Parts are signed for length only: same-sized different bytes would
        # otherwise land under this digest's key.
        (_multipart_result("b" * 64), "changed"),
        (_multipart_result(None), "failed"),
        (_multipart_result(_SHA, parts=(1, 3)), "failed"),
    ],
    ids=["digest-matches", "sent-other-bytes", "no-sent-digest", "missing-part"],
)
async def test_multipart_assembles_only_the_digests_own_bytes(result, status):
    with (
        patch.object(blobs, "complete_multipart_upload", return_value=True) as complete,
        patch.object(blobs, "abort_multipart_upload", return_value=True) as abort,
        patch.object(blobs, "sha256_object", return_value=_SHA),
    ):
        settled = await blobs._settle_multipart(
            USER, {_SHA: ("upload-1", 3)}, {_SHA: result}
        )
    assert settled[_SHA]["status"] == status
    assert complete.called is (status == "ok")
    assert abort.called is (status != "ok")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held", "deleted", "error"),
    [
        ("b" * 64, True, "assembled object does not match its digest"),
        (None, False, "assembled object could not be read back"),
    ],
    ids=["forged-digest", "unreadable"],
)
async def test_an_assembled_object_counts_only_once_its_bytes_hash_to_the_digest(held, deleted, error):
    """The runtime's sent_sha256 is its own word; the store holds the truth."""
    with (
        patch.object(blobs, "complete_multipart_upload", return_value=True),
        patch.object(blobs, "abort_multipart_upload", return_value=True),
        patch.object(blobs, "sha256_object", return_value=held),
        patch.object(blobs, "delete_object", return_value=True) as delete,
    ):
        settled = await blobs._settle_multipart(
            USER, {_SHA: ("upload-1", 3)}, {_SHA: _multipart_result(_SHA)}
        )
    assert settled[_SHA]["status"] == "failed"
    assert settled[_SHA]["error"] == error
    assert delete.called is deleted


@pytest.mark.asyncio
async def test_a_file_too_large_for_one_put_is_withheld_when_the_store_will_not_split_it():
    huge = ScanEntry("data/huge.bin", "file", blobs.SINGLE_PUT_MAX_BYTES + 1, 1, 0o644, "c" * 64, None, True)
    small = ScanEntry("data/small.bin", "file", 10, 1, 0o644, "d" * 64, None, True)
    with (
        patch.object(blobs, "get_signed_upload_url", return_value=("https://store/x", {})),
        patch.object(blobs, "create_signed_multipart_upload", return_value=None),
    ):
        items, uploads, withheld = await blobs._sign_push_items(
            USER, WS, {"c" * 64: huge, "d" * 64: small}, expires=60, unlink_after=False
        )
    assert [i["sha256"] for i in items] == ["d" * 64]
    assert uploads == {}
    assert withheld["c" * 64]["status"] == "failed"


def test_a_row_of_unknown_size_is_pulled_as_unknown_not_as_empty():
    """Zero would admit it free of the runtime's byte budget and then fail its
    real bytes as a size mismatch; unknown is charged whole and checked by digest."""
    row = {"file_path": "old.bin", "kind": "file", "blob_sha256": "e" * 64, "file_size": None}
    assert restore._pull_item(row, url="https://store/x")["size"] is None
    assert restore._pull_item({**row, "file_size": 0}, url=None)["size"] == 0


class TestLiveDownloadLink:
    """The link is an optimization over the download route, which streams any
    size, so a file the export cannot store falls back rather than failing."""

    MOD = "src.server.services.persistence.download_link"
    WS = {"workspace_id": "ws-1", "user_id": "u-1"}

    def _entry(self, size: int) -> ScanEntry:
        return ScanEntry("big.bin", "file", size, 1, 0o644, "a" * 64, None, True)

    async def _link(self, size: int, *, cap, persisted, hashed=None):
        from src.server.services.persistence import download_link

        hashed = hashed or AsyncMock(return_value=self._entry(size))
        with (
            patch(f"{self.MOD}.is_storage_enabled", return_value=True),
            patch(f"{self.MOD}.get_file_locator", AsyncMock(return_value=None)),
            patch(f"{self.MOD}.hash_one_file", hashed),
            patch(f"{self.MOD}.scan_cap_bytes", return_value=cap),
            patch(f"{self.MOD}._persist_blobs", AsyncMock(return_value=persisted)) as push,
            patch(f"{self.MOD}._sign", AsyncMock(return_value="https://signed")),
        ):
            url = await download_link.live_download_link(
                self.WS, MagicMock(), "big.bin", layout=SandboxLayout()
            )
        return url, push

    @pytest.mark.asyncio
    async def test_file_the_route_can_serve_falls_back_when_the_export_fails(self):
        changed = UnsavedFile(path="big.bin", size=50 << 20, reason="changed")
        url, _ = await self._link(50 << 20, cap=None, persisted=([], [changed]))
        assert url is None

    @pytest.mark.asyncio
    async def test_relay_mode_falls_back_to_the_stream_without_exporting(self):
        url, push = await self._link(300 << 20, cap=256 << 20, persisted=([], []))
        assert url is None
        push.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_hash_that_raises_falls_back_without_exporting(self):
        failing = AsyncMock(side_effect=RuntimeError("transfer op timed out"))
        url, push = await self._link(50 << 20, cap=None, persisted=([], []), hashed=failing)
        assert url is None
        push.assert_not_awaited()
