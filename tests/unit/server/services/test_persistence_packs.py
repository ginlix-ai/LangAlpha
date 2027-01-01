"""Contracts for the pack set: small files stored as members of shared chunks.

Verified live first (2168 files into one 4.3 MB chunk; edit, restore, and
serve while stopped) against a real sandbox and bucket. These pin the
decisions: which files pack, when the set is rewritten, what a rejected
chunk does to the manifest, and how a restore or a read addresses a member.
"""

from __future__ import annotations

import asyncio
import hashlib
import random
import shutil
import subprocess
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest

from harness.core.paths import SandboxLayout
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox import wsfiles_transfer_runtime as rt
from src.server.services.persistence import backup, blobs, resolve, restore, runtime_call, transfer
from src.server.services.persistence.resolve import resolve_file_bytes
from src.server.services.persistence.transfer import PACK_CUTOFF, PACK_MAX_BYTES, SYNC_MARKER_NAME, ScanEntry, ScanResult
from src.server.database.workspace_file import micros_to_datetime
from tests.unit.server.services._no_db import NoDbConn
from tests.unit.server.services._persistence_fakes import (  # noqa: F401
    _capped,
    _rows,
    _transfer_mode_from_provider,
)


@pytest.fixture(autouse=True)
def _sync_lock():
    """``sync_to_db`` serializes on a Postgres advisory lock; there is no DB here."""

    @asynccontextmanager
    async def _lock(_workspace_id):
        yield NoDbConn()

    with patch.object(backup, "workspace_sync_lock", _lock):
        yield


WS = "ws-packs"
USER = "user-packs"
NS = 1_700_000_000_123_456_000
CLOCK = datetime(2026, 9, 3, 12, 0, 0, tzinfo=timezone.utc)

ROOT = "/workspace"
DIR_NAME = "packs-ab12"
LAYOUT = SandboxLayout.for_root(ROOT).for_workspace(DIR_NAME)
# Chunks are the machine's scratch, so every op that addresses one is rooted
# at the computer instead of at the folder its members came from.
MACHINE_LAYOUT = SandboxLayout.for_root(ROOT).for_workspace()


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


A, B, BIG = b"aaa", b"bbbbb", b"x" * (PACK_CUTOFF + 1)
CHUNK = _sha(A + B)


def _entry(path, data, mode=0o644, mtime_ns=NS):
    return ScanEntry(path, "file", len(data), mtime_ns, mode, _sha(data), None, False)


def _scan(*entries):
    return ScanResult(entries=list(entries), oversized=[], errors=[], hashed=len(entries), reused=0)


def _sandbox(provider="daytona"):
    sb = MagicMock()
    sb.working_dir = ROOT
    sb.config.sandbox.provider = provider
    # Every read hands back the bytes but the sync marker's, which is absent:
    # the folder is unrestored, as a restore finds it.
    sb.adownload_file_bytes = AsyncMock(
        side_effect=lambda path: None if path.endswith(SYNC_MARKER_NAME) else A + B
    )
    sb.adownload_file_bytes_capped = _capped(sb)
    return sb


def _chunk(members):
    """What the pack op reports for one chunk holding ``members`` in path order."""
    out, offset = [], 0
    for path, data in sorted(members):
        out.append({"path": path, "offset": offset, "size": len(data), "sha256": _sha(data)})
        offset += len(data)
    data = b"".join(d for _, d in sorted(members))
    return {"path": f"_internal/packs/chunk-{_sha(data)}", "sha256": _sha(data), "size": len(data), "members": out}


def _packed_meta(path, data, chunk=CHUNK, offset=0, mode="0644"):
    return {
        "kind": "file", "file_size": len(data), "content_hash": _sha(data), "mtime_ns": NS,
        "permissions": mode, "pack_sha256": chunk, "pack_offset": offset, "blob_sha256": None, "is_binary": False,
    }


@pytest.fixture
def db():
    def _ok(sandbox, items, *, layout=None):
        return {i["sha256"]: {"status": "ok"} for i in items}

    _upsert = AsyncMock(side_effect=lambda ws, rows, conn=None: len(rows))
    with (
        patch.object(backup, "manifest_clock", new=AsyncMock(return_value=CLOCK)),
        patch.object(backup, "get_file_metadata_for_sync", new=AsyncMock(return_value={})) as meta,
        patch.object(backup, "files_restore_incomplete", new=AsyncMock(return_value=False)),
        patch.object(backup, "delete_removed_files", new=AsyncMock(return_value=0)),
        patch.object(backup, "get_workspace_total_size", new=AsyncMock(return_value=0)),
        # The inline path writes its own batches from blobs; both names are
        # the same seam, so a test asserts on the rows, not on which module
        # carried them.
        patch.object(backup, "bulk_upsert_files", new=_upsert) as upsert,
        patch.object(blobs, "bulk_upsert_files", new=_upsert),
        patch.object(backup, "bulk_update_file_stamps", new=AsyncMock()),
        patch.object(backup, "is_storage_enabled", return_value=True),
        patch.object(backup, "workspace_owner", new=AsyncMock(return_value=USER)),
        patch.object(blobs, "registered_blobs", new=AsyncMock(return_value=set())) as registered,
        patch.object(blobs, "register_blobs", new=AsyncMock()) as register,
        patch.object(blobs, "get_signed_upload_url", return_value=("https://put", {})),
        patch.object(blobs, "push_direct", new=AsyncMock(side_effect=_ok)) as push,
        patch.object(blobs, "pack_direct", new=AsyncMock(return_value={"chunks": [_chunk([("a.txt", A), ("b.txt", B)])], "changed": []})) as pack,
        patch.object(backup, "scan_workspace", new=AsyncMock(return_value=_scan(_entry("a.txt", A), _entry("b.txt", B), _entry("big.bin", BIG)))) as scan,
    ):
        yield {"meta": meta, "upsert": upsert, "registered": registered, "register": register, "push": push, "pack": pack, "scan": scan}


# --- sync ---------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("allowance,together", [(len(A + B), 1), (2 * len(A + B), 2)])
async def test_backups_side_by_side_share_one_allowance_of_the_computers_disk(
    db, monkeypatch, allowance, together
):
    """Two that fit in turn must not run out of disk because they ran at once."""
    monkeypatch.setattr(blobs, "PACK_STAGE_MAX_BYTES", allowance)
    packing = most = 0
    packed = db["pack"].return_value

    async def pack(*_a, **_kw):
        nonlocal packing, most
        packing += 1
        most = max(most, packing)
        await asyncio.sleep(0.02)
        packing -= 1
        return packed

    db["pack"].side_effect = pack
    sandbox = _sandbox()
    await asyncio.gather(*(backup.sync_to_db(ws, sandbox, layout=LAYOUT) for ws in (WS, "ws-2")))
    assert most == together


@pytest.mark.asyncio
async def test_a_backup_uses_the_connection_that_holds_its_lock_for_the_registry(db, monkeypatch):
    """Backups side by side that each took a second one could wait on each other
    for the pool's last."""
    lock = NoDbConn()

    @asynccontextmanager
    async def held(_workspace_id):
        yield lock

    monkeypatch.setattr(backup, "workspace_sync_lock", held)
    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["push"].side_effect = None
    db["push"].return_value = {_sha(BIG): {"status": "unreachable"}}
    sandbox = _sandbox()
    sandbox.adownload_file_bytes = AsyncMock(return_value=BIG)
    with patch.object(blobs, "store_blob", new=AsyncMock()) as store:
        await backup.sync_to_db(WS, sandbox, layout=LAYOUT)
    store.assert_awaited_once()
    calls = [c for name in ("registered", "register") for c in db[name].await_args_list]
    calls += store.await_args_list
    assert calls
    assert all(call.kwargs["conn"] is lock for call in calls)


@pytest.mark.asyncio
async def test_a_backup_keeps_its_disk_allowance_between_its_runs(db, monkeypatch):
    """What a run failed to remove goes with the next one's pack, so another
    workspace let in between the two would stage beside it."""
    monkeypatch.setattr(blobs, "PACK_MAX_BYTES", 5)
    monkeypatch.setattr(blobs, "PACK_STAGE_MAX_BYTES", 5)
    order = []

    async def pack(_sandbox, items, **kw):
        order.append(kw["layout"])
        await asyncio.sleep(0)
        return {"chunks": [], "changed": [i["path"] for i in items]}

    db["pack"].side_effect = pack
    sandbox, other = _sandbox(), SandboxLayout.for_root(ROOT).for_workspace("other")
    await asyncio.gather(
        backup.sync_to_db(WS, sandbox, layout=LAYOUT),
        backup.sync_to_db("ws-2", sandbox, layout=other),
    )
    assert order == [LAYOUT, LAYOUT, other, other]


@pytest.mark.asyncio
async def test_files_at_or_below_the_cutoff_pack_and_larger_ones_go_per_object(db):
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)

    db["pack"].assert_awaited_once()
    members = db["pack"].await_args.args[1]
    assert members == [{"path": "a.txt", "sha256": _sha(A), "size": 3}, {"path": "b.txt", "sha256": _sha(B), "size": 5}]
    pushed = {i["path"]: i for c in db["push"].await_args_list for i in c.args[1]}
    assert pushed[f"_internal/packs/chunk-{CHUNK}"]["unlink"] is True
    assert pushed["big.bin"]["unlink"] is False
    rows = _rows(db)
    assert rows["a.txt"]["pack_sha256"] == CHUNK and rows["a.txt"]["pack_offset"] == 0
    assert rows["b.txt"]["pack_sha256"] == CHUNK and rows["b.txt"]["pack_offset"] == 3
    assert rows["a.txt"]["blob_sha256"] is None and rows["a.txt"]["content_text"] is None
    assert rows["a.txt"]["content_hash"] == _sha(A) and rows["a.txt"]["file_size"] == 3
    assert rows["big.bin"]["blob_sha256"] == _sha(BIG) and rows["big.bin"]["pack_sha256"] is None
    registered = {sha for c in db["register"].await_args_list for sha, _ in c.args[1]}
    assert registered == {CHUNK, _sha(BIG)}
    assert result.synced == 3 and result.errors == 0


@pytest.mark.asyncio
async def test_an_unchanged_pack_set_is_a_skip_without_the_pack_op(db):
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["pack"].assert_not_awaited()
    db["push"].assert_not_awaited()
    assert result.skipped == 2 and result.synced == 0


@pytest.mark.asyncio
async def test_a_moved_stamp_on_an_unchanged_member_refreshes_the_row_without_bytes(db):
    db["scan"].return_value = _scan(_entry("a.txt", A, mode=0o600), _entry("b.txt", B))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["pack"].assert_not_awaited()
    rows = _rows(db)
    assert set(rows) == {"a.txt"}
    assert rows["a.txt"]["permissions"] == "0600" and rows["a.txt"]["pack_sha256"] == CHUNK
    assert result.skipped == 2


@pytest.mark.asyncio
async def test_a_moved_stamp_is_left_unrecorded_while_pruning_is_withheld(db):
    """A restore that placed the file but failed its chmod leaves a moved
    stamp; recording it would make the wrong mode the one the retry restores."""
    backup.files_restore_incomplete.return_value = True
    db["scan"].return_value = _scan(_entry("a.txt", A, mode=0o600), _entry("b.txt", B))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["pack"].assert_not_awaited()
    db["upsert"].assert_not_awaited()
    assert result.skipped == 2


@pytest.mark.asyncio
async def test_one_changed_member_rewrites_the_whole_set(db):
    a2 = b"AAA"
    db["scan"].return_value = _scan(_entry("a.txt", a2), _entry("b.txt", B))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    db["pack"].return_value = {"chunks": [_chunk([("a.txt", a2), ("b.txt", B)])], "changed": []}
    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert [m["path"] for m in db["pack"].await_args.args[1]] == ["a.txt", "b.txt"]
    rows = _rows(db)
    assert rows["a.txt"]["pack_sha256"] == rows["b.txt"]["pack_sha256"] == _sha(a2 + B)


@pytest.mark.asyncio
async def test_a_member_that_left_rewrites_the_set(db):
    """The old chunk stays referenced by nothing, so the set must not keep pointing at it."""
    db["scan"].return_value = _scan(_entry("a.txt", A))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    db["pack"].return_value = {"chunks": [_chunk([("a.txt", A)])], "changed": []}
    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert [m["path"] for m in db["pack"].await_args.args[1]] == ["a.txt"]
    assert _rows(db)["a.txt"]["pack_sha256"] == _sha(A)


@pytest.mark.asyncio
async def test_a_member_absent_while_pruning_is_withheld_does_not_rewrite_the_set(db):
    """The flag keeps the absent file's row, and the file is expected back on
    the next restore. Repacking around it would repeat on every sync."""
    backup.files_restore_incomplete.return_value = True
    db["scan"].return_value = _scan(_entry("a.txt", A))
    db["meta"].return_value = {"a.txt": _packed_meta("a.txt", A), "b.txt": _packed_meta("b.txt", B, offset=3)}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["pack"].assert_not_awaited()
    db["push"].assert_not_awaited()
    assert result.skipped == 1 and result.synced == 0 and result.deleted == 0


@pytest.mark.asyncio
async def test_a_per_object_row_below_the_cutoff_joins_the_pack(db):
    """Rows stored per object before packs existed migrate on their next pass."""
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    db["meta"].return_value = {
        "a.txt": {**_packed_meta("a.txt", A), "pack_sha256": None, "pack_offset": None, "blob_sha256": _sha(A)},
        "b.txt": {**_packed_meta("b.txt", B), "pack_sha256": None, "pack_offset": None, "blob_sha256": _sha(B)},
    }
    await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    db["pack"].assert_awaited_once()
    rows = _rows(db)
    assert rows["a.txt"]["pack_sha256"] == CHUNK and rows["a.txt"]["blob_sha256"] is None


@pytest.mark.asyncio
async def test_a_chunk_the_store_rejected_withholds_its_members_rows(db):
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B), _entry("big.bin", BIG))
    db["push"].side_effect = lambda sb, items, layout=None: {
        i["sha256"]: {"status": "failed" if i["sha256"] == CHUNK else "ok"} for i in items
    }
    sb = _sandbox()
    with patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink:
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)
    rows = _rows(db)
    assert set(rows) == {"big.bin"}
    assert result.errors == 2 and result.synced == 1
    assert {(f.path, f.reason) for f in result.unsaved} == {("a.txt", "failed"), ("b.txt", "failed")}
    # Only a stored chunk leaves with its push; the next run needs the room.
    unlink.assert_awaited_once_with(sb, [f"_internal/packs/chunk-{CHUNK}"], layout=MACHINE_LAYOUT)


@pytest.mark.asyncio
async def test_a_pack_set_larger_than_one_run_is_packed_and_pushed_a_run_at_a_time(db):
    """Staged whole, a backup needed free disk for every small file at once, so
    a nearly full sandbox could never back up. Each run is pushed, and so off
    the disk, before the next one is packed."""
    files = {f"f{i}.txt": bytes([97 + i]) * 3 for i in range(5)}
    db["scan"].return_value = _scan(*(_entry(p, d) for p, d in files.items()))
    order = []

    def _pack(sandbox, members, *, layout=None, release=None):
        order.append(("pack", [m["path"] for m in members], release))
        run = [(m["path"], files[m["path"]]) for m in members]
        return {"chunks": [_chunk(run[i : i + 2]) for i in range(0, len(run), 2)], "changed": []}

    def _push(sandbox, items, *, layout=None):
        order.append(("push", len(items)))
        return {i["sha256"]: {"status": "ok"} for i in items}

    db["pack"].side_effect = _pack
    db["push"].side_effect = _push
    with patch.object(blobs, "PACK_MAX_BYTES", 6), patch.object(blobs, "PACK_STAGE_MAX_BYTES", 12):
        result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    first_run = [
        f"_internal/packs/chunk-{_sha(files['f0.txt'] + files['f1.txt'])}",
        f"_internal/packs/chunk-{_sha(files['f2.txt'] + files['f3.txt'])}",
    ]
    # The second run's pack is the one that makes sure the first run is gone.
    assert order == [
        ("pack", ["f0.txt", "f1.txt", "f2.txt", "f3.txt"], []),
        ("push", 2),
        ("pack", ["f4.txt"], first_run),
        ("push", 1),
    ]
    rows = _rows(db)
    assert rows["f3.txt"]["pack_sha256"] == _sha(files["f2.txt"] + files["f3.txt"])
    assert rows["f3.txt"]["pack_offset"] == 3
    assert rows["f4.txt"]["pack_sha256"] == _sha(files["f4.txt"])
    assert result.synced == 5 and result.errors == 0


@pytest.mark.asyncio
async def test_a_run_whose_push_raises_removes_its_chunks(db):
    """No later run's pack will release them, so they would hold the room the
    next backup needs until the age sweep."""
    def registered(user, digests, *, conn=None):
        if CHUNK in digests:
            raise RuntimeError("registry down")
        return set()

    db["registered"].side_effect = registered
    sb = _sandbox()
    with patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink:
        with pytest.raises(RuntimeError, match="registry down"):
            await backup.sync_to_db(WS, sb, layout=LAYOUT)
    unlink.assert_awaited_once_with(sb, [f"_internal/packs/chunk-{CHUNK}"], layout=MACHINE_LAYOUT)


@pytest.mark.asyncio
async def test_a_pack_that_raises_before_releasing_removes_the_last_runs_chunks(db):
    """Any of the first run's chunks a quiet removal missed would otherwise
    wait for the age sweep, since no later pack releases them."""
    files = {f"f{i}.txt": bytes([97 + i]) * 3 for i in range(3)}
    db["scan"].return_value = _scan(*(_entry(p, d) for p, d in files.items()))

    def _pack(sandbox, members, *, layout=None, release=None):
        if release:
            raise RuntimeError("sandbox exec failed")
        run = [(m["path"], files[m["path"]]) for m in members]
        return {"chunks": [_chunk(run[i : i + 2]) for i in range(0, len(run), 2)], "changed": []}

    db["pack"].side_effect = _pack
    sb = _sandbox()
    with (
        patch.object(blobs, "PACK_MAX_BYTES", 6),
        patch.object(blobs, "PACK_STAGE_MAX_BYTES", 6),
        patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=0)) as unlink,
    ):
        with pytest.raises(RuntimeError, match="sandbox exec failed"):
            await backup.sync_to_db(WS, sb, layout=LAYOUT)
    first_run = [f"_internal/packs/chunk-{_sha(files['f0.txt'] + files['f1.txt'])}"]
    unlink.assert_awaited_once_with(sb, first_run, layout=MACHINE_LAYOUT)


@pytest.mark.asyncio
async def test_a_run_cancelled_mid_push_removes_its_chunks(db):
    """A manual backup runs in its request, so a client dropping cancels it."""
    def push(sandbox, items, *, layout=None):
        if any(i["sha256"] == CHUNK for i in items):
            raise asyncio.CancelledError
        return {i["sha256"]: {"status": "ok"} for i in items}

    db["push"].side_effect = push
    sb = _sandbox()
    with patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink:
        with pytest.raises(asyncio.CancelledError):
            await backup.sync_to_db(WS, sb, layout=LAYOUT)
    unlink.assert_awaited_once_with(sb, [f"_internal/packs/chunk-{CHUNK}"], layout=MACHINE_LAYOUT)


@pytest.mark.asyncio
async def test_a_cut_runs_cleanup_is_not_waited_on_past_a_short_bound(db):
    """A sandbox that does not answer the unlink would hold a cut backup, and
    the stop behind it, past its own deadline: the cleanup is let go after a
    short wait and the cut goes on, the pack's age sweep taking the chunks."""
    def push(sandbox, items, *, layout=None):
        if any(i["sha256"] == CHUNK for i in items):
            raise asyncio.CancelledError
        return {i["sha256"]: {"status": "ok"} for i in items}

    async def unanswered(*_args, **_kwargs):
        await asyncio.Event().wait()

    db["push"].side_effect = push
    with (
        patch.object(blobs, "_CHUNK_UNLINK_WAIT_S", 0.1),
        patch.object(blobs, "unlink_direct", new=AsyncMock(side_effect=unanswered)),
    ):
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(backup.sync_to_db(WS, _sandbox(), layout=LAYOUT), 5)


def test_runs_pack_into_the_chunks_one_pass_over_the_whole_set_writes(tmp_path):
    """An unchanged chunk dedups against the registry only while the runs cut
    exactly where the pack op closes a chunk. Zero-length members included."""
    rng = random.Random(7)
    files = {f"d{i % 3}/f{i:03d}": rng.randbytes(rng.randint(0, 40)) for i in range(60)}
    for rel, data in files.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(data)
    entries = [_entry(p, d) for p, d in files.items()]

    def pack(run):
        members = [{"path": e.path, "sha256": e.sha256, "size": e.size} for e in run]
        spec = {"root": str(tmp_path), "out_dir": "_internal/packs", "max_bytes": 100, "members": members}
        return [c["sha256"] for c in rt.pack(spec)["chunks"]]

    runs = [pack(run) for run in blobs._pack_runs(entries, 100, 300)]
    assert len(runs) > 1 and all(len(chunks) <= 3 for chunks in runs)
    assert [sha for chunks in runs for sha in chunks] == pack(entries)


def test_a_second_attempt_at_a_pack_writes_over_the_first(tmp_path):
    """An attempt whose answer was cut left chunks no release names; the
    rerun of the same call takes its directory and leaves one set."""
    (tmp_path / "a.txt").write_bytes(b"one")
    spec = {
        "root": str(tmp_path),
        "pack_root": str(tmp_path),
        "op_dir": "op-" + "0" * 32,
        "max_bytes": 100,
        "members": [{"path": "a.txt", "sha256": _sha(b"one"), "size": 3}],
    }
    rt.pack(spec)
    (tmp_path / "a.txt").write_bytes(b"two")
    spec["members"] = [{"path": "a.txt", "sha256": _sha(b"two"), "size": 3}]
    rt.pack(spec)
    op = tmp_path / "_internal" / "packs" / spec["op_dir"]
    assert [f.name for f in op.iterdir()] == [f"chunk-{_sha(b'two')}"]
    # The lock goes with the pack that held it.
    assert [d.name for d in op.parent.iterdir()] == [spec["op_dir"]]


def test_a_pack_whose_directory_is_held_by_another_attempt_leaves_it_alone(tmp_path):
    """A retry after a cut stream must not wipe what the first, still running
    pack is writing; once that one is gone the rerun takes the directory."""
    import fcntl
    import os

    (tmp_path / "a.txt").write_bytes(b"one")
    spec = {
        "root": str(tmp_path),
        "pack_root": str(tmp_path),
        "op_dir": "op-" + "1" * 32,
        "max_bytes": 100,
        "members": [{"path": "a.txt", "sha256": _sha(b"one"), "size": 3}],
    }
    op = tmp_path / "_internal" / "packs" / spec["op_dir"]
    op.mkdir(parents=True)
    (op / "chunk-first").write_bytes(b"x")
    fd = os.open(str(op.parent / (spec["op_dir"] + ".lock")), os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        with pytest.raises(RuntimeError, match="still running"):
            rt.pack(spec)
        assert (op / "chunk-first").exists()
    finally:
        os.close(fd)
    rt.pack(spec)
    assert [f.name for f in op.iterdir()] == [f"chunk-{_sha(b'one')}"]


def test_a_lock_taken_on_a_file_since_replaced_is_not_trusted(tmp_path, monkeypatch):
    """The attempt it waited on unlinked the file and let go, and a third
    attempt has locked a new one at the path: the lock on the old one would
    let two attempts empty the directory at once."""
    import fcntl
    import os

    (tmp_path / "a.txt").write_bytes(b"one")
    spec = {
        "root": str(tmp_path),
        "pack_root": str(tmp_path),
        "op_dir": "op-" + "2" * 32,
        "max_bytes": 100,
        "members": [{"path": "a.txt", "sha256": _sha(b"one"), "size": 3}],
    }
    op = tmp_path / "_internal" / "packs" / spec["op_dir"]
    op.mkdir(parents=True)
    (op / "chunk-third").write_bytes(b"x")
    lock_path = str(op.parent / (spec["op_dir"] + ".lock"))
    real_flock = fcntl.flock
    third = []

    def flock(fd, how):
        if not third:
            os.unlink(lock_path)
            third.append(os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600))
            real_flock(third[0], fcntl.LOCK_EX | fcntl.LOCK_NB)
        return real_flock(fd, how)

    monkeypatch.setattr(rt.fcntl, "flock", flock)
    try:
        with pytest.raises(RuntimeError, match="still running"):
            rt.pack(spec)
        assert (op / "chunk-third").exists()
    finally:
        os.close(third[0])


def test_the_stale_sweep_leaves_a_pack_that_still_holds_its_lock(tmp_path):
    """A pack past the sweep's age is still writing while it holds its lock,
    so another pack's sweep leaves its directory and lock file; an old one
    nothing holds is still swept."""
    import fcntl
    import os
    import time

    (tmp_path / "a.txt").write_bytes(b"one")
    packs = tmp_path / "_internal" / "packs"
    packs.mkdir(parents=True)
    old = time.time() - rt._PACK_STALE_S - 60
    entries = {}
    for name in ("op-" + "3" * 32, "op-" + "4" * 32):
        (packs / name).mkdir()
        (packs / name / "chunk-x").write_bytes(b"x")
        (packs / (name + ".lock")).touch()
        entries[name] = (packs / name, packs / (name + ".lock"))
    for path in [p for pair in entries.values() for p in pair]:
        os.utime(path, (old, old))
    live, done = entries.values()
    fd = os.open(live[1], os.O_RDWR)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        rt.pack({
            "root": str(tmp_path),
            "pack_root": str(tmp_path),
            "op_dir": "op-" + "5" * 32,
            "max_bytes": 100,
            "members": [{"path": "a.txt", "sha256": _sha(b"one"), "size": 3}],
        })
        assert (live[0] / "chunk-x").exists() and live[1].exists()
        assert not done[0].exists() and not done[1].exists()
    finally:
        os.close(fd)


def _stale_pack(packs, name, *, lock=True):
    import os
    import time

    packs.mkdir(parents=True, exist_ok=True)
    (packs / name).mkdir()
    (packs / name / "chunk-x").write_bytes(b"x")
    old = time.time() - rt._PACK_STALE_S - 60
    os.utime(packs / name, (old, old))
    if lock:
        (packs / (name + ".lock")).touch()
        os.utime(packs / (name + ".lock"), (old, old))
    return packs / name, str(packs / (name + ".lock"))


def test_the_sweep_leaves_a_pack_that_locked_a_new_file_as_the_sweep_locked_the_old(
    tmp_path, monkeypatch
):
    """The sweep opened the old lock file; its holder unlinked it and let go,
    and a retry locked a new one at the path before the sweep's flock. The
    sweep holds the old file, which nothing locks, and must not take that
    for the retry's."""
    import fcntl
    import os

    op, lock_path = _stale_pack(tmp_path / "packs", "op-" + "6" * 32)
    real_flock = fcntl.flock
    retry = []

    def flock(fd, how):
        if not retry:
            os.unlink(lock_path)
            retry.append(os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600))
            real_flock(retry[0], fcntl.LOCK_EX | fcntl.LOCK_NB)
        return real_flock(fd, how)

    monkeypatch.setattr(rt.fcntl, "flock", flock)
    try:
        rt._sweep_stale(str(op.parent), rt._PACK_STALE_S, locked=True)
        assert (op / "chunk-x").exists() and os.path.exists(lock_path)
    finally:
        os.close(retry[0])


def test_the_sweep_holds_a_lock_even_where_no_lock_file_was(tmp_path, monkeypatch):
    """A pack let go and unlinked its lock, so none is there; a retry
    arriving while the sweep removes the directory finds it locked rather
    than writing into what is being removed."""
    op, lock_path = _stale_pack(tmp_path / "packs", "op-" + "7" * 32, lock=False)
    real_rmtree = rt._rmtree_quiet
    refused = []

    def rmtree(path):
        with pytest.raises(RuntimeError, match="still running"):
            rt._lock_op_dir(str(op.parent), op.name)
        refused.append(path)
        real_rmtree(path)

    monkeypatch.setattr(rt, "_rmtree_quiet", rmtree)
    rt._sweep_stale(str(op.parent), rt._PACK_STALE_S, locked=True)

    assert refused == [str(op)]
    assert not op.exists()
    assert not (op.parent / (op.name + ".lock")).exists()


def test_the_sweep_unlinks_a_stale_lock_file_once(tmp_path, monkeypatch):
    """Once the sweep unlinks a stale lock, a pack can lock a new file at the
    path; a second unlink would take that one, and a retry could then lock a
    third and empty the directory the pack is writing."""
    import fcntl
    import os

    packs = tmp_path / "packs"
    _, lock_path = _stale_pack(packs, "op-" + "9" * 32)
    rt._rmtree_quiet(str(packs / ("op-" + "9" * 32)))
    real_unlink = rt._unlink_quiet
    pack = []

    def unlink(path):
        real_unlink(path)
        if path == lock_path and not pack:
            pack.append(os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600))
            fcntl.flock(pack[0], fcntl.LOCK_EX | fcntl.LOCK_NB)

    monkeypatch.setattr(rt, "_unlink_quiet", unlink)
    try:
        rt._sweep_stale(str(packs), rt._PACK_STALE_S, locked=True)
        assert pack and os.path.exists(lock_path)
        assert os.fstat(pack[0]).st_ino == os.stat(lock_path).st_ino
    finally:
        os.close(pack[0])


def test_the_sweep_leaves_a_directory_a_pack_wrote_since_it_was_read(tmp_path, monkeypatch):
    """A retry wrote the directory again and let go between the sweep's
    first read and its lock: what it wrote waits for a push."""
    import os

    op, lock_path = _stale_pack(tmp_path / "packs", "op-" + "8" * 32)
    real_take = rt._take_lock

    def take(path):
        os.utime(op)
        return real_take(path)

    monkeypatch.setattr(rt, "_take_lock", take)
    rt._sweep_stale(str(op.parent), rt._PACK_STALE_S, locked=True)
    assert (op / "chunk-x").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("too_large", [True, False], ids=["cut", "file-did-not-check-out"])
async def test_a_pack_whose_answer_was_not_read_has_its_directory_removed(too_large):
    """The chunks are on the machine, but not the answer naming them."""
    from src.server.services.persistence import transfer
    from src.server.services.persistence.runtime_call import (
        TransferResultTooLarge,
        TransferRuntimeError,
    )

    error = TransferResultTooLarge("cut") if too_large else TransferRuntimeError("digest")
    sandbox = MagicMock()
    sandbox._exec_call = AsyncMock()
    with patch.object(
        transfer, "run_transfer_op", AsyncMock(side_effect=error)
    ) as op, pytest.raises(type(error)):
        await transfer.pack_direct(
            sandbox,
            [{"path": "a.txt", "sha256": _sha(b"one"), "size": 3}],
            layout=transfer.TransferRoots(workspace="/w/ws", root="/w"),
        )
    op_dir = op.await_args.args[2]["op_dir"]
    assert sandbox._exec_call.await_args.args[0] == f"rm -rf /w/_internal/packs/{op_dir}"


@pytest.mark.asyncio
async def test_members_that_changed_during_packing_count_as_errors(db):
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    db["pack"].return_value = {"chunks": [_chunk([("a.txt", A)])], "changed": ["b.txt"]}
    result = await backup.sync_to_db(WS, _sandbox(), layout=LAYOUT)
    assert set(_rows(db)) == {"a.txt"} and result.errors == 1
    assert [(f.path, f.reason) for f in result.unsaved] == [("b.txt", "changed")]


@pytest.mark.asyncio
async def test_storage_off_never_packs_a_few_files(db):
    db["scan"].return_value = _scan(_entry("a.txt", A))
    sb = _sandbox()
    sb.adownload_file_bytes = AsyncMock(return_value=A)
    with patch.object(backup, "is_storage_enabled", return_value=False):
        await backup.sync_to_db(WS, sb, layout=LAYOUT)
    db["pack"].assert_not_awaited()
    rows = _rows(db)
    assert rows["a.txt"]["content_text"] == "aaa" and rows["a.txt"]["pack_sha256"] is None


# --- no object storage: chunks only carry the bytes ---------------------------


class _Folder:
    """A project folder on disk, packed by the real op, its reads counted."""

    def __init__(self, tmp_path, files):
        self.root = tmp_path / DIR_NAME
        self.machine = tmp_path
        self.layout = SandboxLayout.for_root(str(tmp_path)).for_workspace(DIR_NAME)
        self.entries = []
        self.reads = []
        self.packed = []
        self.rows = {}
        for i, (path, data) in enumerate(files.items()):
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_bytes(data)
            self.entries.append(_entry(path, data, mode=0o600 + i % 8))

    async def pack(self, _sandbox, members, *, layout, release=None, max_bytes, op_dir, retries):
        self.packed.append(len(members))
        return rt.pack(
            {"root": layout.workspace, "pack_root": layout.root, "max_bytes": max_bytes, "op_dir": op_dir, "members": members, "release": release}
        )

    async def drop(self, _sandbox, op_dir, *, layout):
        shutil.rmtree(self.machine / "_internal/packs" / op_dir, ignore_errors=True)

    async def adownload_file_bytes_capped(self, path, cap):
        self.reads.append(path)
        try:
            with open(path, "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    async def upsert(self, _ws, rows, conn=None):
        self.rows.update({r["file_path"]: r for r in rows})
        return len(rows)

    @property
    def chunks_left(self):
        return [p for p in self.machine.glob("_internal/packs/**/*") if p.is_file()]

    async def persist(self, *, exact=False, **seams):
        """A pass that packs all it may, as over a slow link; ``_INLINE_PACK_WORTH_S`` says otherwise."""
        seams = {"pack_direct": self.pack, "drop_pack_dir": self.drop, "bulk_upsert_files": self.upsert, "_INLINE_PACK_WORTH_S": 0, **seams}
        with patch.multiple(blobs, **seams):
            return await blobs._persist_inline(WS, self, self.entries, layout=self.layout, conn=NoDbConn(), exact=exact)

    def stored(self):
        return {
            p: r["content_binary"] if r["is_binary"] else r["content_text"].encode() for p, r in self.rows.items()
        }


def _many(**extra):
    return {**{f"d{i % 3}/f{i:03d}.txt": f"file {i}\n".encode() for i in range(128)}, **extra}


@pytest.mark.asyncio
async def test_storage_off_reads_many_small_files_as_chunks(tmp_path):
    """One call per file is a minute of round trips to a computer across a
    network. The rows are the ones a read of each file would have written."""
    files = _many(**{"empty": b"", "-rf": b"x", " new\nline ": "\u65e5".encode(), "nul.txt": b"a\0b", "late.txt": b"a\xff", "p.png": b"text"})
    files["big.txt"] = BIG
    folder = _Folder(tmp_path, files)

    synced, unsaved = await folder.persist()

    assert (synced, unsaved) == (len(files), [])
    assert folder.stored() == files
    for e in folder.entries:
        row = folder.rows[e.path]
        assert (row["content_hash"], row["file_size"], row["permissions"]) == (e.sha256, e.size, f"{e.mode:04o}")
        assert row["pack_sha256"] is None and row["blob_sha256"] is None
    assert {p for p, r in folder.rows.items() if r["is_binary"]} == {"nul.txt", "late.txt", "p.png"}
    # Two batches of eight on their own, then one chunk, then the large file.
    assert len(folder.reads) == 18 and "/packs/" in folder.reads[16] and folder.reads[17].endswith("/big.txt")
    assert folder.chunks_left == []


@pytest.mark.asyncio
@pytest.mark.parametrize("exact", [False, True])
async def test_storage_off_reads_a_member_no_chunk_carried_on_its_own(tmp_path, exact):
    """A file that moved on since the scan is saved as it is now, outside a
    repository; one that is gone is ``changed``. Both as without a pack."""
    folder = _Folder(tmp_path, _many(edited=b"old", gone=b"g"))
    (folder.root / "edited").write_bytes(b"newer")
    (folder.root / "gone").unlink()

    synced, unsaved = await folder.persist(exact=exact)

    missed = {"gone", "edited"} if exact else {"gone"}
    assert {(f.path, f.reason) for f in unsaved} == {(p, "changed") for p in missed}
    assert synced == len(folder.entries) - len(missed) and set(folder.rows).isdisjoint(missed)
    if not exact:
        assert folder.stored()["edited"] == b"newer"
        assert folder.rows["edited"]["content_hash"] == _sha(b"newer")


@pytest.mark.asyncio
async def test_storage_off_a_file_no_row_can_describe_costs_no_other(tmp_path):
    """tmpfs, btrfs and zfs hold an mtime past the year 9999, and no row does."""
    folder = _Folder(tmp_path, _many())
    folder.entries[-1] = replace(folder.entries[-1], mtime_ns=300_000_000_000 * 10**9)

    synced, unsaved = await folder.persist()

    assert folder.packed and synced == len(folder.rows) == len(folder.entries) - 1
    assert [(f.path, f.reason) for f in unsaved] == [(folder.entries[-1].path, "failed")]


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ["pack", "download", "bytes"])
async def test_storage_off_a_pack_that_fails_costs_no_file(tmp_path, broken):
    """A full disk stops the pack where reading each file still works, and a
    chunk's bytes are checked before any becomes a row."""
    files = _many()
    folder = _Folder(tmp_path, files)
    read = folder.adownload_file_bytes_capped

    async def bad_chunk(path, cap):
        if "/packs/" not in path:
            return await read(path, cap)
        if broken == "download":
            raise FileOverCap(1)
        return bytes(len(await read(path, cap)))

    folder.adownload_file_bytes_capped = bad_chunk
    seams = {"pack_direct": AsyncMock(side_effect=RuntimeError("No space left on device"))} if broken == "pack" else {}

    assert await folder.persist(**seams) == (len(files), [])
    assert folder.stored() == files and folder.chunks_left == []
    if broken == "pack":
        # Once, with one retry: reading one by one is there to fall back on.
        (call,) = seams["pack_direct"].await_args_list
        assert call.kwargs["retries"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", [RuntimeError("the connection is closed"), asyncio.CancelledError()])
async def test_storage_off_a_write_that_is_cut_ends_the_pass_and_removes_its_chunks(tmp_path, cut):
    folder = _Folder(tmp_path, _many())
    staged = []

    async def upsert(ws, rows, conn=None):
        if folder.packed:
            staged.extend(folder.chunks_left)
            raise cut
        return await folder.upsert(ws, rows)

    with pytest.raises(type(cut)):
        await folder.persist(bulk_upsert_files=upsert)
    assert staged and folder.chunks_left == []


@pytest.mark.asyncio
async def test_storage_off_never_packs_where_a_read_costs_nothing(tmp_path):
    folder = _Folder(tmp_path, _many())
    await folder.persist(_INLINE_PACK_WORTH_S=blobs._INLINE_PACK_WORTH_S)
    assert folder.packed == [] and len(folder.reads) == len(folder.entries)


@pytest.mark.asyncio
@pytest.mark.parametrize("stages,packs", [(1, True), (20, False)])
async def test_storage_off_packs_only_when_reading_costs_more_than_its_stages(tmp_path, stages, packs):
    """128 files a slow read each. Large ones spend their time on bytes, which a chunk does not spare."""
    folder = _Folder(tmp_path, _many())
    read = folder.adownload_file_bytes_capped

    async def slow(path, cap):
        await asyncio.sleep(0.02)
        return await read(path, cap)

    folder.adownload_file_bytes_capped = slow
    size = sum(e.size for e in folder.entries)
    await folder.persist(_INLINE_PACK_WORTH_S=0.1, _INLINE_STAGE_BYTES=size // stages)
    assert bool(folder.packed) is packs and len(folder.rows) == 128


@pytest.mark.asyncio
async def test_storage_off_holds_a_small_chunk_and_stages_few(tmp_path):
    folder = _Folder(tmp_path, {f"f{i:03d}": bytes([i]) * 1000 for i in range(116)})
    most = []

    async def upsert(ws, rows, conn=None):
        most.append((sum(r["file_size"] for r in rows), len(folder.chunks_left)))
        return await folder.upsert(ws, rows)

    await folder.persist(_INLINE_CHUNK_BYTES=10_000, _INLINE_STAGE_BYTES=20_000, bulk_upsert_files=upsert)
    assert folder.packed == [20] * 5
    assert max(size for size, _ in most) == 10_000 and max(chunks for _, chunks in most) == 2
    assert len(folder.rows) == 116


@pytest.mark.asyncio
async def test_storage_off_the_next_scan_removes_what_a_lost_connection_left(tmp_path):
    """In the scan's own round trip, and by the server: a word of it in the
    runtime would change that file and with it retire every scan mark."""
    folder = _Folder(tmp_path, _many())
    await folder.persist(drop_pack_dir=AsyncMock())
    assert folder.chunks_left
    other = tmp_path / "_internal/packs/op-another"
    other.mkdir()
    ran = []

    async def execute(cmd, _timeout, **_):
        ran.append(cmd)
        done = subprocess.run(["sh", "-c", cmd], capture_output=True, text=True)
        return MagicMock(stdout=done.stdout, exit_code=done.returncode, stdout_truncated=False)

    sandbox = MagicMock(working_dir=str(tmp_path), _exec_call=execute)
    script = tmp_path / "_internal/src/wsfiles_transfer.py"
    script.parent.mkdir()
    shutil.copy(rt.__file__, script)

    async def scan(**kw):
        return await transfer.scan_workspace(sandbox, {}, max_file_bytes=None, layout=folder.layout, **kw)

    before = await scan()
    assert folder.chunks_left
    after = await scan(spent_packs=transfer.inline_pack_prefix(WS))
    assert folder.chunks_left == [] and other.is_dir()
    assert after.entries == before.entries and len(ran) == 2


# --- restore ------------------------------------------------------------------


def _row(path, data, *, pack=None, offset=None, blob=None, perms="0644"):
    return {
        "file_path": path, "kind": "file", "blob_sha256": blob, "pack_sha256": pack, "pack_offset": offset,
        "content_text": None, "content_binary": None, "is_binary": False, "permissions": perms,
        "symlink_target": None, "file_size": len(data), "content_hash": _sha(data),
        "sandbox_modified_at": micros_to_datetime(NS // 1000),
    }


@asynccontextmanager
async def _no_lock(_workspace_id, *, conn=None):
    yield conn


@asynccontextmanager
async def _no_hold(_workspace_id, *, wait_s):
    yield None


@pytest.fixture
def restore_db():
    with (
        patch.object(restore, "get_files_for_workspace", new=AsyncMock(return_value=[
            _row("a.txt", A, pack=CHUNK, offset=0, perms="0600"),
            _row("b.txt", B, pack=CHUNK, offset=3),
            _row("big.bin", BIG, blob=_sha(BIG)),
        ])) as rows,
        patch.object(restore, "set_files_restore_incomplete", new=AsyncMock()) as flag,
        patch.object(restore, "workspace_owner", new=AsyncMock(return_value=USER)),
        patch.object(restore, "get_signed_url", side_effect=lambda key, exp: f"https://get/{key}") as sign,
        patch.object(restore, "pull_direct", new=AsyncMock(return_value={})) as pull,
        patch.object(restore, "workspace_sync_lock", _no_lock),
        patch.object(restore, "hold_workspace_skill_sync", _no_hold),
    ):
        yield {"rows": rows, "flag": flag, "sign": sign, "pull": pull}


def _restore_sandbox(provider="daytona"):
    sb = _sandbox(provider)
    sb.acreate_directories = AsyncMock(return_value=True)
    sb.aupload_file_bytes = AsyncMock(return_value=True)
    return sb


@pytest.mark.asyncio
async def test_restore_pulls_a_pack_as_one_item_with_its_members(restore_db):
    restore_db["pull"].return_value = {"a.txt": {"status": "ok"}, "b.txt": {"status": "ok"}, "big.bin": {"status": "ok"}}
    result = await restore.restore_to_sandbox(WS, _restore_sandbox(), layout=LAYOUT)
    items = restore_db["pull"].await_args.args[1]
    packs = [i for i in items if i.get("kind") == "pack"]
    assert len(packs) == 1 and len(items) == 2
    pack = packs[0]
    assert pack["sha256"] == CHUNK and pack["url"] == f"https://get/blobs/{USER}/{CHUNK}" and pack["size"] == PACK_MAX_BYTES
    by_path = {m["path"]: m for m in pack["members"]}
    assert by_path["a.txt"] == {"path": "a.txt", "offset": 0, "size": 3, "sha256": _sha(A), "mode": 0o600, "mtime_ns": (NS // 1000) * 1000, "keep_existing": False}
    assert by_path["b.txt"]["offset"] == 3
    assert restore_db["sign"].call_count == 2  # one per chunk, one per object
    assert result == {"restored": 3, "errors": 0}
    # Raised before the first transfer, cleared only after a clean finish.
    assert [c.args for c in restore_db["flag"].await_args_list] == [(WS, True), (WS, False)]


RELAY_CHUNK = f"{LAYOUT.workspace}/.wsfiles-relay-{CHUNK}"


def _pack_calls(pull):
    return [c.args[1] for c in pull.await_args_list if any(i.get("file") for i in c.args[1])]


@pytest.mark.asyncio
async def test_restore_relays_an_unreachable_pack_as_one_upload(restore_db):
    """Direct pull unreachable: the chunk is uploaded whole, the per-object row
    goes to a staging name, and one placement op slices and moves both."""
    restore_db["pull"].side_effect = [
        {"a.txt": {"status": "unreachable"}, "b.txt": {"status": "unreachable"}, "big.bin": {"status": "unreachable"}},
        {"a.txt": {"status": "ok"}, "b.txt": {"status": "ok"}, "big.bin": {"status": "ok"}},
    ]
    sb = _restore_sandbox()
    fetched = {CHUNK: A + B, _sha(BIG): BIG}
    fetch = AsyncMock(side_effect=lambda uid, sha: fetched[sha])
    with (
        patch.object(restore, "fetch_blob", new=fetch),
        patch.object(resolve, "fetch_blob", new=fetch),
    ):
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    assert sorted(c.args[1] for c in fetch.await_args_list) == sorted([CHUNK, _sha(BIG)])
    uploads = {c.args[0]: c.args[1] for c in sb.aupload_file_bytes.await_args_list if not c.args[0].endswith(".file_sync_marker")}
    (staged,) = [p for p in uploads if p != RELAY_CHUNK]
    assert staged.startswith(f"{LAYOUT.workspace}/.wsfiles-relay-")
    assert uploads[staged] == BIG
    assert uploads[RELAY_CHUNK] == A + B
    (items,) = _pack_calls(restore_db["pull"])
    big = restore._pull_item(_row("big.bin", BIG, blob=_sha(BIG)), url=None)
    big.update({"file": staged.removeprefix(f"{LAYOUT.workspace}/"), "sha256": _sha(BIG)})
    assert items == [big, {
        "kind": "pack", "file": f".wsfiles-relay-{CHUNK}", "sha256": CHUNK, "size": 8,
        "members": [
            {"path": "a.txt", "offset": 0, "size": 3, "sha256": _sha(A), "mode": 0o600, "mtime_ns": (NS // 1000) * 1000, "keep_existing": False},
            {"path": "b.txt", "offset": 3, "size": 5, "sha256": _sha(B), "mode": 0o644, "mtime_ns": (NS // 1000) * 1000, "keep_existing": False},
        ],
    }]
    assert result == {"restored": 3, "errors": 0}


@pytest.mark.asyncio
async def test_relay_mode_never_uploads_members_one_by_one(restore_db):
    restore_db["pull"].return_value = {"a.txt": {"status": "ok"}, "b.txt": {"status": "ok"}, "big.bin": {"status": "ok"}}
    sb = _restore_sandbox("docker")
    fetched = {CHUNK: A + B, _sha(BIG): BIG}
    fetch = AsyncMock(side_effect=lambda uid, sha: fetched[sha])
    with (
        patch.object(restore, "fetch_blob", new=fetch),
        patch.object(resolve, "fetch_blob", new=fetch),
        patch.object(resolve, "fetch_blob_range", new=AsyncMock()) as ranged,
    ):
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    restore_db["sign"].assert_not_called()
    ranged.assert_not_awaited()
    assert fetch.await_count == 2
    uploads = {c.args[0] for c in sb.aupload_file_bytes.await_args_list}
    assert RELAY_CHUNK in uploads
    assert f"{LAYOUT.workspace}/.file_sync_marker" in uploads
    assert f"{LAYOUT.workspace}/big.bin" not in uploads and len(uploads) == 3
    assert result == {"restored": 3, "errors": 0}


@pytest.mark.asyncio
async def test_relay_mode_counts_a_member_the_runtime_rejects(restore_db):
    restore_db["rows"].return_value = [_row("a.txt", A, pack=CHUNK, offset=0), _row("b.txt", B, pack=CHUNK, offset=3)]
    restore_db["pull"].return_value = {"a.txt": {"status": "mismatch", "error": "got sha256=x"}, "b.txt": {"status": "ok"}}
    sb = _restore_sandbox("docker")
    with patch.object(restore, "fetch_blob", new=AsyncMock(return_value=A + B)):
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    assert result == {"restored": 1, "errors": 1}
    # Raised up front and never cleared: the sandbox is a partial mirror.
    assert [c.args for c in restore_db["flag"].await_args_list] == [(WS, True)]


@pytest.mark.asyncio
async def test_relay_mode_fails_every_member_when_the_chunk_upload_fails(restore_db):
    restore_db["rows"].return_value = [_row("a.txt", A, pack=CHUNK, offset=0), _row("b.txt", B, pack=CHUNK, offset=3)]
    sb = _restore_sandbox("docker")
    sb.aupload_file_bytes = AsyncMock(return_value=False)
    with patch.object(restore, "fetch_blob", new=AsyncMock(return_value=A + B)):
        result = await restore.restore_to_sandbox(WS, sb, layout=LAYOUT)
    restore_db["pull"].assert_not_awaited()
    assert result == {"restored": 0, "errors": 2}


# --- reads --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resolver_reads_a_packed_row_by_range():
    with patch.object(resolve, "fetch_blob_range", new=AsyncMock(return_value=B)) as ranged:
        assert await resolve_file_bytes(_row("b.txt", B, pack=CHUNK, offset=3), user_id=USER) == B
    ranged.assert_awaited_once_with(USER, CHUNK, 3, 5, expected_sha256=_sha(B))


@pytest.mark.asyncio
async def test_resolver_serves_a_zero_length_member_without_a_request():
    """An empty range is not a valid HTTP range; the store layer answers it locally."""
    from src.utils.storage import s3_compatible

    with patch.object(s3_compatible, "_get_range_client", side_effect=AssertionError("no request")):
        assert s3_compatible.get_bytes_range("blobs/x", 0, 0) == b""


@pytest.mark.asyncio
async def test_a_chunk_the_sandbox_could_not_upload_is_relayed_out_of_the_sandbox(db):
    """The relay's only source for a chunk's bytes is the sandbox's own copy, so
    the runtime has to keep a chunk whose push failed. Deleting it on every push
    left the fallback downloading a file that was no longer there."""
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B), _entry("big.bin", BIG))
    db["push"].side_effect = lambda sb, items, layout=None: {
        i["sha256"]: {"status": "unreachable" if i["sha256"] == CHUNK else "ok"} for i in items
    }
    sb = _sandbox()
    with (
        patch.object(blobs, "store_blob", new=AsyncMock()) as store,
        patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink,
    ):
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)
    chunk_path = f"_internal/packs/chunk-{CHUNK}"
    # At the computer root, not inside the folder whose files it holds.
    sb.adownload_file_bytes.assert_awaited_once_with(f"{ROOT}/{chunk_path}")
    store.assert_awaited_once_with(USER, CHUNK, A + B, conn=ANY)
    # What the runtime kept, the server removes once it has the bytes.
    unlink.assert_awaited_once_with(sb, [chunk_path], layout=MACHINE_LAYOUT)
    assert _rows(db)["a.txt"]["pack_sha256"] == CHUNK
    assert result.errors == 0


@pytest.mark.asyncio
async def test_relay_rejects_bytes_whose_length_disagrees_with_the_scan(db):
    """The scan stats before it hashes, so a file that grew in between carries
    the new digest with the old length. Relay checks both; a row published with
    a length its blob does not have would fail every later restore of it."""
    db["scan"].return_value = _scan(_entry("big.bin", BIG))
    sb = _sandbox("docker")
    sb.adownload_file_bytes = AsyncMock(return_value=BIG + b"!")
    with patch.object(blobs, "store_blob", new=AsyncMock()) as store:
        result = await backup.sync_to_db(WS, sb, layout=LAYOUT)
    store.assert_not_awaited()
    db["upsert"].assert_not_awaited()
    assert result.errors == 1


@pytest.mark.asyncio
async def test_a_chunk_the_registry_already_holds_is_removed_without_a_push(db):
    """Nothing pushes a dedup hit, so nothing downstream would unlink it."""
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    db["registered"].return_value = {CHUNK}
    sb = _sandbox()
    with patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink:
        await backup.sync_to_db(WS, sb, layout=LAYOUT)
    db["push"].assert_not_awaited()
    unlink.assert_awaited_once_with(
        sb, [f"_internal/packs/chunk-{CHUNK}"], layout=MACHINE_LAYOUT
    )
    assert _rows(db)["a.txt"]["pack_sha256"] == CHUNK


@pytest.mark.asyncio
async def test_relayed_chunks_are_removed_from_the_sandbox(db):
    """Only the direct push unlinks in the runtime; a relayed chunk needs an explicit removal."""
    db["scan"].return_value = _scan(_entry("a.txt", A), _entry("b.txt", B))
    sb = _sandbox("docker")
    sb.adownload_file_bytes = AsyncMock(return_value=A + B)
    with (
        patch.object(blobs, "store_blob", new=AsyncMock()) as store,
        patch.object(blobs, "unlink_direct", new=AsyncMock(return_value=1)) as unlink,
    ):
        await backup.sync_to_db(WS, sb, layout=LAYOUT)
    db["push"].assert_not_awaited()
    store.assert_awaited_once_with(USER, CHUNK, A + B, conn=ANY)
    unlink.assert_awaited_once_with(
        sb, [f"_internal/packs/chunk-{CHUNK}"], layout=MACHINE_LAYOUT
    )
    assert _rows(db)["a.txt"]["pack_sha256"] == CHUNK


@pytest.mark.asyncio
async def test_storage_off_a_scan_makes_room_before_it_gives_up_on_a_full_disk(tmp_path):
    """The spec of a large project is a file, which chunks left behind can leave no room for."""
    folder = _Folder(tmp_path, _many())
    await folder.persist(drop_pack_dir=AsyncMock())
    ran, script = [], tmp_path / "_internal/src/wsfiles_transfer.py"
    script.parent.mkdir()
    shutil.copy(rt.__file__, script)

    async def upload(data, path, **_):
        if folder.chunks_left:
            raise OSError("No space left on device")
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_bytes(data)

    async def execute(cmd, _timeout, **_):
        ran.append(cmd)
        done = subprocess.run(["sh", "-c", cmd], capture_output=True, text=True)
        return MagicMock(stdout=done.stdout, exit_code=done.returncode, stdout_truncated=False)

    sandbox = MagicMock(working_dir=str(tmp_path), _exec_call=execute, _upload_call=upload)
    with patch.object(runtime_call, "INLINE_SPEC_LIMIT", 0):
        scan = await transfer.scan_workspace(
            sandbox, {}, max_file_bytes=None, layout=folder.layout, spent_packs=transfer.inline_pack_prefix(WS)
        )
    assert len(scan.entries) >= len(folder.entries) and len(ran) == 2


def test_storage_off_each_pass_stages_in_a_folder_of_its_own():
    """The removal of one pass's chunks can land after the next pass began."""
    one, two = transfer.inline_pack_dir(WS), transfer.inline_pack_dir(WS)
    assert one != two and rt._OP_DIR_NAME.fullmatch(one)
    assert one.startswith(transfer.inline_pack_prefix(WS)) and two.startswith(transfer.inline_pack_prefix(WS))
    assert not transfer.inline_pack_dir("another").startswith(transfer.inline_pack_prefix(WS))


@pytest.mark.asyncio
async def test_storage_off_files_that_changed_are_read_a_few_at_a_time(tmp_path):
    """Each may have grown to the most a file may weigh since its scan."""
    folder = _Folder(tmp_path, _many())
    for e in folder.entries[16:]:
        (folder.root / e.path).write_bytes(b"grown")
    read, now, most = folder.adownload_file_bytes_capped, 0, []

    async def counted(path, cap):
        nonlocal now
        now += 1
        most.append(now)
        await asyncio.sleep(0)
        now -= 1
        return await read(path, cap)

    folder.adownload_file_bytes_capped = counted
    synced, unsaved = await folder.persist()
    assert (synced, unsaved) == (128, [])
    assert max(most[:16]) == blobs.RELAY_CONCURRENCY
    assert max(most[16:]) == blobs.INPROCESS_MAX_INFLIGHT_BYTES // blobs.INLINE_MAX_BYTES
