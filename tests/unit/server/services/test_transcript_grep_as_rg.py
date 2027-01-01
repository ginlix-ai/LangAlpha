"""A Grep inside a mounted computer's transcripts, answered by the server.

Through the mount each file costs a paced request, so the server runs the
search's rg over the rows. Each search here runs both over the rows and on
disk, and what the server cannot answer is left to the sandbox.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.core.sandbox import files
from harness.core.sandbox.livefs_mount import TranscriptSearch
from harness.core.sandbox.runtime import ExecResult
from harness.core.sandbox.sandbox import Sandbox
from src.server.database import thread_transcripts as db
from src.server.services.livefs import history_files, mount, transcript_rg
from src.server.services.livefs.history_files import ComputerHistory
from tests.unit.sandbox_call_fakes import with_call_helpers

needs_rg = pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")

WS = "ws-1"
STORED = {
    "aaaa0001/turn_0001.jsonl": '{"role": "user", "n": 1}\nNVDA rose 12.5%\n\nend\n',
    "aaaa0001/turn_0002.jsonl": "nvda\r\n“NVDA” € 营收 rose\u2028x NVDA\nlast NVDA",
    "bbbb0002/turn_0001.jsonl": "one\ntwo NVDA NVDA\nthree\nfour\nfive NVDA\nsix\nseven\n",
    "bbbb0002/subagents/x/turn_0001.jsonl": f"{'p' * 900}NVDA{'q' * 900}\n٣ digits 3\n",
    "bbbb0002/notes.md": "NVDA (note)\n\n\n",
    "cccc0003/turn_0001.jsonl": "nothing here\n",
}


@pytest.fixture
def computer(tmp_path, monkeypatch):
    """``STORED`` as rows and, behind a link as the mount lays it, on disk;
    ``ran`` holds the commands that reached the sandbox."""
    root = tmp_path / "root"
    folder = root / "Home"
    (folder / ".agents").mkdir(parents=True)
    served = tmp_path / "mnt"
    listed = []
    for name, text in STORED.items():
        (served / name).parent.mkdir(parents=True, exist_ok=True)
        (served / name).write_bytes(text.encode())
        short_id, _, path = name.partition("/")
        listed.append(
            db.ListedFile(f"t-{short_id}", short_id, path, name, len(text.encode()), "u-1")
        )
    (folder / ".agents" / "transcripts").symlink_to(served)

    async def tree(workspace_id, short_id, limit, *, newest_first, scope):
        assert workspace_id == WS and scope is db.ON_COMPUTER
        return [f for f in listed if short_id in (None, f.short_id)]

    async def contents(batch):
        return {f: STORED[f.sha256].encode() for f in batch}

    monkeypatch.setattr(db, "list_transcript_tree", tree)
    monkeypatch.setattr(db, "load_transcript_contents", contents)
    history = ComputerHistory("c-1", [(WS, "Home")], user_id="u-1")
    monkeypatch.setattr(mount, "computer_history", AsyncMock(return_value=history), raising=False)

    ran: list[str] = []

    async def exec_read(command: str, timeout: int = 60):
        ran.append(command)
        done = await asyncio.to_thread(
            subprocess.run, ["/bin/sh", "-c", command],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=root, env=dict(os.environ),
        )
        return ExecResult(stdout=done.stdout.decode(), stderr="", exit_code=done.returncode)

    async def call(fn, *args, retry_policy=None, total_timeout=None, **kwargs):
        return await fn(*args, **kwargs)

    sandbox = with_call_helpers(SimpleNamespace(
        _wait_ready=AsyncMock(),
        config=SimpleNamespace(filesystem=SimpleNamespace(enable_path_validation=False)),
        _work_dir=str(root),
        # As the real one has it: a fake attribute once hid that no search got here.
        layout=Sandbox.layout.fget(SimpleNamespace(_work_dir=str(root))),
        _normalize_search_path=lambda p: str(folder) if p == "." else str(folder / p),
        runtime=SimpleNamespace(exec_read=exec_read, exec_deadline_s=lambda t: t),
        _runtime_call=call,
    ))
    tracker = SimpleNamespace(
        starting=lambda: False,
        serving=lambda _: True,
        serves=lambda _, workspace_id: workspace_id == WS,
    )
    handle = mount.Handle("c-1", tracker, sandbox, serve=None, link=None, renew=None)

    async def both(pattern, path=".agents/transcripts", mode="files_with_matches", **options):
        """The search with the mount's handle, whether it ran rg, and rg's own."""
        sandbox.livefs = handle
        ran.clear()
        found = await files.agrep_content(sandbox, pattern, path, mode, **options)
        used_rg = bool(ran)
        sandbox.livefs = None
        return found, used_rg, await files.agrep_content(sandbox, pattern, path, mode, **options)

    return SimpleNamespace(both=both, tracker=tracker, folder=folder)


def _by_file(found) -> dict[str | None, list[str]]:
    """A search's entries by file, each file's in order: rg walks files side
    by side, so it promises no order between them."""
    grouped: dict[str | None, list[str]] = {}
    for entry in found.entries:
        grouped.setdefault(getattr(entry, "path", None), []).append(str(entry))
    if None in grouped:
        grouped[None].sort()
    return grouped


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["files_with_matches", "count", "content"])
@pytest.mark.parametrize(
    "pattern",
    [
        "NVDA", "营收", r"12\.5%", "(?:user|two) ?", "^NVDA", "NVDA$", r"\d", r"rose\s", "[^a-z]",
        '"n": [0-9]+', "zzz", ".", r"\(note\)", "x.*NVDA",
        r"\bNVDA\b", r"\w+", "x*", "(?i)nvda", "[[:alpha:]]", "É", ".*a.{100}", "N" * 201,
        # Neither an option nor a program to run.
        "-l", "--pre=/bin/false",
    ],
)
@pytest.mark.parametrize(
    "options",
    [
        {}, {"case_insensitive": True}, {"glob": "turn_0001*"}, {"glob": "!*.md"},
        {"glob": "aaaa*"}, {"glob": "!bbbb0002"}, {"path": ".agents/transcripts/bbbb0002"},
        {"multiline": True}, {"type": "md"}, {"glob": ".agents/transcripts/aaaa*/**"},
        {"glob": "*.{md,txt}"}, {"glob": "/Home/**"}, {"lines_context": 1}, {"lines_before": 2, "lines_after": 1, "show_line_numbers": False},
    ],
    ids=str,
)
async def test_the_server_answers_as_rg_does(computer, mode, pattern, options):
    found, used_rg, by_rg = await computer.both(pattern, mode=mode, **options)

    assert not used_rg
    assert _by_file(found) == _by_file(by_rg)
    assert found.cut_after is by_rg.cut_after is None


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["files_with_matches", "count", "content"])
async def test_pages_join_up_to_the_whole_answer(computer, mode):
    whole, _, by_rg = await computer.both("NVDA", mode=mode)
    pages = []
    for offset in range(0, len(whole.entries) + 2, 2):
        page, used_rg, _ = await computer.both("NVDA", mode=mode, head_limit=2, offset=offset)
        assert not used_rg
        pages += page.entries

    assert pages == whole.entries
    assert sorted(map(str, pages)) == sorted(map(str, by_rg.entries))


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pattern", "options"),
    [
        # What rg reports itself.
        ("(", {}), ("a{", {}),
        ("NVDA", {"glob": "{a"}), ("NVDA", {"type": "nope"}),
        ("NVDA", {"path": ".agents/transcripts/dddd0004"}),
        # One file is one request.
        ("NVDA", {"path": ".agents/transcripts/aaaa0001/turn_0001.jsonl"}),
        # Beyond the one folder.
        ("NVDA", {"path": ".agents"}), ("NVDA", {"path": "."}),
        # A filter that reads as an option.
        ("NVDA", {"glob": "--pre=cat"}), ("NVDA", {"type": "--pre=cat"}),
    ],
    ids=str,
)
async def test_a_search_the_server_cannot_answer_runs_in_the_sandbox(computer, pattern, options):
    found, used_rg, by_rg = await computer.both(pattern, **options)

    assert used_rg
    assert _by_file(found) == _by_file(by_rg)


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("glob", "here"),
    [("*.jsonl", True), ("**/turn_0001*", True), ("!*.md", True), ("*/*.jsonl", False),
     ("!/dev/**", False), ("{root}/Home/**", False), ("!**/dev/**", False)],
)
async def test_a_filter_from_another_folder_means_what_it_does_in_the_sandbox(computer, glob, here):
    root = computer.folder.parent
    (root / "Other").mkdir()
    glob = glob.replace("{root}", str(root))

    found, used_rg, by_rg = await computer.both("NVDA", glob=glob, folder=str(root / "Other"))

    assert used_rg is not here
    assert _by_file(found) == _by_file(by_rg)


@needs_rg
@pytest.mark.asyncio
async def test_a_chat_made_private_while_a_search_waits_its_turn_is_not_read(computer, monkeypatch):
    turn = asyncio.Semaphore(0)
    monkeypatch.setattr(history_files, "_AS_RG", turn)
    waiting = asyncio.create_task(computer.both("NVDA"))
    await asyncio.sleep(0.1)
    listed = await db.list_transcript_tree(WS, None, 0, newest_first=True, scope=db.ON_COMPUTER)
    left = [f for f in listed if f.short_id != "aaaa0001"]
    monkeypatch.setattr(db, "list_transcript_tree", AsyncMock(return_value=left))
    turn.release()

    found, used_rg, _ = await waiting

    assert not used_rg and found.entries
    assert not any("aaaa0001" in str(e) for e in found.entries)


@needs_rg
@pytest.mark.asyncio
async def test_rg_runs_where_the_mount_does_not_serve_the_folder(computer):
    computer.tracker.serves = lambda *_: False

    _, used_rg, _ = await computer.both("NVDA")

    assert used_rg


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize("failing", ["rows", "limit", "limit of a page", "folders", "output", "one output", "rg", "no rg", "turn", "storage", "listing", "listing cut", "one file"])
async def test_a_search_that_cannot_finish_runs_rg(computer, monkeypatch, failing):
    options = {}
    if failing == "rows":
        monkeypatch.setattr(db, "load_transcript_contents", AsyncMock(side_effect=OSError))
    elif failing == "limit":
        monkeypatch.setattr(history_files, "_SEARCH_BYTES", 40)
    elif failing == "limit of a page":
        monkeypatch.setattr(history_files, "_SEARCH_BYTES", 40)
        options["head_limit"] = 1000
    elif failing == "folders":
        async def slow(_):
            await asyncio.sleep(5)

        monkeypatch.setattr(mount, "computer_history", slow)
        monkeypatch.setattr(mount, "_TRANSCRIPT_SEARCH_S", 0.05)
    elif failing == "output":
        monkeypatch.setattr(history_files, "_AS_RG_CHARS", 40)
    elif failing == "one output":
        monkeypatch.setattr(transcript_rg, "_MAX_OUTPUT_BYTES", 40)
    elif failing == "rg":
        monkeypatch.setattr(history_files, "run_rg", Mock(side_effect=transcript_rg.RgFailed))
    elif failing == "no rg":
        monkeypatch.setattr(transcript_rg.shutil, "which", lambda _: None)
    elif failing == "listing":
        async def slow(*_, **__):
            await asyncio.sleep(5)

        monkeypatch.setattr(db, "list_transcript_tree", slow)
        monkeypatch.setattr(mount, "_TRANSCRIPT_SEARCH_S", 0.05)
    elif failing == "listing cut":
        # Fewer than the limit are in the folder searched, which hides the cut.
        monkeypatch.setattr(history_files, "_MAX_FILES", len(STORED))
        options["path"] = ".agents/transcripts/bbbb0002/subagents"
        monkeypatch.setattr(db, "list_transcript_tree", AsyncMock(return_value=await db.list_transcript_tree(WS, None, 0, newest_first=True, scope=db.ON_COMPUTER)))
    elif failing == "one file":
        monkeypatch.setattr(history_files, "_AS_RG_FILE_BYTES", 40)
    elif failing == "storage":
        # Hangs for as long as the search waits, so only its deadline ends it.
        async def hangs(*_):
            await asyncio.wait_for(asyncio.Event().wait(), 5)

        monkeypatch.setattr(db, "load_transcript_contents", AsyncMock(return_value={}))
        monkeypatch.setattr(history_files, "blob_bytes", hangs)
        monkeypatch.setattr(mount, "_TRANSCRIPT_SEARCH_S", 0.05)
    else:
        monkeypatch.setattr(history_files, "_AS_RG", asyncio.Semaphore(0))
        monkeypatch.setattr(mount, "_TRANSCRIPT_SEARCH_S", 0.05)

    began = time.monotonic()
    found, used_rg, by_rg = await computer.both("NVDA", **options)

    assert used_rg and time.monotonic() - began < 4
    assert _by_file(found) == _by_file(by_rg)


@needs_rg
@pytest.mark.asyncio
async def test_a_page_that_fills_is_answered_from_a_folder_past_the_limit(computer, monkeypatch):
    whole, _, _ = await computer.both("NVDA")
    monkeypatch.setattr(history_files, "_AS_RG_BATCH_BYTES", 1)
    monkeypatch.setattr(history_files, "_SEARCH_BYTES", sum(len(t.encode()) for t in STORED.values()) - 1)

    page, used_rg, _ = await computer.both("NVDA", head_limit=1)

    assert not used_rg and page.entries == whole.entries[:1]


@needs_rg
@pytest.mark.asyncio
async def test_a_search_too_slow_to_finish_runs_rg_without_waiting_out_its_limit(computer, monkeypatch):
    async def slow(batch):
        await asyncio.sleep(0.6)
        return {f: STORED[f.sha256].encode() for f in batch}

    monkeypatch.setattr(db, "load_transcript_contents", slow)
    monkeypatch.setattr(history_files, "_AS_RG_BATCH_BYTES", 1)
    monkeypatch.setattr(mount, "_TRANSCRIPT_SEARCH_S", 3.0)
    began = time.monotonic()

    found, used_rg, by_rg = await computer.both("NVDA")

    assert used_rg and time.monotonic() - began < 2.5
    assert _by_file(found) == _by_file(by_rg)


@needs_rg
def test_rg_stops_when_its_time_is_up_and_leaves_nothing_behind(tmp_path, monkeypatch):
    monkeypatch.setattr(transcript_rg, "_SHM", str(tmp_path))
    search = TranscriptSearch((), ".*a.*b.*c.*d", "/t", "/", "files_with_matches")
    many = [(f"/t/{n}.jsonl", b"abc" * 700_000) for n in range(20)]
    began = time.monotonic()

    with pytest.raises(transcript_rg.RgFailed):
        transcript_rg.run_rg(search, many, 0.0, transcript_rg.Stop())

    assert time.monotonic() - began < 5
    assert not list(tmp_path.iterdir())


@needs_rg
@pytest.mark.asyncio
async def test_a_cancelled_search_stops_its_thread_before_its_turn_is_another_s(computer, monkeypatch, tmp_path):
    gate, writing = asyncio.Semaphore(1), threading.Event()
    monkeypatch.setattr(history_files, "_AS_RG", gate)
    monkeypatch.setattr(transcript_rg, "_SHM", str(tmp_path))
    spawned = Mock(side_effect=subprocess.Popen)
    monkeypatch.setattr(transcript_rg.subprocess, "Popen", spawned)
    inside = transcript_rg._inside

    def slow(path):
        writing.set()
        time.sleep(0.2)
        inside(path)

    monkeypatch.setattr(transcript_rg, "_inside", slow)
    search = asyncio.create_task(computer.both("NVDA"))
    while not writing.is_set():
        await asyncio.sleep(0.01)

    search.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(search, 1)

    assert not gate.locked() and not spawned.called
    assert not [f for f in tmp_path.iterdir() if f.name.startswith("transcripts-")]


@needs_rg
def test_a_search_that_is_stopped_ends_its_rg(tmp_path, monkeypatch):
    slow = tmp_path / "rg"
    slow.write_text("#!/bin/sh\nexec sleep 30\n")
    slow.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    search = TranscriptSearch((), "x", "/t", "/", "files_with_matches")
    stop = transcript_rg.Stop()
    threading.Timer(0.2, stop.ask).start()
    began = time.monotonic()

    with pytest.raises(transcript_rg.RgFailed):
        transcript_rg.run_rg(search, [("/t/a", b"x")], 20.0, stop)

    assert time.monotonic() - began < 5


@needs_rg
@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["real", 'a "quoted" \\ é'])
async def test_it_answers_as_rg_does_where_the_temporary_folder_is_a_link(computer, monkeypatch, tmp_path, name):
    (tmp_path / name).mkdir()
    (tmp_path / "link").symlink_to(tmp_path / name)
    monkeypatch.setattr(transcript_rg, "_SHM", str(tmp_path / "link"))

    found, used_rg, by_rg = await computer.both("NVDA", glob=".agents/transcripts/aaaa*/**")

    assert not used_rg and found.entries
    assert _by_file(found) == _by_file(by_rg)


def test_nothing_is_written_outside_its_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(transcript_rg, "_SHM", str(tmp_path / "shm"))
    search = TranscriptSearch((), "x", "/t", "/", "files_with_matches")

    for path in ("/t/../../up", "t/a"):
        with pytest.raises(transcript_rg.RgFailed):
            transcript_rg.run_rg(search, [(path, b"x")], 1.0, transcript_rg.Stop())

    outside = TranscriptSearch((), "x", "/t", "/../../up", "files_with_matches")
    with pytest.raises(transcript_rg.RgFailed):
        transcript_rg.run_rg(outside, [], 1.0, transcript_rg.Stop())
    assert not (tmp_path.parent / "up").exists()
