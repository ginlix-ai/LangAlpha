"""The Drive as the file tools see it.

The route answers in process on every kind of computer, so what is pinned
here is its contract with the tools: who a save is recorded as made by (the
agent, the run and the sitting the mount shares), parallel calls on one file
never losing a save, a save the Drive refuses coming back as the tool's
ordinary error, a search of one folder reading only that folder, a Drive
that fails mid-search leaving the rest of the answer, a build without the
Drive refusing its paths rather than writing to the disk.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.agent_files import drive as drive_route
from src.server.agent_files.drive import (
    MEMOS_ARE_DRIVE_FILES,
    DriveRefused,
    DriveRoute,
    NothingHere,
)
from harness.agent.filesystem_routes import (
    build_filesystem_backend,
    resolve_identity_gates,
)
from harness.agent.tools.glob import create_glob_tool
from harness.agent.tools.grep import create_grep_tool
from harness.core.sandbox.drive_mount import DRIVE_NOT_HERE, DriveDisk, drive_refusal
from harness.core.sandbox.livefs_mount import CallContext
from src.server.database.drive.records import Content, DriveError
from tests.unit.server.agent_files.drive_fakes import (
    FOLDER,
    NOTE,
    ROOT,
    USER,
    _build,
    _entry,
    _sandbox,
    _tools,
)


class TestGates:
    def test_the_drive_needs_the_feature_a_user_and_their_own_data(self):
        def gate(**kw):
            args = dict(store=None, user_id=USER, own_data=True, workspace_id="ws",
                        disable_subagents=False, drive=True)
            return resolve_identity_gates(**{**args, **kw}).drive

        assert gate()
        assert not gate(drive=False)
        assert not gate(user_id=None)
        # A shared workspace's turn reaches no one member's files.
        assert not gate(own_data=False)

    def test_a_build_without_it_mounts_the_refusal(self):
        backend, _ = _build(drive=False)
        assert isinstance(backend.route_for(NOTE), NothingHere)

    def test_a_build_with_no_other_route_still_mounts_the_refusal(self, monkeypatch):
        # No store, no user and no workflows: nothing else is routed.
        monkeypatch.setattr(
            "src.config.settings.get_workflow_orchestration_config",
            lambda: SimpleNamespace(enabled=False),
        )
        gates = resolve_identity_gates(
            store=None, user_id=None, own_data=True, workspace_id=None,
            disable_subagents=True, drive=False,
        )
        backend, _ = build_filesystem_backend(
            backend=_sandbox(), gates=gates, store=None, user_id=None, workspace_id=None,
        )
        assert isinstance(backend.route_for(NOTE), NothingHere)

    @pytest.mark.asyncio
    async def test_the_folder_memos_were_read_from_points_at_the_drive(self, fake, run):
        backend, _, (read, write, _edit) = _tools()
        run("run-1")
        former = ".agents/user/memo/memo.md"

        assert await read.ainvoke({"file_path": former}) == f"ERROR: {MEMOS_ARE_DRIVE_FILES}"
        assert (
            await write.ainvoke({"file_path": former, "content": "x"})
            == f"ERROR: {MEMOS_ARE_DRIVE_FILES}"
        )
        backend.sandbox.awrite_text.assert_not_called()
        # Without a Drive nothing there is said to be in one.
        assert _build(drive=False)[0].route_for(former) is None

    def test_a_folder_spelling_reaches_the_computers_drive(self):
        backend, _, _ = _tools()
        for spelled in (NOTE, f"{FOLDER}/{NOTE}", f"/{NOTE}"):
            assert isinstance(backend.route_for(spelled), DriveRoute), spelled


class TestNotHere:
    """With the feature off the Drive's paths are refused, never written to
    the computer's disk, where a real folder would sit in the mount's way."""

    @pytest.mark.asyncio
    async def test_write_edit_and_read_are_refused_in_one_line(self, fake, run):
        backend, _, (read, write, edit) = _tools(drive=False)
        run("run-1")

        # The same line Bash's guard gives a command naming the Drive here.
        assert DRIVE_NOT_HERE == drive_refusal(DriveDisk.OFF)
        assert await write.ainvoke({"file_path": NOTE, "content": "x"}) == f"ERROR: {DRIVE_NOT_HERE}"
        out = await edit.ainvoke({"file_path": NOTE, "old_string": "a", "new_string": "b"})
        assert DRIVE_NOT_HERE in out
        assert await read.ainvoke({"file_path": NOTE}) == f"ERROR: {DRIVE_NOT_HERE}"

        backend.sandbox.awrite_text.assert_not_called()
        assert fake.writes == []

    @pytest.mark.asyncio
    async def test_a_read_that_attaches_bytes_is_refused_too(self):
        # A PNG or PDF Read takes the capped download, not the text read.
        backend, _ = _build(drive=False)
        backend.sandbox.adownload_file_bytes_capped = AsyncMock(return_value=b"\x89PNG")

        with pytest.raises(DriveRefused) as refused:
            await backend.adownload_file_bytes_capped(".agents/drive/personal/c.png", lambda _: 1 << 20)

        assert str(refused.value) == DRIVE_NOT_HERE
        backend.sandbox.adownload_file_bytes_capped.assert_not_called()



class TestSeen:
    @pytest.mark.asyncio
    async def test_a_file_deleted_since_it_was_read_can_be_written_again(self, fake, run):
        _, _, (read, write, _edit) = _tools()
        run("run-1")
        await write.ainvoke({"file_path": NOTE, "content": "one\n"})
        await read.ainvoke({"file_path": NOTE})
        del fake.files["notes/a.md"]

        assert (await read.ainvoke({"file_path": NOTE})).startswith("ERROR: File not found")
        out = await write.ainvoke({"file_path": NOTE, "content": "two\n"})

        assert out.startswith("Saved"), out
        assert fake.files["notes/a.md"] == b"two\n"


class TestWhoSaved:
    @pytest.mark.asyncio
    async def test_a_save_records_the_sitting_the_mount_would(self, fake, run):
        _, _, (_read, write, edit) = _tools()
        config = run("run-1")
        await write.ainvoke({"file_path": NOTE, "content": "one\n"})
        await edit.ainvoke({"file_path": NOTE, "old_string": "one", "new_string": "two"})

        # What Bash and code file a mount save under, for the same call.
        mount = CallContext(workspace_id="ws-1", thread_id="thread-1").for_call(config)
        assert len(fake.writes) == 2
        for w in fake.writes:
            actor = w["actor"]
            assert (actor.kind, actor.via, actor.user_id) == ("agent", "tool", USER)
            assert (actor.agent, actor.run_id, actor.sitting) == (
                mount.agent, mount.run_id, mount.sitting,
            )
            assert (actor.thread_id, actor.workspace_id) == ("thread-1", "ws-1")
        assert mount.sitting == "thread-1:run-1"

    @pytest.mark.asyncio
    async def test_a_subagent_saves_as_itself(self, fake, run):
        _, _, (_read, write, _edit) = _tools()
        run("run-1", subagent="research")
        await write.ainvoke({"file_path": NOTE, "content": "x\n"})

        actor = fake.writes[0]["actor"]
        assert (actor.agent, actor.run_id, actor.sitting) == ("research", "run-1", "thread-1:run-1")

    @pytest.mark.asyncio
    async def test_one_runs_read_does_not_condition_anothers_write(self, fake, run):
        _, _, (read, write, _edit) = _tools()
        fake.files["notes/a.md"] = b"first\n"
        run("run-1", subagent="research", task="one")
        await read.ainvoke({"file_path": NOTE})
        run("run-1", subagent="research", task="two")
        await write.ainvoke({"file_path": NOTE, "content": "second\n"})

        assert fake.writes[0]["if_match"] is None


class TestParallelCalls:
    @pytest.mark.asyncio
    async def test_two_edits_at_once_both_land(self, fake, run):
        _, _, (_read, _write, edit) = _tools()
        fake.files["notes/a.md"] = b"alpha\nbeta\n"
        run("run-1")

        outs = await asyncio.gather(
            edit.ainvoke({"file_path": NOTE, "old_string": "alpha", "new_string": "ALPHA"}),
            edit.ainvoke({"file_path": NOTE, "old_string": "beta", "new_string": "BETA"}),
        )

        assert all(o.startswith(f"Edited {ROOT}/{NOTE}") for o in outs), outs
        assert fake.files["notes/a.md"] == b"ALPHA\nBETA\n"

    @pytest.mark.asyncio
    async def test_an_edit_is_conditional_on_the_text_it_read(self, fake, run):
        _, _, (read, _write, edit) = _tools()
        fake.files["notes/a.md"] = b"first\n"
        run("run-1")
        await read.ainvoke({"file_path": NOTE})
        fake.files["notes/a.md"] = b"the person's edit\n"

        out = await edit.ainvoke({"file_path": NOTE, "old_string": "edit", "new_string": "note"})

        assert out.startswith(f"Edited {ROOT}/{NOTE}")
        assert fake.writes[0]["if_match"] == hashlib.sha256(b"the person's edit\n").hexdigest()

    @pytest.mark.asyncio
    async def test_a_read_and_a_write_at_once_lose_nothing(self, fake, run):
        _, _, (read, write, _edit) = _tools()
        fake.files["notes/a.md"] = b"first\n"
        run("run-1")

        await asyncio.gather(
            read.ainvoke({"file_path": NOTE}),
            write.ainvoke({"file_path": NOTE, "content": "second\n"}),
        )
        out = await write.ainvoke({"file_path": NOTE, "content": "third\n"})

        assert out.startswith(f"Saved 6 bytes to {ROOT}/{NOTE}")
        assert fake.files["notes/a.md"] == b"third\n"


class TestNotFound:
    @pytest.mark.asyncio
    async def test_the_route_hands_back_the_text_it_looked_in(self, fake, run):
        backend, _sources, _fs_tools = _tools()
        fake.files["notes/a.md"] = b"alpha\n"
        run("run-1")

        result = await backend.aedit_text(f"{ROOT}/{NOTE}", "omega", "x")

        assert result["code"] == "not_found"
        assert result["text"] == "alpha\n"

    @pytest.mark.asyncio
    async def test_a_hyphen_for_an_en_dash_edits_and_keeps_the_drives_message(self, fake, run):
        _, _, (_read, _write, edit) = _tools()
        fake.files["notes/a.md"] = b"Q3\xe2\x80\x93Q4 plan\n"
        run("run-1")

        out = await edit.ainvoke({"file_path": NOTE, "old_string": "Q3-Q4 plan", "new_string": "Q1 plan"})

        assert out == (
            f"Edited {ROOT}/{NOTE} in the Drive\n"
            "old_string differed from the file only in dashes or quotes; "
            "new_string was written as you gave it."
        )
        assert fake.files["notes/a.md"] == b"Q1 plan\n"

    @pytest.mark.asyncio
    async def test_a_save_in_between_is_resolved_again(self, fake, run, monkeypatch):
        """The edit's first attempt folds to the en dash; a save lands before
        its conditional save, adding an exact match, and the retry resolves
        against the new text: the exact match is the one edited."""
        backend, _sources, _fs_tools = _tools()
        fake.files["notes/a.md"] = b"A: a\xe2\x80\x93b\n"
        run("run-1")
        write = fake.write

        async def write_after_a_save(space, path, data, **kw):
            if len(fake.writes) == 0:
                fake.files[path] = b"A: a\xe2\x80\x93b\nB: a-b\n"
            return await write(space, path, data, **kw)

        monkeypatch.setattr(fake, "write", write_after_a_save)

        result = await backend.aedit_text(f"{ROOT}/{NOTE}", "a-b", "Z")

        assert result["success"] is True
        assert "folded" not in result
        assert fake.files["notes/a.md"] == b"A: a\xe2\x80\x93b\nB: Z\n"
        assert len(fake.writes) == 2

    @pytest.mark.asyncio
    async def test_a_fold_of_two_places_is_not_found(self, fake, run):
        backend, _sources, _fs_tools = _tools()
        fake.files["notes/a.md"] = b"a\xe2\x80\x93b a\xe2\x80\x94b\n"
        run("run-1")

        result = await backend.aedit_text(f"{ROOT}/{NOTE}", "a-b", "Z")

        assert result["code"] == "not_found"
        assert fake.writes == []


class TestRefusals:
    @pytest.mark.asyncio
    async def test_a_write_over_a_file_changed_since_its_read_is_refused(self, fake, run):
        _, _, (read, write, _edit) = _tools()
        fake.files["notes/a.md"] = b"first\n"
        run("run-1")
        await read.ainvoke({"file_path": NOTE})
        fake.files["notes/a.md"] = b"the person's edit\n"

        out = await write.ainvoke({"file_path": NOTE, "content": "stale\n"})

        assert out == (
            f"ERROR: {ROOT}/{NOTE} changed in the Drive since you last read it, so it was "
            "not saved. Read it again and make your change on what it holds now."
        )
        assert fake.files["notes/a.md"] == b"the person's edit\n"

    @pytest.mark.asyncio
    async def test_a_read_conditions_a_write_of_the_same_name_spelled_otherwise(self, fake, run):
        # One name to the Drive: composed and decomposed é, in another case.
        _, _, (read, write, _edit) = _tools()
        fake.files["notes/caf\u00e9.md"] = b"first\n"
        run("run-1")
        await read.ainvoke({"file_path": ".agents/drive/personal/notes/caf\u00e9.md"})

        await write.ainvoke(
            {"file_path": ".agents/drive/personal/notes/CAFE\u0301.md", "content": "second\n"}
        )

        assert fake.writes[0]["if_match"] == hashlib.sha256(b"first\n").hexdigest()

    @pytest.mark.asyncio
    async def test_a_file_never_read_is_written_as_asked(self, fake, run):
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": NOTE, "content": "new\n"})
        assert out.startswith(f"Saved 4 bytes to {ROOT}/{NOTE} in the Drive")
        assert fake.writes[0]["if_match"] is None

    @pytest.mark.asyncio
    async def test_a_file_outside_a_space_folder_says_where_files_go(self, fake, run):
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/x.md", "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/x.md is not a file in the Drive: its files go "
            f"under {ROOT}/.agents/drive/personal/."
        )

    @pytest.mark.asyncio
    async def test_a_save_over_the_size_limit_names_it_as_the_server_does(self, fake, run, monkeypatch):
        async def refuse(*_a, **_k):
            raise DriveError("too_large", "A file is at most 50 MB")

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": NOTE, "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/{NOTE} was not saved: a file is at most 50 MB in one save. Write it in the "
            "workspace, then copy it in with `cp` where Bash reaches the Drive, or `la drive put`."
        )

    @pytest.mark.asyncio
    async def test_a_subagent_without_bash_is_told_to_hand_the_check_out_back(self, fake, run, monkeypatch):
        async def refuse(*_a, **_k):
            raise DriveError("checkout_required", "x", {"path": "notes/a.md", "last_change": None})

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools(no_bash=("writer",))
        run("run-1", subagent="writer")
        handed = await write.ainvoke({"file_path": NOTE, "content": "x"})
        assert "you have no Bash" in handed and "Report this to the agent that gave you" in handed
        # The main agent and a subagent with Bash get the ordinary form, which they can act on.
        for name in (None, "researcher"):
            run("run-2", subagent=name)
            ordinary = await write.ainvoke({"file_path": NOTE, "content": "x"})
            assert "you have no Bash" not in ordinary
            assert "la drive checkout" in ordinary

    @pytest.mark.parametrize(
        ("code", "says"),
        [
            ("over_quota", "they can delete files or clear a file's earlier versions"),
            ("too_many_entries", "they can empty its trash or remove files"),
            ("invalid_path", "Pick another name."),
            ("unavailable", "try again shortly"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_refused_save_tells_the_agent_what_to_do(self, fake, run, monkeypatch, code, says):
        async def refuse(*_a, **_k):
            raise DriveError(code, "the reason")

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": NOTE, "content": "x"})
        assert out.startswith(f"ERROR: {ROOT}/{NOTE}") or out.startswith("ERROR: The Drive")
        assert says in out

    @pytest.mark.parametrize(
        ("serving", "how"),
        [
            (True, "Open it with code at this same path, which reads it in place, so a large file needs no copy first."),
            (False, "Copy it into the workspace with `la drive get data/x.bin`, then open it with code."),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_binary_file_points_to_code_only_where_the_drive_is_on_disk(
        self, fake, run, serving, how
    ):
        sandbox = _sandbox()
        sandbox.sandbox.drive.on_disk = AsyncMock(
            return_value=DriveDisk.ON if serving else DriveDisk.UNAVAILABLE
        )
        prefix = f"{ROOT}/.agents/drive/"
        route = DriveRoute(service=fake, user_id=USER, sandbox_backend=sandbox, root_prefix=prefix)
        fake.files["data/x.bin"] = b"\x00\x01\x02"
        run("run-1")

        with pytest.raises(DriveRefused) as refused:
            await route.aread_text(f"{prefix}personal/data/x.bin")

        assert str(refused.value).endswith(how)


class TestLargeFiles:
    """A Drive file can be as large as the allowance; one call holds a
    bounded part of it whatever its shape."""

    MB = 1024 * 1024

    def _huge(self, fake, monkeypatch, chunk: bytes, chunks: int, *, allowed: int) -> dict:
        """A file of ``chunks`` copies of ``chunk`` that is never allocated:
        the stream fails once more than ``allowed`` bytes are taken from it."""
        taken = {"bytes": 0}
        size = len(chunk) * chunks
        entry = _entry("data/big.jsonl", b"x")
        entry = dataclasses.replace(entry, size=size, is_text=False, content_type="application/x-ndjson")

        async def content(space, path):
            return entry, Content("space-1", "f" * 64, size, False, entry.content_type, None)

        async def stream(found, start=0, end=None):
            for _ in range(chunks):
                taken["bytes"] += len(chunk)
                assert taken["bytes"] <= allowed, "the route held the whole file"
                yield chunk

        monkeypatch.setattr(fake, "content", content)
        monkeypatch.setattr(fake, "stream", stream)
        return taken

    @pytest.mark.asyncio
    async def test_a_read_of_a_huge_single_line_file_holds_a_bounded_part(self, fake, run, monkeypatch):
        taken = self._huge(fake, monkeypatch, b"a" * self.MB, 400, allowed=4 * self.MB)
        _, _, (read, _write, _edit) = _tools()
        run("run-1")

        out = await read.ainvoke({"file_path": ".agents/drive/personal/data/big.jsonl"})

        assert out == (
            f"ERROR: Line 1 of {ROOT}/.agents/drive/personal/data/big.jsonl is longer than Read shows "
            "at once (160000 characters). Copy it into the workspace with "
            "`la drive get data/big.jsonl`, then read it in parts with code."
        )
        assert taken["bytes"] <= self.MB

    @pytest.mark.asyncio
    async def test_a_read_past_long_lines_shows_its_own_window(self, fake, run, monkeypatch):
        line = b"b" * (64 * 1024 - 1) + b"\n"
        self._huge(fake, monkeypatch, line, 400, allowed=400 * len(line))
        _, _, (read, _write, _edit) = _tools()
        run("run-1")

        out = await read.ainvoke(
            {"file_path": ".agents/drive/personal/data/big.jsonl", "offset": 200, "limit": 5}
        )

        assert out.startswith("   201\tbbb")
        assert "You saw lines 201..202." in out

    @pytest.mark.asyncio
    async def test_a_read_far_into_a_huge_file_scans_a_bounded_part(self, fake, run, monkeypatch):
        line = b"c" * (64 * 1024 - 1) + b"\n"
        taken = self._huge(fake, monkeypatch, line * 16, 3000, allowed=20 * self.MB)
        _, _, (read, _write, _edit) = _tools()
        run("run-1")

        out = await read.ainvoke(
            {"file_path": ".agents/drive/personal/data/big.jsonl", "offset": 40000, "limit": 10}
        )

        assert out == (
            f"ERROR: Line 40001 of {ROOT}/.agents/drive/personal/data/big.jsonl is past the first 16.0 MB, "
            "as far into a Drive file as Read goes. Copy it into the workspace with "
            "`la drive get data/big.jsonl`, then read that part with code, such as DuckDB or a few "
            "lines of Python."
        )
        assert taken["bytes"] <= 17 * self.MB

    @pytest.mark.parametrize(
        ("chunk", "offset", "line"),
        [
            # Lines end as str.splitlines ends them, as a file held as text is read.
            (b"one\rtwo\rthree\r", 1, "two"),
            # A CRLF cut between two chunks is one line end.
            (b"\nx\r", 2, "x"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_streamed_read_splits_lines_as_a_held_one_does(
        self, fake, run, monkeypatch, chunk, offset, line
    ):
        self._huge(fake, monkeypatch, chunk, 3, allowed=3 * len(chunk))
        _, _, (read, _write, _edit) = _tools()
        run("run-1")

        out = await read.ainvoke(
            {"file_path": ".agents/drive/personal/data/big.jsonl", "offset": offset, "limit": 1}
        )

        assert out.split("\n")[0] == f"{offset + 1:6}\t{line}"

    @pytest.mark.asyncio
    async def test_an_edit_of_a_file_too_large_to_hold_reads_none_of_it(self, fake, run, monkeypatch):
        self._huge(fake, monkeypatch, b"a" * self.MB, 400, allowed=0)
        _, _, (_read, _write, edit) = _tools()
        run("run-1")

        out = await edit.ainvoke(
            {"file_path": ".agents/drive/personal/data/big.jsonl", "old_string": "a", "new_string": "b"}
        )

        assert out == (
            f"ERROR: {ROOT}/.agents/drive/personal/data/big.jsonl is 400.0 MB, more than the file tools "
            "take whole from the Drive (16.0 MB); Read pages through only its first 16.0 MB. Copy "
            "it into the workspace with `la drive get data/big.jsonl`, change it with code, and "
            "send it back with `la drive put`."
        )


class TestSearch:
    @pytest.mark.asyncio
    async def test_grep_searches_inside_the_drive_and_not_from_the_folder(self, fake, run):
        backend, _, _ = _tools()
        fake.files.update({"notes/a.md": b"ZEPH here\n", "notes/b.csv": b"ZEPH,1\n"})
        grep = create_grep_tool(backend)
        run("run-1")

        inside = await grep.ainvoke({"pattern": "ZEPH", "path": ".agents/drive/personal", "glob": "*.md"})
        from_folder = await grep.ainvoke({"pattern": "ZEPH"})

        assert inside.splitlines()[1:] == [f"{ROOT}/.agents/drive/personal/notes/a.md"]
        assert from_folder.startswith("No matches found")

    @pytest.mark.asyncio
    async def test_a_grep_names_the_data_files_it_did_not_search(self, fake, run):
        backend, _, _ = _tools()
        fake.files.update({"notes/a.md": b"ZEPH\n", "data/p.parquet": b"PAR1\x00ZEPH", "img/x.png": b"\x00"})
        run("run-1")

        out = await create_grep_tool(backend).ainvoke({"pattern": "ZEPH", "path": ".agents/drive/personal"})

        assert out.endswith(
            f"[Grep does not search Drive data files ({ROOT}/.agents/drive/personal/data/p.parquet); "
            "query them with code if they may hold the match.]"
        )
        assert "x.png" not in out

    @pytest.mark.asyncio
    async def test_grep_pages_follow_path_order_whatever_order_the_drive_sends(self, fake, run):
        backend, _, _ = _tools()
        # The service sends z.md first: its id sorts before a.md's.
        fake.files.update({"notes/a.md": b"ZEPH\n", "notes/z.md": b"ZEPH\n"})
        grep = create_grep_tool(backend)
        run("run-1")

        pages = [
            (await grep.ainvoke(
                {"pattern": "ZEPH", "path": ".agents/drive/personal", "head_limit": 1, "offset": at}
            )).splitlines()[1:]
            for at in (0, 1)
        ]

        assert pages == [[f"{ROOT}/.agents/drive/personal/notes/a.md"], [f"{ROOT}/.agents/drive/personal/notes/z.md"]]

    @pytest.mark.asyncio
    async def test_a_search_of_one_folder_reads_only_that_folder(self, fake, run):
        backend, _, _ = _tools()
        fake.files.update({"notes/a.md": b"ZEPH\n", "other/b.md": b"ZEPH\n"})
        run("run-1")

        globbed = await create_glob_tool(backend).ainvoke(
            {"pattern": ".agents/drive/personal/notes/*.md"}
        )
        grepped = await create_grep_tool(backend).ainvoke(
            {"pattern": "ZEPH", "path": ".agents/drive/personal/notes"}
        )

        assert globbed.splitlines()[1:] == [f"{ROOT}/.agents/drive/personal/notes/a.md"]
        assert grepped.splitlines()[1:] == [f"{ROOT}/.agents/drive/personal/notes/a.md"]
        assert fake.trees == ["notes", "notes"]
        assert fake.unders == ["notes"]

    @pytest.mark.asyncio
    async def test_bytes_the_store_cannot_hand_over_refuse_the_read(self, fake, run, monkeypatch):
        backend, _, _ = _tools()
        fake.files["c.png"] = b"\x89PNG"

        async def down(*_a, **_k):
            raise DriveError("unavailable", "down")

        monkeypatch.setattr(fake, "read_range", down)
        run("run-1")
        with pytest.raises(DriveRefused, match="try again shortly"):
            await backend.adownload_file_bytes_capped(".agents/drive/personal/c.png", lambda _: 1 << 20)

    @pytest.mark.asyncio
    async def test_a_drive_that_does_not_answer_leaves_the_rest_of_a_glob(self, fake, run, monkeypatch):
        backend, _, _ = _tools()
        backend.sandbox.aglob_paths = AsyncMock(return_value=[f"{ROOT}/.agents/x.md"])

        async def down(*_a, **_k):
            raise DriveError("unavailable", "down")

        monkeypatch.setattr(fake, "tree", down)
        run("run-1")
        out = await create_glob_tool(backend).ainvoke({"pattern": f"{ROOT}/{{.agents/x.md,.agents/drive/personal/**/*.md}}"})

        assert "/.agents/x.md" in out
        assert out.endswith(drive_route.UNSEARCHED)

    @pytest.mark.asyncio
    async def test_a_grep_the_drive_stops_answering_keeps_what_it_found(self, fake, run, monkeypatch):
        backend, _, _ = _tools()
        fake.files.update({"notes/a.md": b"ZEPH\n", "notes/b.md": b"ZEPH\n"})
        fake.page_size = 1
        real = fake.text_pages

        async def breaking(*a, **k):
            async for page in real(*a, **k):
                yield page
                raise DriveError("unavailable", "down")

        monkeypatch.setattr(fake, "text_pages", breaking)
        run("run-1")
        out = await create_grep_tool(backend).ainvoke(
            {"pattern": "ZEPH", "path": ".agents/drive/personal/notes"}
        )

        # One page came before the Drive stopped: the file it held, alone.
        assert ("notes/a.md" in out) != ("notes/b.md" in out)
        assert drive_route.STOPPED in out

    @pytest.mark.asyncio
    async def test_a_grep_cancelled_mid_fetch_leaves_nothing_reading(self, fake, run):
        backend, _, _ = _tools()
        fake.files.update({f"notes/{i}.md": b"ZEPH\n" for i in range(3)})
        # A page a file, so the fetch that never answers is the one read ahead.
        fake.page_size = 1
        fake.stalled = asyncio.Event()
        run("run-1")
        others = asyncio.all_tasks()
        grep = asyncio.ensure_future(
            create_grep_tool(backend).ainvoke({"pattern": "ZEPH", "path": ".agents/drive/personal"})
        )
        await asyncio.wait_for(fake.stalled.wait(), 5)

        grep.cancel()
        with pytest.raises(asyncio.CancelledError):
            await grep

        assert fake.fetching == 0
        assert not [t for t in asyncio.all_tasks() - others if not t.done()]


COMMENT = "0b6c1a52-3f0e-4c1d-9a51-6d2f2b7c9e10"
PICTURE = f".agents/drive/.comments/{COMMENT}/box-1.png"


def _png() -> bytes:
    import io

    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", (2, 2), "red").save(buf, format="PNG")
    return buf.getvalue()


class TestCommentPictures:
    """A Drive comment's picture is read by Read through the Drive, as a PNG
    in a space is, and only by Read: the folder is no space, so nothing lists,
    searches or writes it, and a picture of another person's comment, or a
    path no picture could have, is one that does not exist."""

    @pytest.fixture
    def stored(self, monkeypatch):
        """The comment pictures as the database holds them, by owner."""
        held = {(USER, COMMENT, "box-1.png"): _png()}
        asked: list[tuple[str, str, str]] = []

        async def comment_picture(*, user_id, comment_id, name):
            asked.append((user_id, comment_id, name))
            return held.get((user_id, comment_id, name))

        monkeypatch.setattr(
            "src.server.database.artifacts.comments.comment_picture", comment_picture
        )
        return SimpleNamespace(held=held, asked=asked)

    @pytest.mark.asyncio
    async def test_read_attaches_the_owners_picture(self, fake, run, stored):
        from langchain_core.messages import ToolMessage

        from harness.agent.middleware.file_operations.multimodal import MultimodalMiddleware

        backend, _, (read, _write, _edit) = _tools()
        run("run-1")
        mw = MultimodalMiddleware(sandbox=backend)

        async def handler(request):
            out = await read.ainvoke(request.tool_call["args"])
            return ToolMessage(content=out, tool_call_id="tc-1")

        for spelled in (PICTURE, f"{FOLDER}/{PICTURE}", f"/{PICTURE}"):
            request = SimpleNamespace(
                tool_call={"name": "Read", "args": {"file_path": spelled}, "id": "tc-1"}
            )
            result = await mw.awrap_tool_call(request, handler)
            assert result.content[-1]["type"] == "image_url", spelled
        assert set(stored.asked) == {(USER, COMMENT, "box-1.png")}
        backend.sandbox.adownload_file_bytes_capped.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "path",
        [
            # Another person's comment, or none at all.
            f".agents/drive/.comments/{COMMENT}/box-2.png",
            ".agents/drive/.comments/00000000-0000-0000-0000-000000000000/box-1.png",
            # No picture could be here.
            ".agents/drive/.comments/not-a-comment/box-1.png",
            f".agents/drive/.comments/{COMMENT}/notes.png",
            f".agents/drive/.comments/{COMMENT}/box-1.png/x.png",
            f".agents/drive/.comments/{COMMENT}.png",
            ".agents/drive/.comments/box-1.png",
        ],
    )
    async def test_anything_else_there_is_not_found(self, fake, run, stored, path):
        backend, _ = _build()
        run("run-1")
        assert await backend.adownload_file_bytes_capped(path, lambda _: 1 << 20) is None

    @pytest.mark.asyncio
    async def test_the_real_lookup_refuses_a_malformed_id_or_name_unasked(self, fake, run):
        from src.server.database.artifacts.comments import comment_picture

        # Refused before any query, so a malformed id never reaches a UUID cast.
        for comment_id, name in (("x", "box-1.png"), (COMMENT, "../box-1.png"), (COMMENT, "box-0.png")):
            assert await comment_picture(user_id=USER, comment_id=comment_id, name=name) is None

    @pytest.mark.asyncio
    async def test_another_user_is_asked_as_themselves(self, fake, run, stored):
        gates = resolve_identity_gates(
            store=None, user_id="user-2", own_data=True, workspace_id="ws-1",
            disable_subagents=False, drive=True,
        )
        backend, _ = build_filesystem_backend(
            backend=_sandbox(), gates=gates, store=None, user_id="user-2", workspace_id="ws-1",
        )
        run("run-1")
        assert await backend.adownload_file_bytes_capped(PICTURE, lambda _: 1 << 20) is None
        assert stored.asked == [("user-2", COMMENT, "box-1.png")]

    @pytest.mark.asyncio
    async def test_a_picture_over_the_reads_cap_is_refused_as_any_file(self, fake, run, stored):
        from harness.core.sandbox.files import FileOverCap

        backend, _ = _build()
        run("run-1")
        size = len(stored.held[(USER, COMMENT, "box-1.png")])
        heads: list[bytes] = []

        def cap(head: bytes) -> int:
            heads.append(head)
            return size - 1

        with pytest.raises(FileOverCap) as over:
            await backend.adownload_file_bytes_capped(PICTURE, cap)
        assert over.value.limit == size - 1
        # The cap is chosen from the picture's first bytes, as for a Drive file.
        assert heads == [b"\x89PNG\r\n\x1a\n"]
        assert await backend.adownload_file_bytes_capped(PICTURE, lambda _: size) is not None

    @pytest.mark.asyncio
    async def test_nothing_lists_searches_or_writes_there(self, fake, run, stored):
        backend, _, (read, write, edit) = _tools()
        fake.files["notes/a.md"] = b"ZEPH\n"
        run("run-1")
        folder = f".agents/drive/.comments/{COMMENT}"

        glob = create_glob_tool(backend)
        grep = create_grep_tool(backend)
        assert "comments" not in await glob.ainvoke({"pattern": "**/*", "path": ".agents/drive"})
        assert "box-1" not in await glob.ainvoke({"pattern": "**/*", "path": folder})
        assert "box-1" not in await grep.ainvoke({"pattern": "PNG", "path": ".agents/drive"})
        assert "box-1" not in await grep.ainvoke({"pattern": "PNG", "path": folder})

        out = await write.ainvoke({"file_path": PICTURE, "content": "x"})
        assert out.startswith("ERROR:") and "is not a file in the Drive" in out
        out = await edit.ainvoke({"file_path": PICTURE, "old_string": "a", "new_string": "b"})
        assert "is not a file in the Drive" in out
        # A text Read of something else there finds nothing.
        assert (await read.ainvoke({"file_path": f"{folder}/box-1.txt"})).startswith(
            "ERROR: File not found"
        )
        assert fake.writes == []
        backend.sandbox.awrite_text.assert_not_called()
        assert stored.asked == []

    @pytest.mark.asyncio
    async def test_a_lookup_that_fails_refuses_the_read_rather_than_ending_the_turn(
        self, fake, run, monkeypatch
    ):
        async def down(**_kw):
            raise OSError("database gone")

        monkeypatch.setattr("src.server.database.artifacts.comments.comment_picture", down)
        backend, _ = _build()
        run("run-1")
        with pytest.raises(DriveRefused, match="try again shortly"):
            await backend.adownload_file_bytes_capped(PICTURE, lambda _: 1 << 20)
