"""The in-process Drive file tools across spaces: a person's own, their
organization's and their teams', each as its folder under ``.agents/drive/``."""

from __future__ import annotations

import asyncio
import hashlib
from unittest.mock import AsyncMock

import pytest

from harness.agent.tools.glob import create_glob_tool
from harness.agent.tools.grep import create_grep_tool
from harness.core.sandbox.drive_mount import DriveDisk
from src.server.agent_files import drive as drive_route
from src.server.agent_files.drive import DriveRefused, DriveRoute
from src.server.database.drive.records import Content, DriveError, read_only
from tests.unit.server.agent_files.drive_fakes import NOTE, ROOT, USER, _build, _entry, _sandbox, _space, _tools


class TestSpaces:
    """Every space the user reaches shows as its folder: their own, their
    organization's and their teams'."""

    SPACES = [
        _space("space-1", "personal"),
        _space("space-org", "org"),
        _space("space-team", "team-alpha"),
    ]

    @pytest.fixture
    def spaces(self, fake, monkeypatch):
        asked = []
        fake.space_list = list(self.SPACES)
        listed = fake.spaces

        async def spaces(user_id, listing="files"):
            asked.append(user_id)
            return await listed(user_id, listing)

        monkeypatch.setattr(fake, "spaces", spaces)
        return asked

    @pytest.mark.asyncio
    async def test_a_file_outside_every_space_folder_names_them_all(self, fake, run, spaces):
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/team-beta/x.md", "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/team-beta/x.md is not a file in the Drive: its files go under "
            f"{ROOT}/.agents/drive/personal/, {ROOT}/.agents/drive/org/ or {ROOT}/.agents/drive/team-alpha/."
        )

    @pytest.mark.asyncio
    async def test_a_save_reaches_the_space_its_folder_names_under_that_spaces_lock(
        self, fake, run, spaces, monkeypatch
    ):
        saved, locked = [], []
        write = fake.write

        async def write_in(space, path, data, **kw):
            saved.append(space.space_id)
            return await write(space, path, data, **kw)

        real_lock = drive_route.path_write_lock

        def lock(scope, key):
            locked.append((scope, key))
            return real_lock(scope, key)

        monkeypatch.setattr(fake, "write", write_in)
        monkeypatch.setattr(drive_route, "path_write_lock", lock)
        _, _, (_read, write_tool, _edit) = _tools()
        run("run-1")
        await write_tool.ainvoke({"file_path": ".agents/drive/team-alpha/Notes.md", "content": "x"})
        await write_tool.ainvoke({"file_path": NOTE, "content": "y"})
        assert saved == ["space-team", "space-1"]
        # Per space, since a team's members write one.
        assert locked == [("drive:space-team", "notes.md"), ("drive:space-1", "notes/a.md")]
        assert spaces == [], "a save reaches its space alone, never listing the rest"
        assert fake.reached == ["team-alpha", "personal"]

    @pytest.mark.asyncio
    async def test_a_team_left_mid_turn_is_refused_at_the_next_call(self, fake, run, spaces):
        """Each call reaches its space again, as every other surface does, so
        a person taken off a team keeps nothing of it for the rest of the turn."""
        _, _, (read, write, _edit) = _tools()
        run("run-1")
        team_file = ".agents/drive/team-alpha/x.md"
        await write.ainvoke({"file_path": team_file, "content": "x"})
        fake.space_list = [s for s in fake.space_list if s.folder != "team-alpha"]
        out = await write.ainvoke({"file_path": team_file, "content": "y"})
        assert out.startswith(f"ERROR: {ROOT}/{team_file} is not a file in the Drive")
        assert await read.ainvoke({"file_path": team_file}) == f"ERROR: File not found: {team_file}"
        assert fake.files == {"x.md": b"x"}

    @pytest.mark.asyncio
    async def test_a_personal_call_reads_no_list_of_spaces(self, fake, run, monkeypatch):
        """Their own space is reached without the account, so an account
        that cannot be read leaves personal files working."""

        async def down(user_id):
            raise DriveError("unavailable", "The account could not be read")

        monkeypatch.setattr(fake, "spaces", down)
        backend, _, (read, write, edit) = _tools()
        run("run-1")
        assert "Saved" in await write.ainvoke({"file_path": NOTE, "content": "one"})
        assert "Edited" in await edit.ainvoke(
            {"file_path": NOTE, "old_string": "one", "new_string": "two"}
        )
        assert "two" in await read.ainvoke({"file_path": NOTE})
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/personal/**/*.md"})
        assert globbed.splitlines()[1:] == [f"{ROOT}/{NOTE}"]
        # A folder that is no space is still refused, naming the user's own.
        out = await write.ainvoke({"file_path": ".agents/drive/elsewhere/x.md", "content": "x"})
        assert out.endswith(f"its files go under {ROOT}/.agents/drive/personal/.")

    @pytest.mark.asyncio
    async def test_the_drives_own_folder_lists_every_space(self, fake, run, spaces, monkeypatch):
        held = {"space-1": {"a.md": b"a"}, "space-team": {"b.md": b"b"}}

        async def tree(space, path=""):
            return [_entry(p, d) for p, d in held.get(space.space_id, {}).items()]

        monkeypatch.setattr(fake, "tree", tree)
        backend, _, _ = _tools()
        run("run-1")
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/**/*.md"})
        assert sorted(globbed.splitlines()[1:]) == [
            f"{ROOT}/.agents/drive/personal/a.md",
            f"{ROOT}/.agents/drive/team-alpha/b.md",
        ]

        # Each listing asks the account again, so a team joined since shows.
        fake.space_list.append(_space("space-new", "team-new"))
        held["space-new"] = {"c.md": b"c"}
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/**/*.md"})
        assert f"{ROOT}/.agents/drive/team-new/c.md" in globbed.splitlines()
        assert spaces == [USER, USER]

    @pytest.mark.asyncio
    async def test_a_head_read_before_a_teams_rename_conditions_the_save_after(
        self, fake, run, spaces
    ):
        _, _, (read, write, _edit) = _tools()
        fake.files["x.md"] = b"first\n"
        run("run-1")
        await read.ainvoke({"file_path": ".agents/drive/team-alpha/x.md"})
        fake.space_list[2] = _space("space-team", "team-beta")

        await write.ainvoke({"file_path": ".agents/drive/team-beta/x.md", "content": "second\n"})

        assert fake.writes[0]["if_match"] == hashlib.sha256(b"first\n").hexdigest()

    @pytest.mark.asyncio
    async def test_a_copy_by_la_names_a_space_other_than_the_users_own(self, fake, run, spaces):
        sandbox = _sandbox()
        sandbox.sandbox.drive.on_disk = AsyncMock(return_value=DriveDisk.UNAVAILABLE)
        prefix = f"{ROOT}/.agents/drive/"
        route = DriveRoute(service=fake, user_id=USER, sandbox_backend=sandbox, root_prefix=prefix)
        fake.files["data/x.bin"] = b"\x00\x01\x02"
        run("run-1")
        with pytest.raises(DriveRefused) as refused:
            await route.aread_text(f"{prefix}team-alpha/data/x.bin")
        assert str(refused.value).endswith(
            "Copy it into the workspace with `la drive get data/x.bin --space team-alpha`, "
            "then open it with code."
        )

    @pytest.mark.asyncio
    async def test_a_copy_by_la_quotes_a_name_a_shell_would_split(self, fake, run, spaces):
        sandbox = _sandbox()
        sandbox.sandbox.drive.on_disk = AsyncMock(return_value=DriveDisk.UNAVAILABLE)
        prefix = f"{ROOT}/.agents/drive/"
        route = DriveRoute(service=fake, user_id=USER, sandbox_backend=sandbox, root_prefix=prefix)
        fake.files["data/Quarterly notes.bin"] = b"\x00\x01\x02"
        run("run-1")
        with pytest.raises(DriveRefused) as refused:
            await route.aread_text(f"{prefix}team-alpha/data/Quarterly notes.bin")
        assert "`la drive get 'data/Quarterly notes.bin' --space team-alpha`" in str(refused.value)

    @pytest.mark.asyncio
    async def test_a_write_in_a_shared_space_saves_as_one_in_the_personal_space_does(
        self, fake, run, spaces
    ):
        """A file the run never read is written as asked, and one it read is
        saved only over what it read: the same rule in every space."""
        _, _, (read, write, _edit) = _tools()
        team_file = ".agents/drive/team-alpha/x.md"
        fake.files["x.md"] = b"a colleague's\n"
        run("run-1")
        assert "Saved" in await write.ainvoke({"file_path": team_file, "content": "mine\n"})
        assert fake.writes[-1]["if_match"] is None

        fake.files["x.md"] = b"a colleague's again\n"
        await read.ainvoke({"file_path": team_file})
        assert "Saved" in await write.ainvoke({"file_path": team_file, "content": "mine\n"})
        assert fake.writes[-1]["if_match"] == hashlib.sha256(b"a colleague's again\n").hexdigest()

    @pytest.mark.asyncio
    async def test_grep_pages_follow_path_order_across_spaces_whose_names_start_alike(
        self, fake, run, spaces
    ):
        """`team-alpha-research/` sorts before `team-alpha/` in a path, though
        after it as a name: a page cut in name order repeats one file and
        never shows the other."""
        fake.space_list.append(_space("space-r", "team-alpha-research"))
        fake.files["a.md"] = b"ZEPH\n"
        backend, _, _ = _tools()
        grep = create_grep_tool(backend)
        run("run-1")
        pages = [
            (await grep.ainvoke(
                {"pattern": "ZEPH", "path": ".agents/drive", "head_limit": 1, "offset": at}
            )).splitlines()[1:]
            for at in range(4)
        ]
        assert pages == [
            [f"{ROOT}/.agents/drive/org/a.md"],
            [f"{ROOT}/.agents/drive/personal/a.md"],
            [f"{ROOT}/.agents/drive/team-alpha-research/a.md"],
            [f"{ROOT}/.agents/drive/team-alpha/a.md"],
        ]

    @pytest.mark.asyncio
    async def test_a_memo_refused_in_a_shared_space_is_checked_out_there(
        self, fake, run, spaces, monkeypatch
    ):
        async def refuse(*_a, **_k):
            raise DriveError("checkout_required", "x", {"path": "notes/a.md", "last_change": None})

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/org/notes/a.md", "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/org/notes/a.md was not saved: it is a memo, which you check out "
            "before changing. Run la drive checkout notes/a.md '<what you are changing and why>' "
            "--space org, then make this call again."
        )

    @pytest.mark.asyncio
    async def test_a_full_shared_space_says_its_storage_may_be_shared(
        self, fake, run, spaces, monkeypatch
    ):
        async def refuse(*_a, **_k):
            raise DriveError("over_quota", "full")

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        team_file = ".agents/drive/team-alpha/x.md"
        out = await write.ainvoke({"file_path": team_file, "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/{team_file} was not saved: this space is full, and it may share its "
            "storage with the organization's other spaces. Tell the user; room comes back when "
            "files in it, or in the spaces it shares storage with, are deleted."
        )
        # The personal space keeps its own words.
        assert "they can delete files or clear a file's earlier versions" in (
            await write.ainvoke({"file_path": NOTE, "content": "x"})
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "shared_words", "personal_words"),
        [
            (
                DriveError("too_many_entries", "A space holds at most 5 files and folders"),
                "a team's admins can empty a team space's trash, and items leave the "
                "organization's trash when their time there ends.",
                "they can empty its trash or remove files.",
            ),
            (
                DriveError("too_large", "A file is at most 50 MB"),
                "or `la drive put --space team-alpha`.",
                "or `la drive put`.",
            ),
        ],
    )
    async def test_a_shared_space_refusal_names_what_works_there(
        self, fake, run, spaces, monkeypatch, error, shared_words, personal_words
    ):
        """A member empties no trash in a shared space, and ``la drive put``
        without ``--space`` would save into the personal one."""

        async def refuse(*_a, **_k):
            raise error

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/team-alpha/x.md", "content": "x"})
        assert out.endswith(shared_words)
        assert (await write.ainvoke({"file_path": NOTE, "content": "x"})).endswith(personal_words)

    @pytest.mark.asyncio
    async def test_the_drives_own_folder_reads_one_space_at_a_time(
        self, fake, run, spaces, monkeypatch
    ):
        """Each read holds a database connection; a Glob from the Drive's
        root never holds one per space at once."""
        held = {"space-1": {"a.md": b"a"}, "space-org": {"b.md": b"b"}, "space-team": {"c.md": b"c"}}
        open_, most = 0, 0

        async def tree(space, path=""):
            nonlocal open_, most
            open_ += 1
            most = max(most, open_)
            await asyncio.sleep(0)
            open_ -= 1
            return [_entry(p, d) for p, d in held[space.space_id].items()]

        monkeypatch.setattr(fake, "tree", tree)
        backend, _, _ = _tools()
        run("run-1")
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/**/*.md"})
        assert sorted(globbed.splitlines()[1:]) == [
            f"{ROOT}/.agents/drive/org/b.md",
            f"{ROOT}/.agents/drive/personal/a.md",
            f"{ROOT}/.agents/drive/team-alpha/c.md",
        ]
        assert most == 1


class TestKnowledgeBases:
    """A knowledge base shows beside the user's spaces, read-only: it
    changes only by publishing."""

    KB = _space("space-kb", "kb-team-alpha", "knowledge")

    @pytest.fixture(autouse=True)
    def spaces(self, fake):
        fake.space_list = [_space("space-1", "personal"), self.KB]

    @pytest.mark.asyncio
    async def test_the_drives_own_folder_lists_a_knowledge_base(self, fake, run, monkeypatch):
        held = {"space-1": {"a.md": b"a"}, "space-kb": {"playbook.md": b"p"}}

        async def tree(space, path=""):
            return [_entry(p, d) for p, d in held[space.space_id].items()]

        monkeypatch.setattr(fake, "tree", tree)
        backend, _, _ = _tools()
        run("run-1")
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/**/*.md"})
        assert sorted(globbed.splitlines()[1:]) == [
            f"{ROOT}/.agents/drive/kb-team-alpha/playbook.md",
            f"{ROOT}/.agents/drive/personal/a.md",
        ]

    @pytest.mark.asyncio
    async def test_a_save_there_says_how_it_changes(self, fake, run, monkeypatch):
        """The service's own refusal, which says how; without Bash, what to
        do in its place."""

        async def refuse(*_a, **_k):
            raise read_only(self.KB)

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools(no_bash=("writer",))
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/kb-team-alpha/p.md", "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/kb-team-alpha/p.md was not saved: kb-team-alpha is a knowledge "
            "base, which changes only by publishing to it. Change it only when the user asks: "
            "copy it into `personal/`, change it there, then `la knowledge publish <drive path> "
            "--to kb-team-alpha`, with `--update <entry>` for an entry `la knowledge ls "
            "kb-team-alpha` already lists."
        )
        run("run-2", subagent="writer")
        out = await write.ainvoke({"file_path": ".agents/drive/kb-team-alpha/p.md", "content": "x"})
        assert out.endswith(
            "Keep your version in the workspace and report its path to the agent that gave you "
            "the task."
        )

    @pytest.mark.asyncio
    async def test_an_edit_there_is_refused_before_the_file_is_read(self, fake, run, monkeypatch):
        """Even a file too large to edit whole, whose refusal would advise
        changing it in place."""
        entry = _entry("big.csv", b"a,b")
        content = AsyncMock(
            return_value=(entry, Content("space-kb", entry.sha256, 17 * 1024 * 1024, False, "text/csv", None))
        )
        monkeypatch.setattr(fake, "content", content)
        _, _, (_read, _write, edit) = _tools()
        run("run-1")
        out = await edit.ainvoke(
            {"file_path": ".agents/drive/kb-team-alpha/big.csv", "old_string": "a", "new_string": "b"}
        )
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/kb-team-alpha/big.csv was not saved: kb-team-alpha is a knowledge "
            "base, which changes only by publishing to it. Change it only when the user asks: "
            "copy it into `personal/`, change it there, then `la knowledge publish <drive path> "
            "--to kb-team-alpha`, with `--update <entry>` for an entry `la knowledge ls "
            "kb-team-alpha` already lists."
        )
        content.assert_not_awaited()
        assert fake.writes == []

    @pytest.mark.asyncio
    async def test_a_new_file_outside_every_space_names_only_where_files_are_saved(
        self, fake, run
    ):
        _, _, (_read, write, _edit) = _tools()
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/team-beta/x.md", "content": "x"})
        assert out.endswith(f"its files go under {ROOT}/.agents/drive/personal/.")


class TestHolderKnowledgeBases:
    """A shared workspace's holder has no Drive of its own: its file tools
    reach the knowledge bases the service lets it read, and a save anywhere
    else is refused before the service."""

    HOLDER = "shared-00000000-0000-4000-8000-000000000000"

    SPACES = [
        _space("space-1", "personal", "files"),
        _space("space-org", "org", "files"),
        _space("space-kb-org", "kb-org", "knowledge"),
        _space("space-kb-team", "kb-team-alpha", "knowledge"),
    ]
    HELD = {
        "space-1": {"mine.md": b"personal"},
        "space-org": {"shared.md": b"org files"},
        "space-kb-org": {"house-view.md": b"house view"},
        "space-kb-team": {"playbook.md": b"team playbook"},
    }

    @pytest.fixture(autouse=True)
    def spaces(self, fake, monkeypatch):
        fake.space_list = list(self.SPACES)
        listings = []
        listed, reached = fake.spaces, fake.reach

        async def spaces(user_id, listing="files"):
            # As the service answers a holder: knowledge bases alone.
            listings.append(listing)
            found = await listed(user_id, "knowledge")
            return [] if listing == "files" else found

        async def reach(user_id, ref):
            space = await reached(user_id, ref)
            if space.purpose != "knowledge":
                raise DriveError("not_found", "No such space")
            return space

        async def tree(space, path=""):
            return [_entry(p, d) for p, d in self.HELD[space.space_id].items()]

        async def content(space, path):
            data = self.HELD[space.space_id].get(path)
            if data is None:
                raise DriveError("not_found", f"Nothing at {path}")
            fake.files[path] = data
            return await type(fake).content(fake, space, path)

        monkeypatch.setattr(fake, "spaces", spaces)
        monkeypatch.setattr(fake, "reach", reach)
        monkeypatch.setattr(fake, "tree", tree)
        monkeypatch.setattr(fake, "content", content)
        return listings

    @pytest.mark.asyncio
    async def test_the_drives_own_folder_lists_only_the_knowledge_bases(self, fake, run, spaces):
        backend, _, _ = _tools(own_data=False, user_id=self.HOLDER)
        run("run-1")
        globbed = await create_glob_tool(backend).ainvoke({"pattern": ".agents/drive/**/*.md"})
        assert sorted(globbed.splitlines()[1:]) == [
            f"{ROOT}/.agents/drive/kb-org/house-view.md",
            f"{ROOT}/.agents/drive/kb-team-alpha/playbook.md",
        ]
        assert spaces == ["all"]

    @pytest.mark.asyncio
    async def test_it_reads_a_knowledge_base_and_nothing_else(self, fake, run):
        _, _, (read, _write, _edit) = _tools(own_data=False, user_id=self.HOLDER)
        run("run-1")
        out = await read.ainvoke({"file_path": ".agents/drive/kb-team-alpha/playbook.md"})
        assert "team playbook" in out
        for path in (".agents/drive/personal/mine.md", ".agents/drive/org/shared.md"):
            assert await read.ainvoke({"file_path": path}) == f"ERROR: File not found: {path}"

    @pytest.mark.asyncio
    async def test_a_save_in_a_knowledge_base_says_to_keep_it_in_the_workspace(
        self, fake, run, monkeypatch
    ):
        async def refuse(*_a, **_k):
            raise DriveError("read_only", "This is a knowledge base: it changes only by publishing to it.")

        monkeypatch.setattr(fake, "write", refuse)
        _, _, (_read, write, _edit) = _tools(own_data=False, user_id=self.HOLDER)
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/kb-org/p.md", "content": "x"})
        assert out == (
            f"ERROR: {ROOT}/.agents/drive/kb-org/p.md was not saved: kb-org is a knowledge base, which "
            "changes only by publishing to it. Keep your version in the workspace; the user can "
            "publish it from their own Drive."
        )

    @pytest.mark.asyncio
    async def test_a_failed_folder_lookup_preserves_the_retry_advice(self, fake, run, monkeypatch):
        async def unavailable(*_a, **_kw):
            raise DriveError("unavailable", "account unavailable")

        monkeypatch.setattr(fake, "spaces", unavailable)
        _, _, (_read, write, _edit) = _tools(own_data=False, user_id=self.HOLDER)
        run("run-1")
        out = await write.ainvoke({"file_path": ".agents/drive/x.md", "content": "x"})
        assert "try again" in out and "knowledge base" not in out

    @pytest.mark.asyncio
    async def test_a_save_anywhere_else_in_the_drive_is_refused_before_the_service(
        self, fake, run
    ):
        _, _, (_read, write, _edit) = _tools(own_data=False, user_id=self.HOLDER)
        run("run-1")
        for path in (".agents/drive/personal/x.md", ".agents/drive/org/x.md"):
            out = await write.ainvoke({"file_path": path, "content": "x"})
            assert out == (
                f"ERROR: {ROOT}/{path} was not saved: the Drive here holds only the knowledge bases, "
                "which are read-only. Keep the file in the workspace."
            )
        assert fake.writes == []

    def test_without_the_drive_feature_the_drive_is_not_here(self, fake):
        backend, _ = _build(drive=False, own_data=False)
        route = backend.route_for(f"{ROOT}/.agents/drive/kb-org/a.md")
        assert not isinstance(route, DriveRoute)
