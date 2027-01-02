"""The computer a check runs on: opened once, held throughout, left clean."""

from __future__ import annotations

import asyncio
import contextlib
import subprocess
from types import SimpleNamespace

import pytest

from src.server.services.checks import computer as computer_mod
from src.server.services.checks.computer import CheckComputer, Where

WHERE = Where(workspace_id="home", folder="checks/w_1", owner_id="u-1", look="w:3")


@pytest.fixture
def sandbox(monkeypatch):
    state = SimpleNamespace(held=[], holds=0, ran=[], real=False, kept_up=[], starts=asyncio.sleep(0))

    async def execute_bash_command(command):
        assert state.held, "the folder can move while the check runs"
        state.ran.append(command)
        ran = subprocess.run(["sh", "-c", command], capture_output=True, text=True) if state.real else None
        return {"success": True, "stdout": ran.stdout if ran else "", "stderr": ""}

    @contextlib.asynccontextmanager
    async def acquire(workspace_id, *_):
        state.holds += 1
        await state.starts
        state.held.append(workspace_id)
        state.ran_in = workspace_id
        try:
            yield SimpleNamespace(
                execute_bash_command=execute_bash_command, sandbox_id="box", runtime="runtime"
            ), None
        finally:
            state.held.clear()

    async def runs_in(user_id, workspace_id, *, make):
        return "stand-in" if workspace_id == "home" else workspace_id

    async def project_on(*_):
        return None

    async def session(*_, **__):
        return "session"

    async def keep_sandbox_alive(workspace_id, sandbox_id, *, runtime, use):
        state.kept_up.append((workspace_id, sandbox_id, use))
        if len(state.kept_up) == 1:
            raise RuntimeError("the provider is away")

    manager = SimpleNamespace(
        keep_sandbox_alive=keep_sandbox_alive, get_session_for_workspace=session,
        tool_view=lambda *_: SimpleNamespace(mcp_registry=None),
    )
    async def read_vault(owner_id):
        return {"KEY": f"secret of {owner_id}"}, None

    monkeypatch.setattr("src.server.services.vault_generation.read_vault", read_vault)
    monkeypatch.setattr("src.server.services.workspace_files.acquire_sandbox_to_change", acquire)
    monkeypatch.setattr("src.server.services.home_placement.runs_in", runs_in)
    monkeypatch.setattr("src.server.services.thread_agent.project_on", project_on)
    monkeypatch.setattr("src.server.services.workspace_manager.WorkspaceManager.get_instance", lambda: manager)
    monkeypatch.setattr(computer_mod, "project_bound", lambda _p: contextlib.nullcontext())
    return state


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("keep", "left"),
    [
        (False, ["rm -rf checks/w_1"]),
        # With its mark, for this look tried again.
        (True, []),
    ],
)
async def test_it_opens_once_on_an_empty_folder_and_holds_it_to_the_end(sandbox, keep, left):
    computer = CheckComputer(WHERE, "u-1")
    first, second = await asyncio.gather(computer.open(), computer.open())
    assert first is second and sandbox.holds == 1
    assert first.leaks.redact("secret of u-1") == "[REDACTED:KEY]"
    # A Home thread's check runs where its turns do.
    assert sandbox.held == ["stand-in"]
    await computer.close(keep=keep)
    assert sandbox.held == []
    opened, *after = sandbox.ran
    assert "rm -rf checks/w_1 && mkdir -p checks/w_1 && echo w:3 > checks/w_1/.look" in opened
    assert after == left


@pytest.mark.asyncio
@pytest.mark.parametrize(("before", "cut_off"), [("w:3", True), ("w:2", False), (None, False)])
async def test_a_look_tried_again_knows_it(sandbox, tmp_path, monkeypatch, before, cut_off):
    """By its own mark: the one of a look that was settled says nothing."""
    monkeypatch.chdir(tmp_path)
    if before:
        (tmp_path / "checks/w_1").mkdir(parents=True)
        (tmp_path / "checks/w_1/.look").write_text(before + "\n")
    sandbox.real = True
    computer = CheckComputer(WHERE, "u-1")
    await computer.open()
    assert computer.cut_off is cut_off
    assert (tmp_path / "checks/w_1/.look").read_text() == "w:3\n"
    await computer.close(keep=False)
    assert not (tmp_path / "checks/w_1").exists()


@pytest.mark.asyncio
async def test_a_long_look_counts_as_use_of_its_computer(sandbox, monkeypatch):
    """The idle sweep sees no run there, and would stop it under the check."""
    monkeypatch.setattr(computer_mod, "_KEEP_UP_S", 0.01)
    computer = CheckComputer(WHERE, "u-1")
    await computer.open()
    await asyncio.sleep(0.1)
    await computer.close(keep=False)
    # One that failed is tried again.
    assert len(sandbox.kept_up) > 1
    assert set(sandbox.kept_up) == {("stand-in", "box", "unattended")}


@pytest.mark.asyncio
async def test_one_that_was_never_opened_closes_without_starting_it(sandbox):
    computer = CheckComputer(WHERE, "u-1")
    await computer.close(keep=False)
    assert (computer.opened, sandbox.holds) == (False, 0)
    sandbox.starts.close()


@pytest.mark.asyncio
async def test_a_check_that_ends_while_it_starts_lets_it_go(sandbox):
    sandbox.starts.close()
    sandbox.starts = asyncio.sleep(30)
    computer = CheckComputer(WHERE, "u-1")
    opening = asyncio.create_task(computer.open())
    await asyncio.sleep(0.01)
    await asyncio.wait_for(computer.close(keep=False), 1)
    with pytest.raises(RuntimeError, match="the check ended"):
        await opening
    assert sandbox.ran == []


@pytest.mark.asyncio
async def test_a_computer_that_cant_start_says_why_to_each_who_asks(sandbox, monkeypatch):
    sandbox.starts.close()

    async def gone(*_, **__):
        raise RuntimeError("the computer is off")

    monkeypatch.setattr("src.server.services.home_placement.runs_in", gone)
    computer = CheckComputer(WHERE, "u-1")
    for _ in range(2):
        with pytest.raises(RuntimeError, match="the computer is off"):
            await computer.open()
    await computer.close(keep=False)
