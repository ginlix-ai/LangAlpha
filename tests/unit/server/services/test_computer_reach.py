"""The user's other computers, as the Chief of Staff's tool calls reach them."""

from __future__ import annotations

import asyncio
import logging
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from harness.agent.tools.computer_reach import ComputerTarget, ComputerUnreachable
from harness.core.project_context import MachinePaths, ProjectContext, current_project, project_bound
from harness.core.sandbox.asset_gate import AssetGate
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import SandboxTransientError
from src.server.services import computer_reach
from src.server.services.computer_reach import (
    TurnComputers,
    _why_not,
    pick_computer,
    turn_computers,
)
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.idle_policy import use_now

HOME_ID = "11111111-1111-1111-1111-111111111111"
MAC_ID = "22222222-2222-2222-2222-222222222222"
ROWS = [
    {"computer_id": HOME_ID, "name": "Cloud computer"},
    {"computer_id": MAC_ID, "name": "Studio Mac", "root_dir": "/Users/studio/langalpha"},
]
USER = "user-1"
#: The turn's own session, which no test here reads files through.
OWN = SimpleNamespace(sandbox=None)


@pytest.fixture(autouse=True)
def moving():
    """Whether the computer a test reaches is being moved whole."""
    with patch.object(computer_reach, "computer_is_moving", AsyncMock(return_value=False)) as asked:
        yield asked


@pytest.mark.parametrize("wanted", [MAC_ID, "studio mac", "STUDIO MAC", '"Studio Mac"', "`Studio Mac`", MAC_ID[:8], MAC_ID[:12]])
def test_a_computer_is_picked_by_id_name_or_a_long_enough_id_prefix(wanted):
    assert pick_computer(ROWS, wanted)["computer_id"] == MAC_ID


def test_a_name_with_a_run_of_spaces_is_picked_as_activity_prints_it():
    rows = [*ROWS, {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "Lab  box"}]
    assert pick_computer(rows, "lab box")["computer_id"] == "33333333-3333-3333-3333-333333333333"


def test_a_name_is_picked_as_activity_escapes_it_and_as_typed():
    escaped = {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "A<B"}
    literal = {"computer_id": "44444444-4444-4444-4444-444444444444", "name": "A&lt;B"}
    assert pick_computer([*ROWS, escaped], "A&lt;B") is escaped
    assert pick_computer([*ROWS, literal], "A&lt;B") is literal
    assert pick_computer([*ROWS, escaped, literal], "A<B") is escaped


def test_a_spelling_two_computers_print_alike_asks_for_the_id():
    escaped = {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "A<B"}
    literal = {"computer_id": "44444444-4444-4444-4444-444444444444", "name": "A&lt;B"}
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer([*ROWS, escaped, literal], "A&lt;B")
    assert escaped["computer_id"] in str(e.value)
    assert literal["computer_id"] in str(e.value)


def test_a_name_in_quotes_is_picked_as_typed_and_unquoted():
    quoted = {"computer_id": "33333333-3333-3333-3333-333333333333", "name": '"Lab"'}
    plain = {"computer_id": "44444444-4444-4444-4444-444444444444", "name": "Lab"}
    assert pick_computer([*ROWS, quoted], '"Lab"') is quoted
    assert pick_computer([*ROWS, quoted, plain], "Lab") is plain
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer([*ROWS, quoted, plain], '"Lab"')
    assert quoted["computer_id"] in str(e.value)
    assert plain["computer_id"] in str(e.value)


def test_a_name_that_is_another_computers_id_asks_for_the_id():
    named_like_mac = {"computer_id": "33333333-3333-3333-3333-333333333333", "name": MAC_ID}
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer([*ROWS, named_like_mac], MAC_ID)
    assert named_like_mac["computer_id"] in str(e.value)
    assert pick_computer([*ROWS, named_like_mac], named_like_mac["computer_id"]) is named_like_mac


def test_a_name_that_is_another_computers_id_prefix_asks_for_the_id():
    named_like_mac = {"computer_id": "33333333-3333-3333-3333-333333333333", "name": MAC_ID[:8]}
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer([*ROWS, named_like_mac], MAC_ID[:8])
    assert MAC_ID in str(e.value)
    assert named_like_mac["computer_id"] in str(e.value)


def test_names_fold_as_the_index_folds_them():
    """casefold() read "STRASSE" as "Straße", which the index keeps apart."""
    rows = [*ROWS, {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "Straße"},
            {"computer_id": "44444444-4444-4444-4444-444444444444", "name": "STRASSE"}]
    assert pick_computer(rows, "strasse")["computer_id"] == "44444444-4444-4444-4444-444444444444"
    assert pick_computer(rows, "straße")["computer_id"] == "33333333-3333-3333-3333-333333333333"


def test_a_seven_character_id_prefix_is_not_enough():
    with pytest.raises(ComputerUnreachable):
        pick_computer(ROWS, MAC_ID[:7])


def test_two_computers_with_one_name_ask_for_the_id():
    rows = [*ROWS, {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "studio mac"}]
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer(rows, "Studio Mac")
    assert MAC_ID in str(e.value)
    assert "33333333-3333-3333-3333-333333333333" in str(e.value)
    assert '2 computers answer to "Studio Mac"' in str(e.value)


def test_an_unknown_name_lists_every_computer():
    with pytest.raises(ComputerUnreachable) as e:
        pick_computer(ROWS, "Basement")
    text = str(e.value)
    assert 'no computer named "Basement"' in text
    for row in ROWS:
        assert row["name"] in text
        assert row["computer_id"] in text


def test_a_limit_refusal_uses_the_platforms_own_message():
    error = HTTPException(status_code=429, detail={"message": "Computer limit reached."})
    assert _why_not("Studio Mac", error) == 'Computer "Studio Mac" could not start: Computer limit reached.'


def test_a_suspended_account_is_told_to_the_agent_not_the_person():
    """The refusal's own copy tells its reader to ask an admin, which the
    agent would do nothing useful with."""
    error = HTTPException(
        status_code=403,
        detail={"message": "Ask an admin of your organization.", "type": "account_suspended"},
    )
    assert _why_not("Studio Mac", error) == (
        'Computer "Studio Mac" was not used: this account\'s access through the '
        "user's organization has ended, so nothing ran there. Tell the user."
    )


def test_an_unchecked_account_is_not_worded_as_a_retry():
    from src.server.services.platform_client import quota_service_unavailable

    text = _why_not("Studio Mac", quota_service_unavailable())
    assert text.startswith('Computer "Studio Mac" was not used:')
    assert "again" not in text.lower()


def test_an_ssh_failure_is_worded_for_the_owner():
    error = SSHConnectError("timeout", "The machine did not answer.")
    assert error.for_owner in _why_not("Studio Mac", error)
    assert _why_not("Studio Mac", error).startswith('Computer "Studio Mac" is not reachable:')


def test_a_transient_failure_says_the_machine_may_be_asleep():
    text = _why_not("Studio Mac", SandboxTransientError("blip"))
    assert "asleep or offline" in text


def test_any_other_failure_points_the_user_at_computers():
    text = _why_not("Studio Mac", RuntimeError("boom"))
    assert text == 'Computer "Studio Mac" could not be started. The user can check it in Computers.'
    assert "boom" not in text


def _manager(session=None):
    session = session or SimpleNamespace(sandbox=None)
    return SimpleNamespace(
        cached_session_for_computer=lambda row: None,
        reach_computer=AsyncMock(return_value=session),
        keep_computer_alive=AsyncMock(),
    )


def _patched(manager, *, status="running", folders=None):
    folders = {"semis": "ws-semis", "nvda": "ws-nvda"} if folders is None else folders
    return (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=ROWS)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value={"status": status})),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value=folders)),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=manager,
        ),
    )


async def _reach(manager, wanted, own=HOME_ID, turn=None, **kw):
    from contextlib import ExitStack

    with ExitStack() as stack:
        for p in _patched(manager, **kw):
            stack.enter_context(p)
        return await (turn or TurnComputers(USER, own, OWN)).reach(wanted)


@pytest.mark.asyncio
async def test_the_turns_own_computer_is_answered_without_waking_anything():
    manager = _manager()
    assert await _reach(manager, "Cloud computer") is None
    manager.reach_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_in_error_is_refused_without_a_start():
    manager = _manager()
    with pytest.raises(ComputerUnreachable) as e:
        await _reach(manager, "Studio Mac", status="error")
    assert "Studio Mac" in str(e.value)
    manager.reach_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_machine_that_cannot_be_reached_is_refused_without_a_dial():
    """Home's stand-in reaching for the machine Home lives on, while it is away."""
    manager = _manager()
    with (
        patch("src.server.services.ssh_tunnel_reach.computer_unreachable", AsyncMock(return_value=True)),
        pytest.raises(ComputerUnreachable) as e,
    ):
        await _reach(manager, "Studio Mac")
    assert str(e.value) == (
        'Computer "Studio Mac" can\'t be reached now, so its files and the '
        "workspaces on it can't be read until it is back."
    )
    manager.reach_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_another_computer_is_reached_at_its_root_with_its_folders_as_siblings():
    session = SimpleNamespace(sandbox=None)
    manager = _manager(session)
    target = await _reach(manager, "Studio Mac")
    assert isinstance(target, ComputerTarget)
    assert target.computer_id == MAC_ID
    assert target.name == "Studio Mac"
    assert target.session is session
    assert target.project.workspace_id == ""
    assert target.project.dir_name is None
    assert tuple(target.project.sibling_dir_names) == ("semis", "nvda")
    # Home's agent knows that computer only by the machine's own paths.
    assert target.project.machine is not None
    assert target.root == "/Users/studio/langalpha"
    manager.reach_computer.assert_awaited_once_with(MAC_ID, user_id=USER)


@pytest.mark.asyncio
async def test_every_call_on_another_computer_waits_at_that_computers_gate():
    """Not only the call that woke it: a turn there can start a sync between
    two of this turn's calls, and this turn's own gate is Home's."""
    gate = AssetGate()
    sandbox = SimpleNamespace(
        assets=gate, runtime=None, sandbox_id=None, files_as_command_user=False
    )
    session = SimpleNamespace(sandbox=sandbox)
    manager = _manager(session)
    # Still up, so the second call reuses the first one's wake.
    manager.cached_session_for_computer = lambda row: session
    turn = TurnComputers(USER, HOME_ID, OWN)
    await _reach(manager, "Studio Mac", turn=turn)

    # A workspace's own catch-up there counts: the call reads every folder.
    release = gate.hold("ws-on-the-mac")
    calling = asyncio.ensure_future(_reach(manager, "Studio Mac", turn=turn))
    await asyncio.sleep(0.01)
    assert not calling.done()

    release()
    assert isinstance(await asyncio.wait_for(calling, 1), ComputerTarget)
    manager.reach_computer.assert_awaited_once()


@pytest.mark.asyncio
async def test_the_turn_collects_the_other_computers_its_calls_ran_on():
    """The turn's end backs them up: no turn of their own sweeps what a call wrote."""
    touched: set[str] = set()
    turn = TurnComputers(USER, HOME_ID, OWN, touched)
    assert await _reach(_manager(), "Cloud computer", turn=turn) is None
    assert touched == set()
    await _reach(_manager(), "Studio Mac", turn=turn)
    assert touched == {MAC_ID}


@pytest.mark.asyncio
async def test_a_failed_wake_becomes_the_agents_sentence():
    manager = _manager()
    manager.reach_computer = AsyncMock(side_effect=SandboxTransientError("blip"))
    with pytest.raises(ComputerUnreachable) as e:
        await _reach(manager, "Studio Mac")
    assert "asleep or offline" in str(e.value)


async def _target(manager, wanted, own_session, **kw):
    from contextlib import ExitStack

    with ExitStack() as stack:
        for p in _patched(manager, **kw):
            stack.enter_context(p)
        return await TurnComputers(USER, HOME_ID, own_session).target(wanted)


@pytest.mark.asyncio
@pytest.mark.parametrize("wanted", [None, "", "Cloud computer"])
async def test_a_copy_reads_the_turns_own_computer_from_homes_folder(wanted):
    """CopyFile's side on the turn's own computer reads paths as Read and
    Write there do, from Home's folder, not from the machine's root."""
    own = SimpleNamespace(sandbox=SimpleNamespace(layout=SimpleNamespace(root="/home/workspace")))
    home = ProjectContext(workspace_id="home-ws", dir_name="Home")
    manager = _manager()
    with project_bound(home):
        target = await _target(manager, wanted, own)
    assert target.computer_id == HOME_ID
    assert target.name == "Cloud computer"
    assert target.session is own
    assert target.project is home
    assert target.root == "/home/workspace"
    manager.reach_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_copy_reaches_another_computer_as_its_tools_do():
    session = SimpleNamespace(sandbox=None)
    manager = _manager(session)
    target = await _target(manager, "Studio Mac", OWN)
    assert target.computer_id == MAC_ID
    assert target.session is session
    assert target.root == "/Users/studio/langalpha"


def test_a_user_with_one_computer_gets_no_reach():
    assert turn_computers(USER, HOME_ID, OWN, ROWS[:1]) is None


def test_a_user_with_several_computers_gets_a_reach():
    assert isinstance(turn_computers(USER, HOME_ID, OWN, ROWS), TurnComputers)


@pytest.mark.asyncio
async def test_a_wake_runs_outside_the_turns_project():
    """A start lays out the bound project's folder on the machine it starts,
    so a wake from inside a Home turn once left a Home folder on the computer
    it reached."""
    seen = []

    async def reach_computer(computer_id, *, user_id):
        seen.append(current_project())
        return SimpleNamespace(sandbox=None)

    manager = _manager()
    manager.reach_computer = reach_computer
    with project_bound(ProjectContext("home-ws", "Home")):
        await _reach(manager, "Studio Mac")
        assert current_project() == ProjectContext("home-ws", "Home")
    assert seen == [None]


@pytest.mark.asyncio
async def test_elsewhere_names_the_other_computers_that_hold_workspaces():
    empty_id = "33333333-3333-3333-3333-333333333333"
    rows = [*ROWS, {"computer_id": empty_id, "name": "Spare"}]
    held = AsyncMock(return_value={HOME_ID, MAC_ID})
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=rows)),
        patch.object(computer_reach, "get_computers_with_folders", held),
    ):
        found = await TurnComputers(USER, HOME_ID, OWN).elsewhere()
    assert found == (("Studio Mac", "/Users/studio/langalpha"),)
    # One read for every other computer, whatever their number.
    held.assert_awaited_once_with([MAC_ID, empty_id])


@pytest.mark.asyncio
async def test_a_call_that_stops_waiting_leaves_the_wake_to_the_next_call():
    """A turn cancelled mid-wake once left the start running unrecorded, so
    the next call began a second one alongside it."""
    started = asyncio.Event()
    release = asyncio.Event()
    session = SimpleNamespace(sandbox=None)

    async def reach_computer(computer_id, *, user_id):
        started.set()
        await release.wait()
        return session

    manager = _manager()
    manager.reach_computer = AsyncMock(side_effect=reach_computer)
    turn = TurnComputers(USER, HOME_ID, OWN)
    first = asyncio.create_task(_reach(manager, "Studio Mac", turn=turn))
    await started.wait()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    retry = asyncio.create_task(_reach(manager, "Studio Mac", turn=turn))
    await asyncio.sleep(0)
    release.set()
    assert (await retry).session is session
    manager.reach_computer.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_computer_still_up_is_not_woken_again():
    session = SimpleNamespace(sandbox=None)
    manager = _manager(session)
    turn = TurnComputers(USER, HOME_ID, OWN)
    await _reach(manager, "Studio Mac", turn=turn)
    manager.cached_session_for_computer = lambda row: session
    await _reach(manager, "Studio Mac", turn=turn)
    manager.reach_computer.assert_awaited_once()

    # A restart under the turn hands back another session: woken again.
    manager.cached_session_for_computer = lambda row: SimpleNamespace(sandbox=None)
    await _reach(manager, "Studio Mac", turn=turn)
    assert manager.reach_computer.await_count == 2


@pytest.mark.asyncio
async def test_a_computer_another_worker_stopped_is_woken_again():
    """This worker's handle outlives a stop another worker made, so a call
    trusting it brought the machine back up past admission, the row stopped."""
    session = SimpleNamespace(sandbox=None)
    manager = _manager(session)
    manager.cached_session_for_computer = lambda row: session
    turn = TurnComputers(USER, HOME_ID, OWN)
    await _reach(manager, "Studio Mac", turn=turn)
    await _reach(manager, "Studio Mac", turn=turn, status="stopped")
    assert manager.reach_computer.await_count == 2


@pytest.mark.asyncio
async def test_a_failed_wake_is_logged_once_and_the_next_call_tries_again(caplog):
    manager = _manager()
    manager.reach_computer = AsyncMock(side_effect=SandboxTransientError("blip"))
    turn = TurnComputers(USER, HOME_ID, OWN)
    with caplog.at_level(logging.INFO, logger=computer_reach.__name__):
        with pytest.raises(ComputerUnreachable):
            await _reach(manager, "Studio Mac", turn=turn)
        await asyncio.sleep(0)
    assert [r.levelno for r in caplog.records] == [logging.WARNING]

    manager.reach_computer = AsyncMock(return_value=SimpleNamespace(sandbox=None))
    assert await _reach(manager, "Studio Mac", turn=turn) is not None


# -- the login home and files a send attaches -----------------------------------

from harness.core.paths import SandboxLayout  # noqa: E402
from harness.core.sandbox import path_resolution as _paths  # noqa: E402
from harness.core.sandbox.files import FileOverCap  # noqa: E402
from harness.core.sandbox.providers import provider_class  # noqa: E402

MAC_ROOT = "/Users/studio/langalpha"
SSH_ROWS = [
    {"computer_id": HOME_ID, "name": "Cloud computer", "kind": "daytona", "root_dir": "/home/workspace"},
    {"computer_id": MAC_ID, "name": "Studio Mac", "kind": "ssh", "root_dir": MAC_ROOT},
]


def _machine(root, files=None, home=None, *, files_as_command_user=True, config_home=""):
    """A computer at ``root`` with the real path rules, holding ``files``."""
    layout = SandboxLayout(root)
    files = files if files is not None else {}
    sandbox = SimpleNamespace(
        _work_dir=root,
        working_dir=root,
        layout=layout,
        uploaded={},
        files_as_command_user=files_as_command_user,
        sandbox_id=None,
        assets=AssetGate(),
    )
    sandbox.config = SimpleNamespace(
        filesystem=SimpleNamespace(
            allowed_directories=layout.allowed_directories,
            denied_directories=layout.denied_directories,
            enable_path_validation=True,
        )
    )
    sandbox.workspace = lambda project=None: layout.for_workspace(
        (project or current_project() or ProjectContext("home", "Home")).dir_name
    )
    sandbox.normalize_path = lambda p, project=None: _paths.normalize_path(sandbox, p, project)
    sandbox.validate_path = lambda p, project=None: _paths.validate_path(sandbox, p, project)

    async def download(path, cap):
        data = files.get(path)
        if data is not None and len(data) > cap(data):
            raise FileOverCap(cap(data))
        return data

    async def upload(path, data):
        sandbox.uploaded[path] = data
        Path(sandbox.folder.name, path).write_bytes(data)
        return True

    # Home's folder, where a server command runs: the claim script runs for
    # real, against the files a test puts there.
    sandbox.folder = tempfile.TemporaryDirectory()
    for path, data in files.items():
        if not path.startswith("/"):
            held = Path(sandbox.folder.name, path)
            held.parent.mkdir(parents=True, exist_ok=True)
            held.write_bytes(data)

    async def execute_bash_command(command, working_dir=None, timeout=60):
        done = subprocess.run(
            ["sh", "-c", command], cwd=sandbox.folder.name, capture_output=True, text=True
        )
        return {"success": done.returncode == 0, "stdout": done.stdout, "stderr": done.stderr}

    sandbox.adownload_file_bytes_capped = download
    sandbox.aupload_file_bytes = upload
    sandbox.execute_bash_command = execute_bash_command
    runtime = (
        SimpleNamespace(login_home=AsyncMock(return_value=home), login_config_home=AsyncMock(return_value=config_home))
        if home else None
    )
    sandbox.runtime = runtime
    return SimpleNamespace(sandbox=sandbox)


@contextmanager
def _sending_from_home(mac_files=None):
    """A Home turn on the cloud computer, the Studio Mac holding ``mac_files``.
    Entered once around sends made at once: patches entered per send unwind
    out of order and leave a fake behind."""
    mac = _machine(MAC_ROOT, mac_files, home="/Users/studio")
    folders = {MAC_ID: {"lithium": "ws-lithium"}, HOME_ID: {"Home": "ws-home", "Semis": "ws-semis"}}
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=SSH_ROWS)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value={"status": "running"})),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(side_effect=lambda cid: folders[cid])),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=_manager(mac),
        ),
        project_bound(ProjectContext("ws-home", "Home", ("Semis",))),
    ):
        yield


async def _attach_all(files, *, mac_files=None, home_files=None, home=None):
    home = home or _machine("/home/workspace", home_files)
    with _sending_from_home(mac_files):
        return await TurnComputers(USER, HOME_ID, home).attach(files), home.sandbox.uploaded


async def _attach(path, *, computer="Studio Mac", **kw):
    got, uploaded = await _attach_all([(computer, path)], **kw)
    return got[0], uploaded


@pytest.mark.asyncio
async def test_a_machine_of_the_users_own_is_reached_with_its_login_home():
    mac = _machine(MAC_ROOT, home="/Users/studio")
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=SSH_ROWS)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value={"status": "running"})),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value={})),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=_manager(mac),
        ),
    ):
        target = await TurnComputers(USER, HOME_ID, OWN).reach("Studio Mac")
    assert target.project.machine == MachinePaths(
        home="/Users/studio", denied=("/Users/studio/.config/langalpha",)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config_home", "denied"),
    [
        ("/Users/studio/cfg", "/Users/studio/cfg/langalpha"),
        ("cfg", "/Users/studio/.config/langalpha"),
    ],
)
async def test_a_machine_that_names_a_config_home_is_reached_with_langalphas_folder_there_denied(config_home, denied):
    mac = _machine(MAC_ROOT, home="/Users/studio", config_home=config_home)
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=SSH_ROWS)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value={"status": "running"})),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value={})),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=_manager(mac),
        ),
    ):
        target = await TurnComputers(USER, HOME_ID, OWN).reach("Studio Mac")
    assert target.project.machine == MachinePaths(home="/Users/studio", denied=(denied,))


async def _reach_kind(kind):
    rows = [SSH_ROWS[0], {**SSH_ROWS[1], "kind": kind}]
    mac = _machine(
        MAC_ROOT,
        home="/root",
        files_as_command_user=provider_class(kind).files_as_command_user,
    )
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=rows)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value={"status": "running"})),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value={})),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=_manager(mac),
        ),
    ):
        return await TurnComputers(USER, HOME_ID, OWN).reach("Studio Mac")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["daytona", "e2b"])
async def test_a_hosted_computer_whose_files_run_as_its_commands_is_reached_whole(kind):
    target = await _reach_kind(kind)
    assert target.project.machine.home == "/root"


@pytest.mark.asyncio
async def test_a_docker_computer_keeps_its_file_calls_to_its_root():
    target = await _reach_kind("docker")
    assert target.project.machine.home is None


@pytest.mark.asyncio
async def test_a_file_outside_the_root_of_the_turns_own_computer_is_sent():
    home_files = {"/root/exports/q3.csv": b"a,b\n"}
    home = _machine("/home/workspace", home_files, home="/root")
    folders = {HOME_ID: {"Home": "ws-home"}}
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=SSH_ROWS)),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(side_effect=lambda cid: folders[cid])),
        project_bound(ProjectContext("ws-home", "Home")),
    ):
        (got,) = await TurnComputers(USER, HOME_ID, home).attach(
            [("Cloud computer", "/root/exports/q3.csv")]
        )
    assert (got.path, got.workspace_id, got.copied) == ("sent/q3.csv", None, 4)
    assert home.sandbox.uploaded == {"sent/q3.csv": b"a,b\n"}


@pytest.mark.asyncio
async def test_a_file_in_a_workspace_folder_goes_from_that_workspace():
    got, uploaded = await _attach(f"{MAC_ROOT}/lithium/reports/alb.md")
    assert (got.path, got.workspace_id, got.copied) == ("reports/alb.md", "ws-lithium", 0)
    assert uploaded == {}


@pytest.mark.asyncio
async def test_a_file_outside_every_folder_is_copied_into_home_without_overwriting():
    got, uploaded = await _attach(
        "~/Documents/budget.pdf",
        mac_files={"/Users/studio/Documents/budget.pdf": b"%PDF\xe2\xe3"},
        home_files={"sent/budget.pdf": b"older"},
    )
    assert (got.path, got.workspace_id, got.copied) == ("sent/budget-2.pdf", None, 6)
    assert uploaded == {"sent/budget-2.pdf": b"%PDF\xe2\xe3"}


@pytest.mark.asyncio
async def test_a_file_on_the_turns_own_computer_goes_from_its_folder():
    got, _ = await _attach("/home/workspace/Semis/notes.md", computer="Cloud computer")
    assert (got.path, got.workspace_id) == ("notes.md", "ws-semis")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kw", "says"),
    [
        ({"mac_files": {}}, 'There is no file ~/Documents/budget.pdf on computer "Studio Mac".'),
    ],
)
async def test_a_file_that_cannot_be_copied_says_why(kw, says):
    with pytest.raises(ComputerUnreachable) as e:
        await _attach("~/Documents/budget.pdf", **kw)
    assert says in str(e.value)


_MB = 1024 * 1024


def _sized(n):
    """File contents that say they are ``n`` bytes long."""

    class _Sized(bytes):
        def __len__(self):
            return n

    return _Sized()


@pytest.mark.asyncio
async def test_a_file_over_the_per_file_limit_names_it():
    with pytest.raises(ComputerUnreachable) as e:
        await _attach("~/a.pdf", mac_files={"/Users/studio/a.pdf": _sized(20 * _MB + 1)})
    assert str(e.value) == '~/a.pdf on computer "Studio Mac" is over 20 MB; nothing was sent.'


@pytest.mark.asyncio
async def test_copies_past_what_a_send_holds_name_that_limit_and_copy_nothing():
    files = {f"/Users/studio/{n}.pdf": _sized(20 * _MB) for n in "abc"}
    home = _machine("/home/workspace")
    with pytest.raises(ComputerUnreachable) as e:
        await _attach_all([("Studio Mac", f"~/{n}.pdf") for n in "abc"], mac_files=files, home=home)
    assert str(e.value) == (
        '~/c.pdf on computer "Studio Mac" is over the 50 MB a send\'s files hold; nothing was sent.'
    )
    assert home.sandbox.uploaded == {}


@pytest.mark.asyncio
async def test_a_send_that_cannot_take_one_file_copies_none():
    """Each file was copied as it was reached, so a later file's refusal
    answered "Nothing was sent." over copies already made in Home."""
    home = _machine("/home/workspace")
    with pytest.raises(ComputerUnreachable) as e:
        await _attach_all(
            [("Studio Mac", "~/Documents/budget.pdf"), ("Studio Mac", "~/Documents/missing.pdf")],
            mac_files={"/Users/studio/Documents/budget.pdf": b"%PDF"},
            home=home,
        )
    assert "There is no file ~/Documents/missing.pdf" in str(e.value)
    assert home.sandbox.uploaded == {}


@pytest.mark.asyncio
async def test_two_files_of_one_name_in_a_send_get_two_copies():
    got, uploaded = await _attach_all(
        [("Studio Mac", "~/a/report.pdf"), ("Studio Mac", "~/b/report.pdf"), ("Studio Mac", f"{MAC_ROOT}/lithium/x.md")],
        mac_files={"/Users/studio/a/report.pdf": b"one", "/Users/studio/b/report.pdf": b"two"},
    )
    assert [(a.path, a.workspace_id, a.copied) for a in got] == [
        ("sent/report.pdf", None, 3),
        ("sent/report-2.pdf", None, 3),
        ("x.md", "ws-lithium", 0),
    ]
    assert uploaded == {"sent/report.pdf": b"one", "sent/report-2.pdf": b"two"}


@pytest.mark.asyncio
async def test_two_sends_at_once_never_copy_onto_one_name():
    """Each send listed `sent` and picked the first free name before either
    upload landed, so two at once took one name and one copy replaced the
    other under a link already sent."""
    home = _machine("/home/workspace")
    upload = home.sandbox.aupload_file_bytes

    async def slow_upload(path, data):
        await asyncio.sleep(0)
        return await upload(path, data)

    home.sandbox.aupload_file_bytes = slow_upload
    mac_files = {"/Users/studio/a/report.pdf": b"one", "/Users/studio/b/report.pdf": b"two"}
    with _sending_from_home(mac_files):
        sent = await asyncio.gather(
            TurnComputers(USER, HOME_ID, home).attach([("Studio Mac", "~/a/report.pdf")]),
            TurnComputers(USER, HOME_ID, home).attach([("Studio Mac", "~/b/report.pdf")]),
        )
    assert sorted(got.path for (got,) in sent) == ["sent/report-2.pdf", "sent/report.pdf"]
    assert sorted(home.sandbox.uploaded.values()) == [b"one", b"two"]


@pytest.mark.asyncio
async def test_a_copy_home_cannot_take_says_so():
    with pytest.raises(ComputerUnreachable) as e:
        await _attach(
            "~/Documents/budget.pdf",
            mac_files={"/Users/studio/Documents/budget.pdf": b"%PDF"},
            home_files={"sent": b"a file where the folder goes"},
        )
    assert str(e.value) == "~/Documents/budget.pdf could not be copied into Home to send."


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "upload",
    [
        AsyncMock(return_value=False),
        AsyncMock(side_effect=OSError("toolbox down")),
        AsyncMock(side_effect=asyncio.CancelledError()),
    ],
    ids=["refused", "raised", "cancelled"],
)
async def test_a_copy_that_fails_takes_its_claim_with_it(upload):
    """Left behind, the claim was a file in Home's ``sent`` named like the
    copy and holding only the mark, and the next send of it counted past it."""
    home = _machine("/home/workspace")
    mac_files = {"/Users/studio/Documents/budget.pdf": b"%PDF-1.7"}
    send = [("Studio Mac", "~/Documents/budget.pdf")]
    working, home.sandbox.aupload_file_bytes = home.sandbox.aupload_file_bytes, upload
    with pytest.raises((ComputerUnreachable, OSError, asyncio.CancelledError)):
        await _attach_all(send, mac_files=mac_files, home=home)
    assert not Path(home.sandbox.folder.name, "sent/budget.pdf").exists()

    home.sandbox.aupload_file_bytes = working
    (got,), _ = await _attach_all(send, mac_files=mac_files, home=home)
    assert got.path == "sent/budget.pdf"


@pytest.mark.asyncio
async def test_a_send_run_again_names_the_copy_its_first_attempt_made():
    """The messaging service answers a repeat of a call by its file paths, so
    a re-run that copied the file again under a new name went out twice."""
    home = _machine("/home/workspace")
    mac_files = {"/Users/studio/Documents/budget.pdf": b"%PDF-1.7"}
    send = [("Studio Mac", "~/Documents/budget.pdf")]
    first, _ = await _attach_all(send, mac_files=mac_files, home=home)
    home.sandbox.uploaded.clear()
    again, _ = await _attach_all(send, mac_files=mac_files, home=home)
    assert first[0].path == again[0].path == "sent/budget.pdf"
    assert home.sandbox.uploaded == {}

    # Changed since, it is another file, and the first copy stays as sent.
    changed = {"/Users/studio/Documents/budget.pdf": b"%PDF-1.7 v2"}
    (later,), _ = await _attach_all(send, mac_files=changed, home=home)
    assert later.path == "sent/budget-2.pdf"


@pytest.mark.asyncio
async def test_an_empty_file_sent_again_names_its_first_copy():
    home = _machine("/home/workspace")
    send = [("Studio Mac", "~/notes.txt")]
    mac_files = {"/Users/studio/notes.txt": b""}
    first, _ = await _attach_all(send, mac_files=mac_files, home=home)
    home.sandbox.uploaded.clear()
    again, _ = await _attach_all(send, mac_files=mac_files, home=home)
    assert first[0].path == again[0].path == "sent/notes.txt"
    assert home.sandbox.uploaded == {}


@pytest.mark.asyncio
async def test_a_name_another_send_is_still_copying_to_is_not_reused():
    got, uploaded = await _attach(
        "~/notes.txt",
        mac_files={"/Users/studio/notes.txt": b""},
        home_files={"sent/notes.txt": computer_reach._CLAIM_MARK.encode()},
    )
    assert got.path == "sent/notes-2.txt"
    assert uploaded == {"sent/notes-2.txt": b""}


@pytest.mark.asyncio
async def test_a_remembered_wake_is_refused_once_the_policy_keeps_work_off_own_machines():
    """A wake remembered for the turn passed the policy as it stood then; a
    policy set mid-turn kept later calls running on the user's own machine."""
    from src.server.services.policy import policy_denied

    session = SimpleNamespace(sandbox=None)
    manager = _manager(session)
    manager.cached_session_for_computer = lambda row: session
    turn = TurnComputers(USER, HOME_ID, OWN)
    ssh_row = {"status": "running", "kind": "ssh", "user_id": USER}
    refuse = AsyncMock()
    with (
        patch.object(computer_reach, "get_computer", AsyncMock(return_value=ssh_row)),
        patch("src.server.services.account.refuse_machine_use", refuse),
    ):
        await _reach_with_row(manager, turn)
        refuse.side_effect = policy_denied(
            "own_machines", "Your own machines cannot be used.", "organization", status_code=403
        )
        with pytest.raises(ComputerUnreachable) as e:
            await _reach_with_row(manager, turn)
    assert "does not allow work on the user's own machines" in str(e.value)
    manager.reach_computer.assert_awaited_once()
    refuse.assert_awaited_with("ssh", USER)


async def _reach_with_row(manager, turn):
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=ROWS)),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value={})),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=manager,
        ),
    ):
        return await turn.reach("Studio Mac")


@pytest.mark.asyncio
async def test_a_computer_being_moved_is_not_reached(moving):
    manager = _manager()
    moving.return_value = True
    with (
        patch.object(
            computer_reach, "get_computer",
            AsyncMock(return_value={"status": "running", "kind": "daytona", "user_id": USER}),
        ),
        pytest.raises(ComputerUnreachable, match='"Studio Mac" is being moved to another one'),
    ):
        await _reach_with_row(manager, TurnComputers(USER, HOME_ID, OWN))
    manager.reach_computer.assert_not_awaited()


# -- a bot's reach of the shared workspaces it is seated in ---------------------

SHARED_ID = "55555555-5555-5555-5555-555555555555"
SHARED_WS = "66666666-6666-6666-6666-666666666666"
HOLDER = "shared-77777777-7777-7777-7777-777777777777"
SHARED_ROW = {
    "computer_id": SHARED_ID,
    "name": "Semis desk",
    "user_id": HOLDER,
    "kind": "daytona",
    "root_dir": "/home/daytona",
    "dir_name": "semis-desk",
    "status": "running",
    computer_reach.SHARED_WORKSPACE: SHARED_WS,
}


class _Seated:
    """A bot's seated computers, answering each read in turn (the last again)."""

    def __init__(self, *answers):
        self.answers = list(answers) or [[SHARED_ROW]]
        self.reads = 0

    async def __call__(self):
        answer = self.answers[min(self.reads, len(self.answers) - 1)]
        self.reads += 1
        if isinstance(answer, Exception):
            raise answer
        return answer


def _holder_manager(session=None):
    manager = _manager(session)
    manager.get_session_for_workspace = AsyncMock(return_value=session or SimpleNamespace(sandbox=None))
    return manager


def _bot_reach(seated, *, roster=ROWS, user_computers=True, touched=None):
    return turn_computers(
        USER, HOME_ID, OWN, roster, touched,
        user_computers=user_computers, seated=seated, shared=[SHARED_ROW],
    )


@contextmanager
def _on_shared(manager, *, refuse=None):
    with (
        patch.object(computer_reach, "get_computer_roster", AsyncMock(return_value=ROWS)),
        patch.object(computer_reach, "get_computer", AsyncMock(return_value=dict(SHARED_ROW))),
        patch.object(computer_reach, "get_computer_folders", AsyncMock(return_value={"semis-desk": SHARED_WS})),
        patch("src.server.services.workspace_manager.WorkspaceManager.get_instance", return_value=manager),
        patch("src.server.services.account.refuse_machine_use", refuse or AsyncMock()),
    ):
        yield


@pytest.mark.asyncio
async def test_a_bots_reach_lists_the_shared_computer_and_wakes_it_as_its_holder():
    """As a member's turn acquires the workspace, never ``reach_computer``,
    which keeps the caller's data token there and prunes thread dirs against
    the caller's Home."""
    touched: set[str] = set()
    manager = _holder_manager()
    turn = _bot_reach(_Seated(), touched=touched)
    with _on_shared(manager):
        target = await turn.reach("Semis desk")
    assert target.computer_id == SHARED_ID
    assert target.root == "/home/daytona"
    assert tuple(target.project.sibling_dir_names) == ("semis-desk",)
    # Nothing may follow a command there once the seat is lost.
    assert target.background is False
    manager.get_session_for_workspace.assert_awaited_once_with(SHARED_WS, user_id=HOLDER)
    manager.reach_computer.assert_not_awaited()
    # Backed up at the turn's end, as a call on another computer is.
    assert touched == {SHARED_ID}


@pytest.mark.asyncio
async def test_the_users_own_computers_are_still_reached_as_before_beside_it():
    manager = _holder_manager()
    turn = _bot_reach(_Seated())
    with _on_shared(manager):
        target = await turn.reach("Studio Mac")
    assert target.background is True
    manager.reach_computer.assert_awaited_once_with(MAC_ID, user_id=USER)
    manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_lost_seat_refuses_the_next_call_and_runs_nothing():
    manager = _holder_manager()
    seated = _Seated([SHARED_ROW], [])
    turn = _bot_reach(seated)
    with _on_shared(manager):
        await turn.reach("Semis desk")
        with pytest.raises(ComputerUnreachable) as e:
            await turn.reach("Semis desk")
    assert str(e.value) == (
        'Computer "Semis desk" was not used: you no longer have a seat in its shared '
        "workspace, so nothing ran there."
    )
    assert seated.reads == 2
    manager.get_session_for_workspace.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_seat_lost_before_the_first_call_is_refused_as_such():
    manager = _holder_manager()
    turn = _bot_reach(_Seated([]))
    with _on_shared(manager), pytest.raises(ComputerUnreachable) as e:
        await turn.reach("semis desk")
    assert "you no longer have a seat" in str(e.value)
    manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_account_that_cannot_be_read_refuses_the_call_without_saying_the_seat_is_gone():
    from src.server.services.account import AccountUnknown

    manager = _holder_manager()
    turn = _bot_reach(_Seated([SHARED_ROW], AccountUnknown()))
    with _on_shared(manager):
        await turn.reach("Semis desk")
        with pytest.raises(ComputerUnreachable) as e:
            await turn.reach("Semis desk")
        # The user's own computers are not held up by it.
        assert (await turn.reach("Studio Mac")).computer_id == MAC_ID
    assert "could not be checked" in str(e.value)
    assert "seat" not in str(e.value)


def test_a_name_is_picked_as_a_calls_frame_prints_it_with_its_ampersand_escaped():
    rows = [*ROWS, {"computer_id": "33333333-3333-3333-3333-333333333333", "name": "M&A desk"}]
    assert pick_computer(rows, "M&amp;A desk")["computer_id"] == "33333333-3333-3333-3333-333333333333"
    assert pick_computer(rows, "M&A desk")["computer_id"] == "33333333-3333-3333-3333-333333333333"


_SHARED_AS_MAC = {**SHARED_ROW, "name": "Studio Mac"}


@pytest.mark.asyncio
async def test_a_lost_seat_is_refused_even_where_the_users_own_computer_has_its_name():
    """The call was written for the shared computer; it must not run on the
    user's own in its place."""
    manager = _holder_manager()
    turn = _bot_reach(_Seated([]))
    turn.seated([_SHARED_AS_MAC])
    with _on_shared(manager), pytest.raises(ComputerUnreachable) as e:
        await turn.reach("Studio Mac")
    assert str(e.value) == computer_reach.SEAT_LOST.format(name="Studio Mac")
    manager.reach_computer.assert_not_awaited()
    manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_seat_that_cannot_be_checked_is_not_run_on_the_users_computer_of_its_name():
    manager = _holder_manager()
    unread = HTTPException(status_code=503, detail={"type": "service_unavailable"})
    turn = _bot_reach(_Seated(unread))
    turn.seated([_SHARED_AS_MAC])
    with _on_shared(manager), pytest.raises(ComputerUnreachable) as e:
        await turn.reach("Studio Mac")
    assert "could not be checked" in str(e.value)
    assert 'Computer "Studio Mac"' in str(e.value)
    manager.reach_computer.assert_not_awaited()
    manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_every_call_is_judged_as_a_members_turn_there():
    """The machine policy for the user, as ``requested_workspace`` asks it of
    a member's turn, on every call, a remembered wake included."""
    from src.server.services.account import AccountSuspended

    manager = _holder_manager()
    manager.cached_session_for_computer = lambda row: manager.get_session_for_workspace.return_value
    refuse = AsyncMock()
    turn = _bot_reach(_Seated())
    with _on_shared(manager, refuse=refuse):
        await turn.reach("Semis desk")
        assert ("daytona", USER) in [c.args for c in refuse.await_args_list]
        refuse.side_effect = AccountSuspended(
            status_code=403, detail={"type": "account_suspended", "message": "Ask an admin."}
        )
        with pytest.raises(ComputerUnreachable) as e:
            await turn.reach("Semis desk")
    assert "access through the user's organization has ended" in str(e.value)
    manager.get_session_for_workspace.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_analyst_bots_reach_holds_the_shared_computers_alone():
    """An analyst never reaches the user's other computers."""
    manager = _holder_manager()
    turn = _bot_reach(_Seated(), user_computers=False)
    assert turn.user_computers is False
    assert turn.field == computer_reach.SHARED_FIELD
    with _on_shared(manager):
        with pytest.raises(ComputerUnreachable) as e:
            await turn.reach("Studio Mac")
        assert 'no computer named "Studio Mac"' in str(e.value)
        assert MAC_ID not in str(e.value)
        # Its own computer still answers as its own.
        assert await turn.reach("Cloud computer") is None
        assert await turn.elsewhere() == ()
    manager.reach_computer.assert_not_awaited()


def test_a_bot_with_one_computer_gets_a_reach_of_its_shared_ones():
    turn = turn_computers(USER, HOME_ID, OWN, ROWS[:1], seated=_Seated(), shared=[SHARED_ROW])
    assert isinstance(turn, TurnComputers)
    assert (turn.user_computers, turn.field) == (False, computer_reach.SHARED_FIELD)


def test_a_bot_in_home_with_several_computers_reaches_both():
    turn = turn_computers(USER, HOME_ID, OWN, ROWS, seated=_Seated(), shared=[SHARED_ROW])
    assert (turn.user_computers, turn.field) == (True, computer_reach.USERS_AND_SHARED_FIELD)


def test_without_a_seat_the_reach_is_as_it_was():
    from harness.agent.tools.computer_reach import COMPUTER_FIELD

    assert turn_computers(USER, HOME_ID, OWN, ROWS[:1], seated=_Seated(), shared=[]) is None
    assert turn_computers(USER, HOME_ID, OWN, ROWS, user_computers=False, seated=None) is None
    turn = turn_computers(USER, HOME_ID, OWN, ROWS, seated=_Seated(), shared=[])
    assert (turn.user_computers, turn.field) == (True, COMPUTER_FIELD)


@pytest.mark.asyncio
async def test_a_copy_to_or_from_a_shared_computer_goes_through_the_server():
    """Object storage is the user's own."""
    manager = _holder_manager()
    turn = _bot_reach(_Seated())
    with _on_shared(manager):
        shared = await turn.reach("Semis desk")
    sandbox = SimpleNamespace(working_dir="/w")
    mac = ComputerTarget(MAC_ID, "Studio Mac", SimpleNamespace(sandbox=sandbox), ProjectContext("", None), "/r")
    shared = ComputerTarget(SHARED_ID, "Semis desk", SimpleNamespace(sandbox=sandbox), shared.project, "/home/daytona")
    with (
        patch.object(computer_reach, "transfer_mode", return_value="direct"),
        patch.object(computer_reach, "ship_via_store", AsyncMock()) as ship,
    ):
        assert await turn.ship(mac, object(), shared) is None
        assert await turn.ship(shared, object(), mac) is None
    ship.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_seated_computers_are_the_workspaces_of_counting_seats_held_by_a_holder():
    seats = [
        {"workspace_id": SHARED_WS, "thread_id": None},
        {"workspace_id": SHARED_WS, "thread_id": "t-1"},
        {"workspace_id": "w-own"},
    ]
    rows = {
        SHARED_WS: {"computer_id": SHARED_ID, "user_id": HOLDER, "name": "Semis desk"},
        # No seat opens a person's own computer.
        "w-own": {"computer_id": MAC_ID, "user_id": USER, "name": "Studio Mac"},
    }
    counting = AsyncMock(return_value=seats)
    with (
        patch("src.server.services.bots.seats.counting_seats_of_bot", counting),
        patch.object(
            computer_reach, "get_computer_for_workspace", AsyncMock(side_effect=lambda w: rows.get(w))
        ),
    ):
        found = await computer_reach.SeatedComputers(USER, "bot-1")()
    assert [r["computer_id"] for r in found] == [SHARED_ID]
    assert found[0][computer_reach.SHARED_WORKSPACE] == SHARED_WS
    counting.assert_awaited_once_with(USER, "bot-1", unknown_raises=True)


@pytest.mark.asyncio
async def test_a_shared_computer_answers_to_its_workspaces_name_after_a_rename():
    """The computer keeps the name the workspace was made with; the bot is
    told, and passes, the one the workspace has now."""
    renamed = {**SHARED_ROW, "workspace_name": "Chips desk"}
    with (
        patch(
            "src.server.services.bots.seats.counting_seats_of_bot",
            AsyncMock(return_value=[{"workspace_id": SHARED_WS, "thread_id": None}]),
        ),
        patch.object(
            computer_reach, "get_computer_for_workspace", AsyncMock(return_value=dict(renamed))
        ),
    ):
        found = await computer_reach.SeatedComputers(USER, "bot-1")()
        folder = await computer_reach.shared_folder(SHARED_WS)
    assert computer_reach.pick_computer(found, "chips desk")["computer_id"] == SHARED_ID
    with pytest.raises(ComputerUnreachable):
        computer_reach.pick_computer(found, "Semis desk")
    assert folder == ("Chips desk", "/home/daytona/semis-desk")


@pytest.mark.asyncio
async def test_a_shared_folder_is_named_by_its_computer_and_whole_path():
    with patch.object(
        computer_reach, "get_computer_for_workspace", AsyncMock(return_value=dict(SHARED_ROW))
    ):
        assert await computer_reach.shared_folder(SHARED_WS) == (
            "Semis desk", "/home/daytona/semis-desk"
        )
    with patch.object(
        computer_reach, "get_computer_for_workspace",
        AsyncMock(return_value={**SHARED_ROW, "user_id": USER}),
    ):
        assert await computer_reach.shared_folder(SHARED_WS) is None


@pytest.mark.asyncio
async def test_the_holder_a_shared_computer_is_woken_as_is_minted_no_data_token():
    """What keeps the bot's owner's token off the holder's computer: the
    acquire keeps the token of the user it is given, and a holder has none."""
    from src.server.services import data_tokens

    write = AsyncMock()
    with (
        patch.object(data_tokens, "configured", return_value=True),
        patch.object(data_tokens.db, "load", AsyncMock()) as load,
        patch.object(data_tokens, "_mint", AsyncMock()) as mint,
    ):
        await data_tokens.keep(SHARED_ID, HOLDER, "sandbox-1", write)
    load.assert_not_awaited()
    mint.assert_not_awaited()
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("origin", "use"), [("automation", "unattended"), ("turn", "person")])
async def test_a_computer_reached_is_used_as_the_turn_reaching_it_is(origin, use):
    """An automation's reach leaves nobody waiting there either. The calls run
    long after the build, outside its cause."""
    uses = []
    session = SimpleNamespace(
        sandbox=SimpleNamespace(
            assets=AssetGate(), runtime=None, sandbox_id="sb", files_as_command_user=False
        )
    )
    manager = _manager(session)

    async def reach_computer(*_args, **_kwargs):
        uses.append(use_now())
        return session

    manager.reach_computer = reach_computer
    with computer_cause(origin, client=None):
        turn = TurnComputers(USER, HOME_ID, OWN)
    await _reach(manager, "Studio Mac", turn=turn)
    assert uses == [use]
    assert manager.keep_computer_alive.await_args.kwargs["use"] == use
