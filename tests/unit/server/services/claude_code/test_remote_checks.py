"""A platform worker coordinates a check but never talks to Anthropic."""

import asyncio
import os
import sys
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from aiohttp import web

from harness.agent.claude_code import cli_install, machine_token
from harness.agent.claude_code.machine_token import MachineState
from harness.agent.claude_code.sandbox_launcher import SandboxLink
from harness.core.sandbox.providers._ssh_transport import Machine, SlotWaitTimeout
from src.config import settings
from src.llms.claude_code import ClaudeTurnFailed
from src.server.services.claude_code import checks, flow, launchers, machine as machines, saved, setup_token
from src.server.services.computer_manager import ComputerManager
from src.server.services.oauth_signin import OAuthRefusal
from tests.unit.harness.agent.claude_code.local_link import LocalProcess, local_link
from tests.unit.harness.agent.claude_code.local_sandbox import LocalSandboxRuntime

from .fakes import Cache, serving
from .test_setup_token import GRANT

pytestmark = pytest.mark.asyncio


@pytest.fixture
def hosted(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "HOST_MODE", "platform")
    monkeypatch.setattr(launchers, "cloud_runs_in", lambda: "sandbox")
    monkeypatch.setattr(launchers, "tier_refusal", lambda c: c.get("too_small"))
    computers = []
    monkeypatch.setattr(launchers, "get_computers_for_user", AsyncMock(return_value=computers))
    monkeypatch.setattr(launchers, "computer_is_moving", AsyncMock(return_value=False))
    allowed = AsyncMock(return_value=True)
    for module in (launchers, saved):
        monkeypatch.setattr(module, "saved_token_runs", allowed)
    monkeypatch.setattr(cli_install, "ensure_cli", AsyncMock(return_value="/cli"))
    monkeypatch.setattr(cli_install, "fetch_worker_cli", Mock(side_effect=AssertionError))
    monkeypatch.setattr(launchers, "LocalLauncher", Mock(side_effect=AssertionError))
    runtime = LocalSandboxRuntime(tmp_path, eof=False)
    runtime.refresh_state = AsyncMock(return_value="running")
    attached, slots, busy = [], [], set()

    @asynccontextmanager
    async def slot(cid, wait_s):
        if cid in busy:
            raise SlotWaitTimeout("cli", 1, computer_id=cid)
        assert not slots
        slots.append(cid)
        try:
            yield
        finally:
            slots.pop()

    monkeypatch.setattr(launchers, "computer_cli_slot", slot)

    @asynccontextmanager
    async def attach(computer, ref):
        assert ref == "vm"
        attached.append(ref)
        try:
            yield runtime
        finally:
            attached.pop()

    keep_alive = AsyncMock(return_value=True)
    manager = SimpleNamespace(computer_runtime=attach, keep_computer_alive=keep_alive)
    monkeypatch.setattr(ComputerManager, "get_instance", lambda: manager)
    cloud = dict(kind="daytona", status="running", computer_id="box", root_dir=str(tmp_path), provider_ref="vm")
    with serving(Cache()):
        yield SimpleNamespace(
            computers=computers, runtime=runtime, allowed=allowed, cloud=cloud, attached=attached, slots=slots, busy=busy,
            keep_alive=keep_alive,
        )
    assert not attached and not slots
    cli_install.fetch_worker_cli.assert_not_called()
    launchers.LocalLauncher.assert_not_called()


@pytest.mark.enable_socket
@pytest.mark.parametrize("vm", [True, False])
@pytest.mark.parametrize("status", [200, 400, 429, 503, 0])
async def test_code_is_spent_over_stdin_even_where_the_provider_cannot_close_it(hosted, tmp_path, vm, status, caplog, monkeypatch):
    requests = []

    async def endpoint(request):
        requests.append((request.headers["User-Agent"], await request.json()))
        if not status:
            response = web.StreamResponse(status=200, headers={"Content-Length": "200"})
            await response.prepare(request)
            await response.write(b'{"access_token":"truncated')
            request.transport.close()
            return response
        return web.json_response(GRANT, status=status, headers={"rEtRy-AfTeR": "75", "Set-Cookie": "private"})

    app = web.Application()
    app.router.add_post("/exchange", endpoint)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        monkeypatch.setattr(setup_token, "TOKEN_URL", f"http://127.0.0.1:{runner.addresses[0][1]}/exchange")
        # No workspace imports, no system HTTPX needed on the SSH login.
        (tmp_path / "httpx.py").write_text("raise AssertionError()")
        if vm:
            interpreter = tmp_path / "python3"
            hosted.runtime.env["PATH"] = f"{tmp_path}:{os.environ['PATH']}"
            target = setup_token.ExchangeTarget(SandboxLink(hosted.runtime))
        else:
            computer = tmp_path / ".langalpha/computers/ref"
            computer.mkdir(parents=True)
            (computer / "runtime").write_text("selected\n")
            interpreter = tmp_path / ".langalpha/runtime/selected/venv/bin/python"
            interpreter.parent.mkdir(parents=True)
            target = setup_token.ExchangeTarget(local_link(HOME=str(tmp_path)), "ref")
        interpreter.write_text(
            '#!/bin/sh\nprintf "%s\\n" "$@" > "$HOME/args"\n'
            f'exec "{sys.executable}" "$@"\n'
        )
        interpreter.chmod(0o755)
        if vm:
            hosted.runtime.env["HOME"] = str(tmp_path)
        async with asyncio.timeout(8):
            exchange = setup_token.mint("test\ncode", "test-state", "test-verifier", target=target)
            if status == 200:
                minted = await exchange
                assert minted.access_token == GRANT["access_token"]
            elif status:
                with pytest.raises(httpx.HTTPStatusError) as e:
                    await exchange
                assert e.value.response.status_code == status
                assert not e.value.response.content and "set-cookie" not in e.value.response.headers
                assert e.value.response.headers.get("Retry-After") == ("75" if status == 429 else None)
            else:
                with pytest.raises(setup_token.ExchangeIncomplete):
                    await exchange
    finally:
        await runner.cleanup()
    [(agent, body)] = requests
    assert agent.startswith("python-httpx/")
    assert (body["code"], body["code_verifier"]) == ("test\ncode", "test-verifier")
    args = (tmp_path / "args").read_text()
    assert setup_token.TOKEN_URL in args
    for secret in ("test-verifier", "test-state", GRANT["access_token"], GRANT["refresh_token"]):
        assert secret not in args + caplog.text


async def test_offline_preserves_sign_in_and_never_spends_the_code_or_downloads(hosted, monkeypatch):
    hosted.computers.extend([{**hosted.cloud, "status": "stopped"}, {**hosted.cloud, "too_small": True}, hosted.cloud])
    hosted.runtime.refresh_state.return_value = "stopped"
    monkeypatch.setattr(setup_token, "mint", AsyncMock())
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    before = await home.sign_in.read()
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, "code#" + before[2])
    assert exc.value.error["code"] == "no_check_computer" and exc.value.error["retryable"]
    assert await home.sign_in.read() == before
    setup_token.mint.assert_not_awaited()
    hosted.runtime.refresh_state.assert_awaited_once()
    cli_install.ensure_cli.assert_not_awaited()
    async with home.ready(install=False) as link:
        assert link is None
    hosted.runtime.refresh_state.assert_awaited_once()
    hosted.keep_alive.assert_not_awaited()


async def test_check_renews_activity_from_install_until_the_vm_is_released(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    monkeypatch.setattr(launchers, "_CHECK_KEEP_ALIVE_S", 0)
    installing, checking, stopped = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def keep_alive(computer, ref, *, runtime):
        assert computer == hosted.cloud and ref == "vm" and runtime is hosted.runtime
        if hosted.slots:
            checking.set()
            try:
                await asyncio.Event().wait()
            finally:
                assert hosted.attached == ["vm"]
                stopped.set()
        if cli_install.ensure_cli.await_count:
            installing.set()
        return True

    async def install(*args, **kwargs):
        assert hosted.keep_alive.await_count >= 1
        await installing.wait()
        return "/cli"

    hosted.keep_alive.side_effect = keep_alive
    cli_install.ensure_cli.side_effect = install
    async with asyncio.timeout(5):
        async with saved.SavedHome("user").ready():
            await checking.wait()
            assert not stopped.is_set()
    assert stopped.is_set()


async def test_a_vm_that_paused_before_the_first_activity_stamp_is_skipped(hosted):
    hosted.computers.append(hosted.cloud)
    hosted.keep_alive.return_value = False
    with pytest.raises(OAuthRefusal) as exc:
        async with saved.SavedHome("user").ready():
            pytest.fail("a paused VM must not receive a code")
    assert exc.value.error["code"] == "no_check_computer"
    cli_install.ensure_cli.assert_not_awaited()


async def test_a_missing_computer_cannot_contact_claude_or_launch_in_the_worker(hosted, monkeypatch):
    client = Mock(side_effect=AssertionError)
    monkeypatch.setattr(httpx, "AsyncClient", client)
    with pytest.raises(httpx.TransportError):
        await setup_token.mint("code", "state", "verifier", target=None)
    client.assert_not_called()
    sandbox = SimpleNamespace(provider=SimpleNamespace(recreatable=False))
    with pytest.raises(ClaudeTurnFailed) as failed:
        launchers.turn_launcher(sandbox, computer_id="box", workspace_id=None, user_id="user",
                                admitted=SimpleNamespace(cli_computer=None, hosted="stored"))
    assert failed.value.kind == "choice_changed"


async def test_vm_save_and_validation_share_the_connection_and_recheck_consent(hosted):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    async with home.ready() as target:
        assert target.ssh_id is None
        assert isinstance(target.link, SandboxLink) and target.link.runtime is hosted.runtime and hosted.attached == ["vm"]
        async with home.placed("candidate", held=AsyncMock(return_value=True), retryable=False) as launcher:
            assert await launcher.machine.link() is target.link
            assert launcher.token_file is None and (await launcher.credential.read()).secret == "candidate"
            hosted.allowed.return_value = False
            with pytest.raises(ClaudeTurnFailed):
                await launcher.credential.read()
    assert not hosted.attached


async def test_explicit_check_refuses_a_replaced_row(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    row = {"access_token": "old", "updated_at": 1}
    current = AsyncMock(return_value=row)
    for module in (saved, launchers):
        monkeypatch.setattr(module, "stored_row", current)

    async def run(launcher):
        assert (await launcher.credential.read()).secret == "old"
        current.return_value = {**row, "updated_at": 2}
        with pytest.raises(ClaudeTurnFailed):
            await launcher.credential.read()
        return True

    monkeypatch.setattr(saved, "run_check", run)
    monkeypatch.setattr(saved, "check_would_bill", AsyncMock(return_value=False))
    home = saved.SavedHome("user")
    async with home.ready():
        assert await saved.check_token("user", row, "key", AsyncMock(return_value=True), plan=AsyncMock(), home=home) == "works"
    assert cli_install.ensure_cli.await_args.kwargs["install"] is True


async def test_an_own_computer_with_a_separate_sign_in_is_skipped(hosted, monkeypatch, tmp_path):
    hosted.computers.extend(dict(kind="ssh", status="running", computer_id=str(uuid.uuid4()), provider_ref=f"ref{i}") for i in range(2))
    link = local_link(HOME=str(tmp_path))
    machine = Machine(AsyncMock(return_value=link), lambda: str(tmp_path))
    monkeypatch.setattr(machines, "machine_of", AsyncMock(return_value=machine))
    monkeypatch.setattr(machine_token, "machine_state", AsyncMock(side_effect=[MachineState("file"), MachineState("none"), MachineState("none")]))
    monkeypatch.setattr(launchers, "tunnels_for", AsyncMock(return_value={}))
    async with saved.SavedHome("user").ready() as ready:
        assert ready.link is link and ready.ssh_id == "ref1"
        cid = hosted.computers[1]["computer_id"]
        with pytest.raises(OAuthRefusal, match="already being checked"):
            async with flow.changing(machines.change_lock(cid), hold_s=10):
                pytest.fail("The relay must hold the computer's login until the check completes")
    assert machines.machine_of.await_count == 2


@pytest.mark.parametrize("during_install", [False, True])
async def test_a_busy_ssh_login_is_retryable_at_either_probe(hosted, monkeypatch, tmp_path, during_install):
    cid = str(uuid.uuid4())
    hosted.computers.append(dict(kind="ssh", status="running", computer_id=cid, provider_ref="ref"))
    machine = Machine(AsyncMock(return_value=local_link(HOME=str(tmp_path))), lambda: str(tmp_path))
    monkeypatch.setattr(machines, "machine_of", AsyncMock(return_value=machine))
    monkeypatch.setattr(launchers, "tunnels_for", AsyncMock(return_value={}))
    monkeypatch.setattr(setup_token, "mint", AsyncMock())
    home = saved.SavedHome("user")
    await home.sign_in.start()
    before = await home.sign_in.read()
    lock = machines.change_lock(cid)

    async def start_status_check(*args, **kwargs):
        home.sign_in.cache.locks[lock] = "background"
        return "/cli"

    if during_install:
        cli_install.ensure_cli.side_effect = start_status_check
    else:
        await start_status_check()
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, "code#" + before[2])
    assert exc.value.error["code"] == "check_busy" and exc.value.error["retryable"]
    assert await home.sign_in.read() == before and home.sign_in.cache.locks[lock] == "background"
    assert not hosted.slots
    setup_token.mint.assert_not_awaited()


@pytest.mark.enable_socket
async def test_a_real_cli_checks_the_candidate_in_the_vm_and_keeps_no_token(hosted, monkeypatch, tmp_path):
    from harness.agent.claude_code.runtime import token_works
    from tests.unit.harness.agent.claude_code.fake_api import TOKEN, FakeMessagesAPI

    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "only-for-the-test-device-id")
    cli = cli_install._sdk_cli()
    if cli is None or not cli_install.host_platform():
        pytest.skip("a bundled CLI is required")
    hosted.computers.append(hosted.cloud)
    cli_install.ensure_cli.return_value = str(cli)
    home = saved.SavedHome("user")
    async with FakeMessagesAPI(first_party=True) as api, home.ready():
        async with home.placed(TOKEN, held=AsyncMock(return_value=True), retryable=True) as launcher:
            launcher.env = api.cli_env()
            assert await token_works(launcher, "claude-haiku-5-5")
            assert set(api.credentials) == {TOKEN} and hosted.slots == ["box"]
    assert hosted.runtime.streams and all(s.returncode is not None for s in hosted.runtime.streams)
    assert not any(TOKEN.encode() in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file())


async def test_a_failed_cli_setup_does_not_hide_another_vm_for_an_explicit_check(hosted):
    hosted.computers.extend([hosted.cloud, {**hosted.cloud, "computer_id": "other"}])
    cli_install.ensure_cli.side_effect = [cli_install.CliMissing(), "/cli"]
    home = saved.SavedHome("user")
    async with home.ready():
        assert hosted.attached == ["vm"]
        assert hosted.slots == ["other"]
        assert home.remote.slot_wait_s == launchers.BACKGROUND_CLI_SLOT_WAIT_S
    assert not hosted.attached
    assert [call.kwargs["install"] for call in cli_install.ensure_cli.await_args_list] == [True, True]


async def test_offline_status_preserves_a_prior_refusal_and_never_checks_on_the_worker(hosted, monkeypatch):
    row = {"access_token": "old", "updated_at": 1, "needs_reauth_at": 2}
    monkeypatch.setattr(saved, "run_check", AsyncMock())
    monkeypatch.setattr(saved, "check_would_bill", AsyncMock(return_value=False))
    assert await saved.token_state(row) == "rejected"
    saved.run_check.assert_not_awaited()


@pytest.mark.parametrize("reason", ["full", "moving", "move_during_install"])
async def test_a_busy_computer_is_passed_over_before_the_code_is_spent(hosted, monkeypatch, reason):
    hosted.computers.append(hosted.cloud)
    if reason == "full":
        hosted.busy.add("box")
    else:
        launchers.computer_is_moving.side_effect = lambda cid: cid == "box" and (
            reason == "moving" or cli_install.ensure_cli.await_count > 0
        )
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    pending = await home.sign_in.read()
    raw = "code#" + pending[2]
    mint = AsyncMock()
    monkeypatch.setattr(setup_token, "mint", mint)
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, raw)
    assert exc.value.error["code"] == "check_busy" and exc.value.error["retryable"]
    assert await home.sign_in.read() == pending
    mint.assert_not_awaited()
    if reason == "moving":
        hosted.runtime.refresh_state.assert_not_awaited()
    hosted.computers.append({**hosted.cloud, "computer_id": "free"})

    async def exchange(*args, target):
        assert hosted.slots == ["free"] and await home.remote.machine.link() is target.link
        raise httpx.TransportError("endpoint unavailable")

    mint.side_effect = exchange
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, raw)
    assert exc.value.error["code"] == "check_unavailable"
    mint.assert_awaited_once()
    assert not hosted.slots


async def test_concurrent_status_reads_never_select_a_vm_or_start_a_check(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    monkeypatch.setattr(saved, "run_check", AsyncMock())
    row = {"access_token": "old", "updated_at": 1}
    states = await asyncio.gather(*(saved.token_state(row) for _ in range(4)))
    await asyncio.gather(*checks._checks)
    assert states == ["unverified"] * 4
    hosted.runtime.refresh_state.assert_not_awaited()
    cli_install.ensure_cli.assert_not_awaited()
    saved.run_check.assert_not_awaited()


async def test_an_ssh_login_added_during_install_is_skipped_before_exchange(hosted, monkeypatch, tmp_path):
    cid = str(uuid.uuid4())
    hosted.computers.append(dict(kind="ssh", status="running", computer_id=cid, provider_ref="ref"))
    link = local_link(HOME=str(tmp_path), XDG_CONFIG_HOME=str(tmp_path / ".config"))
    machine = Machine(AsyncMock(return_value=link), lambda: str(tmp_path))
    monkeypatch.setattr(machines, "machine_of", AsyncMock(return_value=machine))
    monkeypatch.setattr(launchers, "tunnels_for", AsyncMock(return_value={}))
    monkeypatch.setattr(setup_token, "mint", AsyncMock())

    async def install(*args, **kwargs):
        staged = await machine_token.stage_machine_token(link, cid, "separate-token")
        await machine_token.promote_machine_token(link, cid, staged)
        return "/cli"

    cli_install.ensure_cli.side_effect = install
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    before = await home.sign_in.read()
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, "code#" + before[2])
    assert exc.value.error["code"] == "no_check_computer"
    assert await home.sign_in.read() == before
    setup_token.mint.assert_not_awaited()


async def test_only_a_pending_matching_code_needs_a_computer(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    monkeypatch.setattr(home, "current", AsyncMock(return_value="saved"))
    await home.sign_in.mark_saved("saved-state", 120)
    assert await flow.finish_sign_in(home, "code#saved-state") == "saved"
    with pytest.raises(OAuthRefusal) as expired:
        await flow.finish_sign_in(home, "code#expired")
    assert expired.value.error["code"] == "no_pending_flow"
    await flow.start_sign_in(home)
    with pytest.raises(OAuthRefusal) as stale:
        await flow.finish_sign_in(home, "code#other")
    assert stale.value.error["code"] == "state_mismatch"
    launchers.get_computers_for_user.assert_not_awaited()


async def test_a_new_sign_in_during_install_invalidates_the_old_code(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    before = await home.sign_in.read()

    async def install(*args, **kwargs):
        await flow.start_sign_in(home)
        return "/cli"

    cli_install.ensure_cli.side_effect = install
    monkeypatch.setattr(setup_token, "mint", AsyncMock())
    with pytest.raises(OAuthRefusal) as stale:
        await flow.finish_sign_in(home, "code#" + before[2])
    assert stale.value.error["code"] == "state_mismatch"
    setup_token.mint.assert_not_awaited()


async def test_usage_without_a_saved_login_does_not_prepare_a_computer(hosted, monkeypatch):
    monkeypatch.setattr(saved, "rows_on", AsyncMock(return_value=True))
    monkeypatch.setattr(saved, "stored_row", AsyncMock(return_value=None))
    with pytest.raises(OAuthRefusal) as missing:
        await saved.check_now("user")
    assert missing.value.error["code"] == "not_checkable"
    launchers.get_computers_for_user.assert_not_awaited()


@pytest.mark.parametrize("during_install", ["unchanged", "replaced", "checked"])
async def test_check_now_prepares_before_locking_and_rechecks_the_same_token(hosted, monkeypatch, during_install):
    hosted.computers.append(hosted.cloud)
    row = {"access_token": "old", "updated_at": 1}
    monkeypatch.setattr(saved, "rows_on", AsyncMock(return_value=True))
    monkeypatch.setattr(saved, "stored_row", AsyncMock(return_value=row))
    hold = AsyncMock(return_value=(1, 300))
    monkeypatch.setattr(saved.claude_code_plan, "hold_check", hold)
    home = saved.SavedHome("user")
    cache = saved.get_cache_client()

    async def install(*args, **kwargs):
        assert home.lock not in cache.locks and saved.check_lock("old") not in cache.locks
        hold.assert_not_awaited()
        if during_install == "replaced":
            row.update(access_token="new", updated_at=2)
        if during_install == "checked":
            hold.return_value = (None, 120)
        return "/cli"

    async def check(user_id, current, key, held, **kwargs):
        assert home.lock in cache.locks and await held()
        assert current["access_token"] == "old"
        hold.assert_awaited_once()
        return "works"

    cli_install.ensure_cli.side_effect = install
    monkeypatch.setattr(saved, "check_token", AsyncMock(side_effect=check))
    if during_install != "unchanged":
        with pytest.raises(OAuthRefusal) as stale:
            await saved.check_now("user")
        if during_install == "replaced":
            assert stale.value.error["code"] == "not_checkable"
            hold.assert_not_awaited()
        else:
            assert stale.value.error["code"] == "check_held"
            assert stale.value.error["check_in"] == 120
        saved.check_token.assert_not_awaited()
    else:
        await saved.check_now("user")
        saved.check_token.assert_awaited_once()
    cli_install.ensure_cli.assert_awaited_once()


@pytest.mark.parametrize(("cooldown", "bills", "reason"), [(42, False, "check_held"), (None, True, "limit_held")])
async def test_check_now_skips_install_for_a_held_plan(hosted, monkeypatch, cooldown, bills, reason):
    monkeypatch.setattr(saved, "rows_on", AsyncMock(return_value=True))
    monkeypatch.setattr(saved, "stored_row", AsyncMock(return_value={"access_token": "old", "updated_at": 1}))
    plan = saved.CredentialPlan(None, cooldown, bills)
    monkeypatch.setattr(saved, "plan_views", AsyncMock(return_value={saved.SAVED: plan}))
    with pytest.raises(OAuthRefusal) as held:
        await saved.check_now("user")
    assert held.value.error["code"] == reason
    assert held.value.error.get("check_in") == cooldown
    launchers.get_computers_for_user.assert_not_awaited()


async def test_a_server_without_cloud_placement_only_suggests_a_personal_computer(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    monkeypatch.setattr(launchers, "cloud_runs_in", lambda: None)
    with pytest.raises(OAuthRefusal) as exc:
        async with saved.SavedHome("user").ready():
            pytest.fail("Cloud checks are disabled")
    assert exc.value.error["code"] == "no_own_check_computer"
    assert "cloud" not in exc.value.detail
    hosted.runtime.refresh_state.assert_not_awaited()


async def test_an_unconfigured_provider_does_not_hide_a_usable_computer(hosted, monkeypatch):
    hosted.computers.extend([{**hosted.cloud, "computer_id": "removed"}, hosted.cloud])
    monkeypatch.setattr(launchers, "tier_refusal", Mock(side_effect=[ValueError("provider removed"), None]))
    async with saved.SavedHome("user").ready():
        assert hosted.slots == ["box"]


@pytest.mark.parametrize("missing", ["python", "httpx"])
async def test_a_missing_runtime_is_diagnosed_without_spending_the_code(hosted, tmp_path, missing, caplog, monkeypatch):
    monkeypatch.setattr(LocalProcess, "exit_status", property(lambda self: None))
    link = local_link(HOME=str(tmp_path))
    if missing == "httpx":
        folder = tmp_path / ".langalpha/computers/ref"
        folder.mkdir(parents=True)
        (folder / "runtime").write_text("selected\n")
        interpreter = tmp_path / ".langalpha/runtime/selected/venv/bin/python"
        interpreter.parent.mkdir(parents=True)
        interpreter.write_text(f'#!/bin/sh\nexec "{sys.executable}" -S "$@"\n')
        interpreter.chmod(0o755)
    target = setup_token.ExchangeTarget(link, "ref", "test-computer")
    with pytest.raises(setup_token.ExchangeRuntimeError):
        await setup_token.mint("private-code", "private-state", "private-verifier", target=target)
    assert "test-computer" in caplog.text and missing in caplog.text
    assert "private-" not in caplog.text


@pytest.mark.parametrize(("failure", "code", "retryable"), [
    (setup_token.ExchangeIncomplete, "exchange_incomplete", False),
    (setup_token.ExchangeRuntimeError, "exchange_runtime", True),
    (httpx.ConnectError, "check_unavailable", True),
])
async def test_only_a_failure_before_sending_preserves_the_code(hosted, monkeypatch, failure, code, retryable):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    before = await home.sign_in.read()
    monkeypatch.setattr(setup_token, "mint", AsyncMock(side_effect=failure("failed")))
    with pytest.raises(OAuthRefusal) as exc:
        await flow.finish_sign_in(home, "code#" + before[2])
    assert (exc.value.error["code"], exc.value.error["retryable"]) == (code, retryable)
    assert (await home.sign_in.cache.get(home.sign_in.key) is not None) == retryable
    setup_token.mint.assert_awaited_once()


async def test_duplicate_during_validation_waits_for_the_saved_marker(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    raw = "code#" + (await home.sign_in.read())[2]
    validating, resume = asyncio.Event(), asyncio.Event()

    async def validate(*args, **kwargs):
        validating.set()
        await resume.wait()
        return "saved"

    monkeypatch.setattr(setup_token, "mint", AsyncMock(return_value=SimpleNamespace(**GRANT, email=None, expires_at=None)))
    monkeypatch.setattr(flow, "_save", validate)
    monkeypatch.setattr(home, "current", AsyncMock(return_value="saved"))
    async with asyncio.timeout(5):
        first = asyncio.create_task(flow.finish_sign_in(home, raw))
        await validating.wait()
        try:
            with pytest.raises(OAuthRefusal) as busy:
                await flow.finish_sign_in(home, raw)
            assert busy.value.status_code == 409 and busy.value.error["retryable"]
        finally:
            resume.set()
        assert await first == await flow.finish_sign_in(home, raw) == "saved"
    setup_token.mint.assert_awaited_once()
    launchers.get_computers_for_user.assert_awaited_once()


async def test_cancelled_exchange_cannot_send_the_same_code_again(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    raw = "code#" + (await home.sign_in.read())[2]
    monkeypatch.setattr(setup_token, "mint", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await flow.finish_sign_in(home, raw)
    with pytest.raises(OAuthRefusal) as ended:
        await flow.finish_sign_in(home, raw)
    assert ended.value.error["code"] == "no_pending_flow"
    setup_token.mint.assert_awaited_once()


async def test_failed_cleanup_does_not_mask_exchange_cancellation(hosted, monkeypatch, caplog):
    hosted.computers.append(hosted.cloud)
    home = saved.SavedHome("user")
    await flow.start_sign_in(home)
    stored, _, state = await home.sign_in.read()
    claim = AsyncMock(side_effect=ConnectionError("Redis unavailable"))
    monkeypatch.setattr(home.sign_in.cache, "claim", claim)
    monkeypatch.setattr(setup_token, "mint", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await flow.finish_sign_in(home, "code#" + state)
    claim.assert_awaited_once_with(home.sign_in.key, stored)
    setup_token.mint.assert_awaited_once()
    assert "could not retire cancelled sign-in" in caplog.text
    assert state not in caplog.text


async def test_a_cooldown_set_while_another_request_prepares_the_cli_is_honored(hosted, monkeypatch):
    hosted.computers.append(hosted.cloud)
    first, second = saved.SavedHome("user"), saved.SavedHome("user")
    await flow.start_sign_in(first)
    raw = "code#" + (await first.sign_in.read())[2]
    request = httpx.Request("POST", setup_token.TOKEN_URL)
    response = httpx.Response(429, request=request, headers={"Retry-After": "99"})
    error = httpx.HTTPStatusError("limited", request=request, response=response)
    monkeypatch.setattr(setup_token, "mint", AsyncMock(side_effect=error))
    installing, resume = asyncio.Event(), asyncio.Event()

    async def install(*args, **kwargs):
        if not installing.is_set():
            installing.set()
            await resume.wait()
        return "/cli"

    cli_install.ensure_cli.side_effect = install
    async with asyncio.timeout(5):
        slow = asyncio.create_task(flow.finish_sign_in(first, raw))
        await installing.wait()
        with pytest.raises(OAuthRefusal) as limited:
            await flow.finish_sign_in(second, raw)
        resume.set()
        with pytest.raises(OAuthRefusal) as held:
            await slow
    assert limited.value.status_code == held.value.status_code == 429
    assert held.value.headers["Retry-After"] == "99"
    setup_token.mint.assert_awaited_once()
