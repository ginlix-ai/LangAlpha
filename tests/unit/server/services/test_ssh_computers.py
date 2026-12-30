import pytest

from harness.core.sandbox.providers.ssh_errors import SSHConnectError

from harness.core.sandbox.providers._ssh_authorized_key import authorized_key_line

from src.server.services.ssh_computers import (
    computer_sharing_folder,
    computer_sharing_login,
    suggested_root_dir,
)

_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
)


def _ssh(root_dir, *, host="203.0.113.10", port=22, host_key=_KEY, kind="ssh"):
    return {
        "kind": kind,
        "name": "box",
        "root_dir": root_dir,
        "provider_config": {"host": host, "port": port, "host_key": host_key},
    }


@pytest.mark.parametrize(
    "root_dir",
    [
        "/home/ubuntu/langalpha",
        "/home/ubuntu/langalpha/sub",
        "/home/ubuntu",
    ],
)
def test_a_folder_in_or_around_anothers_is_refused(root_dir):
    sibling = _ssh("/home/ubuntu/langalpha")

    found = computer_sharing_folder(
        [sibling], host="203.0.113.10", port=22, host_key=_KEY, root_dir=root_dir
    )

    assert found is sibling


def test_a_folder_named_in_other_letter_case_is_another_folder():
    """On a disk that keeps case they are two folders; a Mac's disk, which
    takes either, has the probe spell the folder as the disk does, and the
    create checks that spelling again before it commits."""
    found = computer_sharing_folder(
        [_ssh("/home/ubuntu/langalpha")],
        host="203.0.113.10",
        port=22,
        host_key=_KEY,
        root_dir="/home/ubuntu/LangAlpha/sub",
    )

    assert found is None


def test_a_name_prefix_is_not_a_parent():
    found = computer_sharing_folder(
        [_ssh("/home/ubuntu/langalpha")],
        host="203.0.113.10",
        port=22,
        host_key=_KEY,
        root_dir="/home/ubuntu/langalpha-2",
    )

    assert found is None


def test_the_same_machine_by_another_name_still_counts():
    # The pinned host key identifies it however the user spelled the address.
    found = computer_sharing_folder(
        [_ssh("/srv/la", host="box.example.com")],
        host="203.0.113.10",
        port=22,
        host_key=_KEY,
        root_dir="/srv/la",
    )

    assert found is not None


def test_other_machines_and_hosted_computers_are_ignored():
    found = computer_sharing_folder(
        [
            _ssh("/srv/la", host="198.51.100.7", host_key="ssh-ed25519 AAAAother"),
            _ssh("/home/workspace", kind="daytona"),
        ],
        host="203.0.113.10",
        port=22,
        host_key=_KEY,
        root_dir="/srv/la",
    )

    assert found is None


def test_a_new_computer_works_in_langalpha_in_the_home():
    assert (
        suggested_root_dir(
            [], home="/home/ubuntu", host_key=_KEY, host="203.0.113.10", port=22
        )
        == "/home/ubuntu/langalpha"
    )


def test_a_folder_another_computer_uses_is_passed_over():
    assert (
        suggested_root_dir(
            [_ssh("/home/ubuntu/langalpha")],
            home="/home/ubuntu",
            host_key=_KEY,
            host="203.0.113.10",
            port=22,
        )
        == "/home/ubuntu/langalpha-2"
    )


def test_a_folder_another_computers_mark_holds_is_passed_over():
    """A computer of another account or another server marked it: no row the
    suggestion reads has it, so only the probe's look at the machine does."""
    assert (
        suggested_root_dir(
            [_ssh("/home/ubuntu/langalpha-2")],
            home="/home/ubuntu",
            host_key=_KEY,
            host="203.0.113.10",
            port=22,
            held=["/home/ubuntu/langalpha"],
        )
        == "/home/ubuntu/langalpha-3"
    )


def test_a_leading_double_slash_names_the_same_folder():
    # normpath keeps "//", which the nesting check would read as another tree.
    from src.server.models.computer import ComputerSSHSpec

    spec = ComputerSSHSpec(
        host="203.0.113.10",
        port=22,
        username="ubuntu",
        host_key=_KEY,
        root_dir="//home/ubuntu/langalpha/sub/",
    )

    assert spec.root_dir == "/home/ubuntu/langalpha/sub"
    assert (
        computer_sharing_folder(
            [_ssh("/home/ubuntu/langalpha")],
            host="203.0.113.10",
            port=22,
            host_key=_KEY,
            root_dir=spec.root_dir,
        )
        is not None
    )


def _login(computer_id, *, username="ubuntu", tunnel="", status="running", **target):
    computer = _ssh("/home/ubuntu/langalpha", **target)
    computer["provider_config"].update(username=username, tunnel=tunnel)
    return {**computer, "computer_id": computer_id, "name": computer_id, "status": status}


@pytest.mark.parametrize(
    "other",
    [
        _login("b"),
        _login("b", host="box.example.com"),
        _login("b", host_key="ssh-ed25519 AAAArekeyed"),
    ],
    ids=["same-target", "another-address", "another-host-key"],
)
def test_another_computer_on_the_login_keeps_the_key(other):
    """The host key or the address is enough, as for a folder: a clone taken
    for the same machine only leaves the key in place."""
    removed = _login("a")

    assert computer_sharing_login([removed, other], removed) is other


@pytest.mark.parametrize(
    "other",
    [
        _login("b", username="root"),
        _login("b", host="198.51.100.7", host_key="ssh-ed25519 AAAAother"),
        _login("b", status="deleted"),
        {**_login("b"), "kind": "daytona"},
    ],
    ids=["another-user", "another-machine", "deleted", "hosted"],
)
def test_nothing_else_keeps_it(other):
    removed = _login("a")

    assert computer_sharing_login([removed, other], removed) is None


def test_a_tunneled_machine_counts_by_its_tunnel_not_its_name():
    """Its host is only a name, which another machine may have too."""
    removed = _login("a", tunnel="t-1", host_key="ssh-ed25519 AAAAone")
    same = _login("b", tunnel="t-1", host_key="ssh-ed25519 AAAArekeyed")
    namesake = _login("c", tunnel="t-2", host_key="ssh-ed25519 AAAAtwo")

    assert computer_sharing_login([namesake, same], removed) is same
    assert computer_sharing_login([namesake], removed) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limit", "held", "refused"),
    [(20, 19, False), (20, 20, True), (1, 1, True), (0, 500, False)],
    ids=["under", "at", "one", "no-limit"],
)
async def test_the_limit_counts_live_ssh_computers(monkeypatch, limit, held, refused):
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from src.server.services import ssh_computers

    count = AsyncMock(return_value=held)
    monkeypatch.setattr(ssh_computers, "count_live_computers_of_kind", count)
    settings = SSHConfig(max_computers_per_user=limit)

    if not refused:
        await ssh_computers.check_ssh_capacity("user-1", settings)
        return
    with pytest.raises(ssh_computers.SSHComputerLimit) as caught:
        await ssh_computers.check_ssh_capacity("user-1", settings)
    count.assert_awaited_once_with("user-1", "ssh")
    assert caught.value.detail() == {
        "code": "ssh_computer_limit",
        "message": str(caught.value),
        "limit": limit,
    }
    assert str(caught.value) == (
        "You can have only 1 SSH computer. Remove it to add another."
        if limit == 1
        else f"You can have up to {limit} SSH computers. Remove one to add another."
    )


@pytest.mark.parametrize(
    "existing",
    [None, b"", b"ssh-rsa AAAAold old@host", b"ssh-rsa AAAAold old@host\n"],
    ids=["no-file", "empty", "no-trailing-newline", "trailing-newline"],
)
def test_the_key_command_adds_one_line_whatever_the_file_holds(tmp_path, existing):
    """A file whose last line lacks its newline would otherwise have the key
    glued onto that line, and neither key would work."""
    import subprocess

    from src.server.services.ssh_key_install import authorized_keys_command

    key = authorized_key_line(f"{_KEY} langalpha")
    keys = tmp_path / ".ssh" / "authorized_keys"
    if existing is not None:
        keys.parent.mkdir()
        keys.write_bytes(existing)
    command = authorized_keys_command(key)

    for _ in range(2):
        subprocess.run(["sh", "-c", command], env={"HOME": str(tmp_path)}, check=True)

    old = [existing.decode().strip()] if existing else []
    assert keys.read_text() == "".join(f"{line}\n" for line in [*old, key])
    assert keys.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("login_from", [[], ["203.0.113.7", "2001:db8::/32"]])
@pytest.mark.parametrize("shell", ["sh", "dash", "bash", "zsh", "csh", "tcsh", "fish"])
def test_the_key_command_writes_the_line_as_is_from_any_login_shell(
    tmp_path, shell, login_from
):
    """The user pastes the command into whatever shell their login has, and
    the line's ``from="..."`` holds quotes each must pass through untouched."""
    import shutil
    import subprocess

    from src.server.services.ssh_key_install import authorized_keys_command

    path = shutil.which(shell)
    if path is None:
        pytest.skip(f"{shell} is not installed")
    line = authorized_key_line(f"{_KEY} langalpha", login_from)

    subprocess.run(
        [path, "-c", authorized_keys_command(line)],
        env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"},
        check=True,
    )

    assert (tmp_path / ".ssh" / "authorized_keys").read_text() == f"{line}\n"


@pytest.mark.asyncio
async def test_a_host_key_that_does_not_parse_is_refused_before_dialing(monkeypatch):
    """It matches the model's shape check, then fails to parse in the dial as
    a ValueError, which create would answer as a 404. Nothing is dialed, so
    none of the hour's dials is spent."""
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh_errors import SSHConnectError
    from src.server.models.computer import ComputerSSHSpec
    from src.server.services import ssh_computers

    dial = AsyncMock()
    spend = AsyncMock()
    monkeypatch.setattr(ssh_computers, "probe", dial)
    monkeypatch.setattr(ssh_computers, "spend_dials", spend)
    monkeypatch.setattr(ssh_computers, "has_client_key", AsyncMock(return_value=True))
    monkeypatch.setattr(ssh_computers, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(
        ssh_computers, "count_live_computers_of_kind", AsyncMock(return_value=0)
    )
    spec = ComputerSSHSpec(
        host="203.0.113.10", port=22, username="dev", host_key="ssh-ed25519 AAAA"
    )

    with pytest.raises(SSHConnectError) as caught:
        await ssh_computers.plan_create("user-1", spec, settings=SSHConfig())

    assert caught.value.code == "host_key_invalid"
    dial.assert_not_awaited()
    spend.assert_not_awaited()


def test_a_listing_fingerprints_a_key_as_the_provider_does():
    """The listing works it out without the provider's key parser, so the two
    must not drift: the dialog compares one with the other."""
    from harness.core.sandbox.providers import ssh
    from src.server.services.ssh_computer_info import host_key_fingerprint

    minted = ssh.generate_client_key("langalpha").public_key
    for line in (_KEY, f"{_KEY} root@box", minted):
        assert host_key_fingerprint(line) == ssh.public_key_fingerprint(line)
    assert host_key_fingerprint("ssh-ed25519 not*base64") is None


@pytest.mark.parametrize(("stored", "helper"), [(True, True), (None, False)])
def test_a_listing_says_whether_the_helper_answers_for_the_machine(stored, helper):
    """A computer added before the helper existed has no such key."""
    from src.server.services.ssh_computer_info import ssh_info

    computer = _ssh("/home/ubuntu/langalpha")
    if stored is not None:
        computer["provider_config"]["helper"] = stored

    assert ssh_info(computer).helper is helper


@pytest.mark.parametrize(
    ("state", "connected", "elsewhere"),
    [
        ("live", True, False),
        ("down", False, False),
        ("paired_elsewhere", False, True),
        # The gateway restarting or down: not known, rather than every
        # machine shown disconnected.
        ("unsettled", None, False),
    ],
)
def test_a_listing_says_when_the_machine_paired_elsewhere(state, connected, elsewhere):
    from src.server.services.ssh_computer_info import ssh_info

    tunnel_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    computer = _ssh("/Users/alex/langalpha", host="mac")
    computer["provider_config"]["tunnel"] = tunnel_id

    info = ssh_info(computer, {tunnel_id: {"state": state}})
    assert info.tunnel_connected is connected
    assert info.paired_elsewhere is elsewhere


def test_a_listing_names_the_port_a_tunneled_machine_connects_out_to(monkeypatch):
    """The port the deployment hands out in pairings, not the default one."""
    from src.server.services.ssh_computer_info import ssh_info

    monkeypatch.delenv("SSH_GATEWAY_PUBLIC_ADDRESS", raising=False)
    monkeypatch.setenv("SSH_GATEWAY_ADDRESS", "gateway.example.com:2762")
    computer = _ssh("/home/ubuntu/langalpha")
    assert ssh_info(computer).gateway_port is None

    computer["provider_config"]["tunnel"] = "0f8fad5b-d9cb-469f-a165-70867728950e"
    assert ssh_info(computer).gateway_port == 2762
    monkeypatch.setenv("SSH_GATEWAY_PUBLIC_ADDRESS", "tunnel.example.com:443")
    assert ssh_info(computer).gateway_port == 443


def test_a_listing_survives_a_gateway_address_with_no_port_number(monkeypatch, caplog):
    """A misset display address costs the port, not the computer list."""
    from src.server.services.ssh_computer_info import ssh_info

    monkeypatch.setenv("SSH_GATEWAY_ADDRESS", "gateway.example.com:2762")
    monkeypatch.setenv("SSH_GATEWAY_PUBLIC_ADDRESS", "tunnel.example.com:notaport")
    computer = _ssh("/home/ubuntu/langalpha")
    computer["provider_config"]["tunnel"] = "0f8fad5b-d9cb-469f-a165-70867728950e"
    with caplog.at_level("WARNING"):
        info = ssh_info(computer)
        ssh_info(computer)
    assert info.tunnel is True
    assert info.gateway_port is None
    assert sum("Gateway address unreadable" in r.message for r in caplog.records) <= 1


def _asleep_row(tunnel_id: str, since, **fields) -> dict:
    return {
        "tunnel_id": tunnel_id,
        "state": "down",
        "live": False,
        "health": "asleep",
        "health_since": since,
        "health_detail": {"cause": "system sleep"},
        "helper_version": "0.2.0",
        "disconnected_at": since,
        **fields,
    }


def test_a_listing_says_why_the_machine_is_away_as_its_helper_said():
    from datetime import datetime, timedelta, timezone

    from src.server.services.ssh_computer_info import ssh_info

    tunnel_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    computer = _ssh("/Users/alex/langalpha", host="mac")
    computer["provider_config"]["tunnel"] = tunnel_id
    since = datetime.now(timezone.utc) - timedelta(minutes=3)
    row = _asleep_row(tunnel_id, since, keep_awake=False)

    info = ssh_info(computer, {tunnel_id: row})
    assert info.health.model_dump(exclude_none=True) == {
        "reason": "asleep",
        "since": since,
        "detail": {"cause": "system sleep"},
        "helper_version": "0.2.0",
        "crashes_24h": 0,
        "drops_24h": 0,
        "slow": False,
    }
    assert info.keep_awake is False
    # Unknown with no tunnel rows read, as whether it is up is.
    assert ssh_info(computer).health is None
    assert ssh_info(computer).keep_awake is None


@pytest.mark.parametrize("helper", [True, False])
def test_a_helper_connected_a_while_without_a_hello_is_outdated(helper):
    """Only the app's helper is asked to update; a pairing script's tunnel
    never says hello."""
    from datetime import datetime, timedelta, timezone

    from src.server.services.ssh_computer_info import ssh_info

    tunnel_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    computer = _ssh("/Users/alex/langalpha", host="mac")
    computer["provider_config"].update(tunnel=tunnel_id, helper=helper)
    row = {
        "tunnel_id": tunnel_id,
        "state": "live",
        "live": True,
        "connected_at": datetime.now(timezone.utc) - timedelta(minutes=5),
    }

    assert ssh_info(computer, {tunnel_id: row}).helper_outdated is helper
    assert ssh_info(computer).helper_outdated is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "says"),
    [
        (None, "The machine is not connected."),
        ("asleep", "The machine has been asleep since"),
        ("silent-helper", "with Remote control on, or, on Linux, reconnect it"),
        ("silent-script", "check that it has internet; it reconnects by itself."),
    ],
)
async def test_a_tunnel_down_says_why_from_one_read_of_its_row(monkeypatch, row, says):
    """The not-connected error every caller gets is worded from the same row
    the down check reads, and names the helper only where one runs."""
    from datetime import datetime, timedelta, timezone

    import src.server.services.ssh_tunnel_reach as module

    tunnel_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    lost = datetime.now(timezone.utc) - timedelta(hours=1)
    rows = {
        None: None,
        "asleep": _asleep_row(tunnel_id, lost),
        "silent-helper": _asleep_row(tunnel_id, lost, health=None),
        "silent-script": _asleep_row(tunnel_id, lost, health=None, helper_version=None),
    }
    reads = []

    async def computer_tunnel(computer_id, tunnel):
        reads.append((computer_id, tunnel))
        return True, rows[row]

    monkeypatch.setattr(module, "computer_tunnel", computer_tunnel)
    with pytest.raises(SSHConnectError) as raised:
        await module.refuse_if_tunnel_down("c1", "ssh", {"tunnel": tunnel_id})

    assert reads == [("c1", tunnel_id)]
    assert raised.value.code == "not_connected"
    assert says in str(raised.value)


@pytest.mark.asyncio
async def test_a_tunnel_that_is_not_down_is_dialed(monkeypatch):
    import src.server.services.ssh_tunnel_reach as module

    async def computer_tunnel(computer_id, tunnel):
        return False, None

    monkeypatch.setattr(module, "computer_tunnel", computer_tunnel)
    assert await module.tunnel_not_connected("c1", "t1") is None
    await module.refuse_if_tunnel_down("c1", "ssh", {"tunnel": "t1"})


@pytest.mark.parametrize(("settled", "connected"), [(True, False), (False, None)])
@pytest.mark.asyncio
async def test_a_tunnel_no_longer_there_is_down_only_once_the_gateway_settled(
    monkeypatch, settled, connected
):
    """As the shared down predicate judges it: a gateway still taking its
    machines back has not found any of them gone."""
    from unittest.mock import AsyncMock

    import src.server.services.ssh_computer_info as module

    tunnel_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    computer = _ssh("/Users/alex/langalpha", host="mac")
    computer["provider_config"]["tunnel"] = tunnel_id
    monkeypatch.setattr(module, "get_tunnels", AsyncMock(return_value={}))
    monkeypatch.setattr(module, "gateway_settled", AsyncMock(return_value=settled))

    tunnels = await module.tunnels_for("user-1", [computer])

    assert module.ssh_info(computer, tunnels).tunnel_connected is connected


@pytest.mark.parametrize(("os", "stored"), [("Darwin", "Darwin"), ("", None)])
def test_a_new_computer_keeps_its_system_only_when_the_probe_named_one(os, stored):
    """The deployment may not set it, so a system left out stays unknown."""
    from src.server.services.ssh_computers import provider_config_for

    config = provider_config_for(
        "user-1", host="203.0.113.10", port=22, username="dev", host_key=_KEY, os=os
    )

    assert config.get("os") == stored
    assert ("os" in config) is bool(stored)


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["MacBook Pro", ""])
async def test_a_macs_model_builds_a_provider_and_reaches_the_listing(
    monkeypatch, model
):
    """The model is display data. ``provider_config`` refuses any key the
    provider is not built from, so a model there failed every create, session
    and usage read of the Mac it was probed on."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh import SSHProbe
    from src.server.models.computer import ComputerSSHSpec
    from src.server.services import ssh_computer_info, ssh_computers
    from src.server.services.computer_manager._providers import ProviderMixin

    found = SSHProbe(
        host_key=_KEY,
        fingerprint="SHA256:x",
        os="Darwin",
        arch="arm64",
        distro="macOS 26.1",
        home="/Users/dev",
        shell="/bin/zsh",
        is_root=False,
        has_sudo=False,
        disk_free_bytes=None,
        supported=True,
        hostname="studio",
        model=model,
    )
    monkeypatch.setattr(ssh_computers, "check_ssh_capacity", AsyncMock())
    monkeypatch.setattr(ssh_computers, "has_client_key", AsyncMock(return_value=True))
    monkeypatch.setattr(ssh_computers, "spend_dials", AsyncMock())
    monkeypatch.setattr(ssh_computers, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "probe", AsyncMock(return_value=found))
    monkeypatch.setattr(
        ssh_computers, "get_computers_for_user", AsyncMock(return_value=[])
    )
    spec = ComputerSSHSpec(
        host="203.0.113.10",
        port=22,
        username="dev",
        host_key=_KEY,
        root_dir="/Users/dev/langalpha",
    )

    plan = await ssh_computers.plan_create("user-1", spec, settings=SSHConfig())
    kwargs = plan.create_kwargs()

    manager = SimpleNamespace(
        config=SimpleNamespace(
            to_core_config=lambda: SimpleNamespace(
                sandbox=SimpleNamespace(settings_for=lambda kind: SSHConfig())
            )
        )
    )
    settings = ProviderMixin._provider_settings(
        manager, "ssh", kwargs["provider_config"]
    )
    assert settings.os == "Darwin"
    row = {
        "kind": "ssh",
        "provider_config": kwargs["provider_config"],
        "config": kwargs["config"],
    }
    assert ssh_computer_info.ssh_info(row).model == (model or None)


@pytest.mark.asyncio
@pytest.mark.parametrize("note", ["Its line cannot hold the addresses.", None])
async def test_what_a_start_says_of_the_key_line_reaches_the_computer(
    monkeypatch, note
):
    """A start tells the server, which keeps it on every computer of that
    login there, and each shows it in its details."""
    kept = []

    async def record(user_id, **where):
        kept.append((user_id, where))
        return 1

    from types import SimpleNamespace

    from src.server.services import ssh_computer_info, ssh_computers

    monkeypatch.setattr(ssh_computers, "record_key_line_note", record)
    target = SimpleNamespace(
        key_owner="user-1", host="box", port=22, username="dev", tunnel=None
    )

    await ssh_computers._record_key_line_note(target, note)

    assert kept == [
        (
            "user-1",
            {"host": "box", "port": 22, "username": "dev", "tunnel": "", "note": note},
        )
    ]
    row = {
        "kind": "ssh",
        "provider_config": {"host": "box", "port": 22, "username": "dev"},
        "config": {"key_line_note": note},
    }
    assert ssh_computer_info.ssh_info(row).key_line_note == note


@pytest.mark.asyncio
async def test_why_a_python_update_is_on_hold_reaches_the_computer(monkeypatch):
    from harness.core.sandbox.providers._ssh_shortfall import Shortfall
    from src.server.services import ssh_computer_info, ssh_computers

    kept = []

    async def record(user_id, sandbox_id, note):
        kept.append((user_id, sandbox_id, note))

    monkeypatch.setattr(ssh_computers, "record_runtime_note", record)
    await ssh_computers._record_runtime_note("u1", "s1", Shortfall("packages", "why", ("torch",)))
    await ssh_computers._record_runtime_note("u1", "s1", None)

    assert kept[1] == ("u1", "s1", None)
    note = kept[0][2]
    shown = ssh_computer_info.ssh_info({
        "kind": "ssh",
        "provider_config": {"host": "box", "port": 22, "username": "dev"},
        "config": {"runtime_note": note},
    }).runtime_note
    assert (shown.kind, shown.packages, shown.reason) == ("packages", ["torch"], "why")
    assert shown.at.tzinfo
    # A newer build's kind, met after a rollback, must not cost the list.
    note["kind"] = "memory"
    assert ssh_computer_info.ssh_info({
        "kind": "ssh", "provider_config": {"host": "box"}, "config": {"runtime_note": note},
    }).runtime_note.kind == "memory"
    assert ssh_computer_info.ssh_info({
        "kind": "ssh", "provider_config": {"host": "box"}, "config": {"runtime_note": {"kind": 3}},
    }).runtime_note is None


# -- Taking over a folder another computer marked ---------------------------

_MARKED = "dd44d9d0ddb144d6b135d767eaecc5b7"


def _marked_spec(**extra):
    from src.server.models.computer import ComputerSSHSpec

    return ComputerSSHSpec(
        host="203.0.113.10",
        port=22,
        username="dev",
        host_key=_KEY,
        root_dir="/Users/dev/langalpha",
        **extra,
    )


def _plan_create_against(monkeypatch, *, computers, probe):
    from unittest.mock import AsyncMock

    from src.server.services import ssh_computers

    monkeypatch.setattr(ssh_computers, "check_ssh_capacity", AsyncMock())
    monkeypatch.setattr(ssh_computers, "has_client_key", AsyncMock(return_value=True))
    monkeypatch.setattr(ssh_computers, "spend_dials", AsyncMock())
    monkeypatch.setattr(ssh_computers, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "probe", probe)
    monkeypatch.setattr(
        ssh_computers, "get_computers_for_user", AsyncMock(return_value=computers)
    )


def _theirs(status="running"):
    # On another machine, so only its id ties it to the folder's mark.
    row = _ssh("/home/ubuntu/langalpha", host="198.51.100.7")
    return {**row, "status": status, "provider_ref": _MARKED}


@pytest.mark.asyncio
async def test_a_take_over_leaves_the_computer_it_names_until_the_create_is_decided(
    monkeypatch,
):
    """The plan's probe only lets the mark pass; the recheck, under the lock
    the insert holds, is what stops and clears that computer."""
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from src.server.services import ssh_computers

    probe = AsyncMock(side_effect=RuntimeError("stop"))
    _plan_create_against(monkeypatch, computers=[], probe=probe)

    with pytest.raises(RuntimeError):
        await ssh_computers.plan_create(
            "user-1", _marked_spec(take_over=_MARKED), settings=SSHConfig()
        )

    assert probe.await_args.kwargs["taking_over"] == _MARKED
    assert _MARKED not in probe.await_args.kwargs["reclaim"]

    take_over = AsyncMock()
    monkeypatch.setattr(ssh_computers.ssh_provider, "take_over_root", take_over)
    plan = ssh_computers.SSHCreatePlan(
        spec=_marked_spec(take_over=_MARKED),
        provider_config={},
        root_dir="/Users/dev/langalpha",
        default_name="box",
        settings=SSHConfig(),
    )

    await plan.recheck("user-1")

    assert take_over.await_args.kwargs["owner"] == _MARKED
    assert take_over.await_args.kwargs["root_dir"] == "/Users/dev/langalpha"


@pytest.mark.asyncio
async def test_a_take_over_finding_the_callers_own_mark_says_it_is_theirs(monkeypatch):
    """Marked meanwhile by one of the caller's own computers: never offered."""
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh_errors import SSHFolderMarked
    from src.server.services import ssh_computers

    _plan_create_against(monkeypatch, computers=[_theirs()], probe=AsyncMock())
    monkeypatch.setattr(
        ssh_computers.ssh_provider,
        "take_over_root",
        AsyncMock(side_effect=SSHFolderMarked("marked", _MARKED)),
    )
    monkeypatch.setattr(ssh_computers, "_unshared_root_dir", AsyncMock())
    plan = ssh_computers.SSHCreatePlan(
        spec=_marked_spec(take_over="ee55e0e0eee155e7c246e878fbfdd6c8"),
        provider_config={},
        root_dir="/Users/dev/langalpha",
        default_name="box",
        settings=SSHConfig(),
    )

    with pytest.raises(ssh_computers.SSHFolderTaken, match='Your computer "box"'):
        await plan.recheck("user-1")


@pytest.mark.asyncio
async def test_a_refused_take_over_create_never_clears_the_computer(monkeypatch):
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from src.server.services import ssh_computers

    probe = AsyncMock()
    _plan_create_against(monkeypatch, computers=[], probe=probe)
    take_over = AsyncMock()
    monkeypatch.setattr(ssh_computers.ssh_provider, "take_over_root", take_over)
    monkeypatch.setattr(
        ssh_computers,
        "check_ssh_capacity",
        AsyncMock(side_effect=ssh_computers.SSHComputerLimit("full")),
    )
    plan = ssh_computers.SSHCreatePlan(
        spec=_marked_spec(take_over=_MARKED),
        provider_config={},
        root_dir="/Users/dev/langalpha",
        default_name="box",
        settings=SSHConfig(),
    )

    with pytest.raises(ssh_computers.SSHComputerLimit):
        await plan.recheck("user-1")

    take_over.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_live_computer_of_the_callers_is_never_taken_over(monkeypatch):
    """Clearing it would stop a computer the caller still has; removing it
    is how its folder frees."""
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from src.server.services import ssh_computers

    probe = AsyncMock()
    _plan_create_against(monkeypatch, computers=[_theirs()], probe=probe)

    with pytest.raises(ssh_computers.SSHFolderTaken, match='Your computer "box"'):
        await ssh_computers.plan_create(
            "user-1", _marked_spec(take_over=_MARKED), settings=SSHConfig()
        )

    probe.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_mark_of_the_callers_own_computer_is_not_offered_to_take_over(
    monkeypatch,
):
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh_errors import SSHFolderMarked
    from src.server.services import ssh_computers

    probe = AsyncMock(side_effect=SSHFolderMarked("marked", _MARKED))
    _plan_create_against(monkeypatch, computers=[_theirs()], probe=probe)

    with pytest.raises(ssh_computers.SSHFolderTaken, match='Your computer "box"'):
        await ssh_computers.plan_create("user-1", _marked_spec(), settings=SSHConfig())


@pytest.mark.asyncio
async def test_a_mark_of_a_computer_the_caller_does_not_have_is_offered(monkeypatch):
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh_errors import SSHFolderMarked
    from src.server.services import ssh_computers

    probe = AsyncMock(side_effect=SSHFolderMarked("marked", _MARKED))
    # Removed, so the probe would have cleared its mark had it been this one.
    _plan_create_against(monkeypatch, computers=[], probe=probe)

    with pytest.raises(SSHFolderMarked) as caught:
        await ssh_computers.plan_create("user-1", _marked_spec(), settings=SSHConfig())

    assert caught.value.detail() == {
        "code": "folder_marked",
        "message": "marked",
        "owner": _MARKED,
    }


@pytest.mark.parametrize("take_over", ["../..", "c1", _MARKED.upper(), _MARKED + "0"])
def test_a_take_over_names_only_a_machine_id(take_over):
    """It becomes a path on the machine, whose folder is deleted."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        _marked_spec(take_over=take_over)


_TUNNEL = "00000000-0000-0000-0000-0000000000aa"


@pytest.mark.parametrize(
    ("computer", "tunnels", "unreachable"),
    [
        (None, {}, False),
        ({"kind": "daytona", "provider_config": {}}, {}, False),
        ({"kind": "ssh", "provider_config": {"host": "h"}}, {}, False),
        ({"kind": "ssh", "provider_config": {"tunnel": _TUNNEL}}, {_TUNNEL: {"live": True}}, False),
        ({"kind": "ssh", "provider_config": {"tunnel": _TUNNEL}}, {_TUNNEL: {"live": False}}, True),
        ({"kind": "ssh", "provider_config": {"tunnel": _TUNNEL}}, {}, True),
        (
            {"kind": "ssh", "status": "deleted", "provider_config": {"tunnel": _TUNNEL}},
            {},
            False,
        ),
    ],
)
@pytest.mark.asyncio
async def test_only_a_tunneled_machine_whose_tunnel_is_down_is_unreachable(
    monkeypatch, computer, tunnels, unreachable
):
    import src.server.services.ssh_tunnel_reach as module

    async def computer_tunnel_down(computer_id, *, conn=None):
        assert computer_id == "c1"
        return not (tunnels.get(_TUNNEL) or {}).get("live")

    monkeypatch.setattr(module, "computer_tunnel_down", computer_tunnel_down)
    if computer is not None:
        computer = {"computer_id": "c1", **computer}
    assert await module.computer_unreachable(computer) is unreachable


@pytest.mark.asyncio
async def test_a_workspace_is_away_only_while_its_computer_cannot_be_reached(monkeypatch):
    import src.server.services.ssh_tunnel_reach as module

    computer = {"computer_id": "c1", "kind": "ssh", "provider_config": {"tunnel": _TUNNEL}}
    live = {"value": False}

    async def get_computer_for_workspace(workspace_id, *, conn=None):
        return computer

    async def computer_tunnel_down(computer_id, *, conn=None):
        return not live["value"]

    monkeypatch.setattr(module, "get_computer_for_workspace", get_computer_for_workspace)
    monkeypatch.setattr(module, "computer_tunnel_down", computer_tunnel_down)
    assert (await module.computer_away("w1"))["computer_id"] == "c1"
    live["value"] = True
    assert await module.computer_away("w1") is None


@pytest.mark.asyncio
async def test_a_create_naming_no_folder_lands_beside_another_computers(monkeypatch):
    """What a This Mac pairing sends: the default folder another account's
    computer marked is passed over, never offered to take over, and one the
    caller's own removed computer still marks is the caller's to reclaim."""
    from dataclasses import replace
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh import SSHProbe
    from src.server.models.computer import ComputerSSHSpec
    from src.server.services import ssh_computers

    removed = "0f0ce0f31bf24f099e563c7a01b9d470"
    found = SSHProbe(
        host_key=_KEY,
        fingerprint="SHA256:x",
        os="Darwin",
        arch="arm64",
        distro="macOS 26.1",
        home="/Users/dev",
        shell="/bin/zsh",
        is_root=False,
        has_sudo=False,
        disk_free_bytes=None,
        supported=True,
        root_marks={
            "/Users/dev/langalpha": _MARKED,
            "/Users/dev/langalpha-2": removed,
        },
    )

    async def probe(*_args, root_dir=None, **_kwargs):
        return replace(found, root_dir=root_dir or "")

    gone = {
        **_ssh("/Users/dev/elsewhere", host="198.51.100.7"),
        "status": "deleted",
        "provider_ref": removed,
    }
    _plan_create_against(monkeypatch, computers=[gone], probe=AsyncMock(side_effect=probe))
    spec = ComputerSSHSpec(host="203.0.113.10", port=22, username="dev", host_key=_KEY)

    plan = await ssh_computers.plan_create("user-1", spec, settings=SSHConfig())

    assert plan.root_dir == "/Users/dev/langalpha-2"
    assert ssh_computers.probe.await_args.kwargs["reclaim"] == [removed]
    assert ssh_computers.probe.await_args.kwargs["taking_over"] is None


def _refusing(monkeypatch, server_version):
    """``probe`` against a machine whose sshd refused the key."""
    from unittest.mock import AsyncMock

    from harness.core.sandbox.providers.ssh_errors import SSHConnectError
    from src.server.services import ssh_computers

    monkeypatch.setattr(
        ssh_computers.ssh_provider,
        "probe_ssh_target",
        AsyncMock(
            side_effect=SSHConnectError(
                "auth_failed", "refused", server_version=server_version
            )
        ),
    )


async def _probe(login_from=()):
    import asyncssh

    from harness.config.core import SSHConfig
    from src.server.services.ssh_computers import probe

    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384", comment="langalpha")
    settings = SSHConfig(login_from=list(login_from))
    await probe(
        key.export_private_key().decode(),
        settings=settings,
        host="nas.example",
        port=22,
        username="admin",
    )
    raise AssertionError("the probe was refused")  # pragma: no cover


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "server_version",
    ["SSH-2.0-OpenSSH_6.6.1p1 Ubuntu-2ubuntu2", "SSH-2.0-dropbear_2022.83"],
    ids=["openssh-6.6", "dropbear"],
)
@pytest.mark.parametrize("login_from", [[], ["203.0.113.7"]])
async def test_a_key_refused_by_an_sshd_older_than_its_line_says_so(
    monkeypatch, tmp_path, server_version, login_from
):
    """An sshd that predates ``restrict`` drops the whole line the install
    wrote, so the refusal names that and offers the line such a server takes,
    the one a start would converge it to, except where it would drop the
    deployment's ``from=``, which Dropbear does not know."""
    import subprocess

    from harness.core.sandbox.providers.ssh_errors import SSHConnectError

    _refusing(monkeypatch, server_version)

    with pytest.raises(SSHConnectError) as caught:
        await _probe(login_from)

    failure = caught.value
    message = str(failure)
    assert failure.code == "key_line_refused"
    assert failure.answered
    assert message.startswith("admin@nas.example did not accept our key.")
    assert "OpenSSH 7.2 or later" in message
    dropbear = "dropbear" in server_version
    assert ("is Dropbear" in message) is dropbear
    if dropbear and login_from:
        assert "sh -c" not in message
        assert "cannot limit the addresses" in message
        return
    command = message[message.index("sh -c") :]
    subprocess.run(["sh", "-c", command], env={"HOME": str(tmp_path)}, check=True)
    [line] = (tmp_path / ".ssh" / "authorized_keys").read_text().splitlines()
    public = line.split(" ", 1)[1]  # past the options, which hold no space
    assert line == authorized_key_line(public, login_from, restrict=False)
    assert not line.startswith("restrict") and ",restrict" not in line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "server_version",
    ["SSH-2.0-OpenSSH_9.6p1", "SSH-2.0-OpenSSH_7.2", "SSH-2.0-LangAlphaHelper_1.4", ""],
    ids=["current", "first-with-restrict", "helper", "unknown"],
)
async def test_any_other_refused_key_stays_auth_failed(monkeypatch, server_version):
    from harness.core.sandbox.providers.ssh_errors import SSHConnectError

    _refusing(monkeypatch, server_version)

    with pytest.raises(SSHConnectError) as caught:
        await _probe()

    assert caught.value.code == "auth_failed"
    assert str(caught.value) == "refused"


@pytest.mark.asyncio
async def test_linux_profile_requires_a_release_and_survives_create(monkeypatch):
    from unittest.mock import AsyncMock

    from harness.config.core import SSHConfig
    from harness.core.sandbox.providers.ssh import SSHProbe
    from src.server.models.computer import ComputerSSHSpec
    from src.server.services import ssh_computers

    found = SSHProbe(
        host_key=_KEY, fingerprint="SHA256:x", os="Linux", arch="x86_64",
        distro="Ubuntu", home="/home/dev", shell="/bin/bash", is_root=False,
        has_sudo=False, disk_free_bytes=None, supported=True, root_dir="/home/dev/la",
    )
    _plan_create_against(monkeypatch, computers=[], probe=AsyncMock(return_value=found))
    spec = ComputerSSHSpec(
        host="203.0.113.10", username="dev", host_key=_KEY, root_dir=found.root_dir,
    )
    monkeypatch.delenv("SSH_RELEASE_DIR", raising=False)
    assert spec.runtime_profile == "full" and not spec.reuse_dependencies
    plan = await ssh_computers.plan_create("user-1", spec, settings=SSHConfig())
    assert "runtime_profile" not in plan.provider_config
    choice = spec.model_copy(update={"runtime_profile": "minimal", "reuse_dependencies": True})
    with pytest.raises(SSHConnectError, match="unavailable"):
        await ssh_computers.plan_create("user-1", choice, settings=SSHConfig())
    monkeypatch.setattr(ssh_computers, "profiles_available", lambda os, arch: True)
    plan = await ssh_computers.plan_create("user-1", choice, settings=SSHConfig())
    assert plan.provider_config["runtime_profile"] == "minimal"
    assert plan.provider_config["reuse_dependencies"] is True
