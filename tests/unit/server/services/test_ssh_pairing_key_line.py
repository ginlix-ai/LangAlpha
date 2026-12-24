"""The pairing's key line: one line for our key per machine, its older form for
an SSH server that refuses the current one, and a failed run that takes back
the tunnel it set up."""

import subprocess
from unittest.mock import AsyncMock

import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers._ssh_authorized_key import authorized_key_line
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.models.computer import ComputerSSHPairingReport
from src.server.services.ssh_pairing import dial, flow, script, state
from tests.unit.server.services.ssh_pairing_fakes import (
    _FAKE_CURL,
    _KEY,
    _TUNNEL_NAME,
    _Redis,
    _pairing,
    _store,
)

_OURS = f"{_KEY} langalpha"
_CURRENT = authorized_key_line(_OURS)
_OLDER = authorized_key_line(_OURS, restrict=False)
_OTHERS = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIHVXzG7KIOqaXH6YHUnmlYDxqplyW8Ds them"


@pytest.fixture
def redis(monkeypatch):
    fake = _Redis()
    monkeypatch.setattr(state, "_redis", lambda: fake)
    return fake


def _serve(monkeypatch, *, tunnels=False):
    async def load(token):
        return _pairing(token=token)

    async def key(user_id):
        return {"public_key": _OURS}

    monkeypatch.setattr(state, "load", load)
    monkeypatch.setattr(script, "ensure_client_key", key)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: tunnels)
    monkeypatch.setattr(
        script, "deployment_tunnel_name", AsyncMock(return_value=_TUNNEL_NAME)
    )


def _machine_with(tmp_path, fakes):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {"uname": "echo Linux", **fakes}.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    return {"HOME": str(home), "PATH": f"{bin_dir}:/usr/bin:/bin"}


async def _run(env, settings=SSHConfig()):
    return subprocess.run(
        ["sh", "-c", await script.render_script("abc", settings)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _keys(env):
    with open(f"{env['HOME']}/.ssh/authorized_keys") as f:
        return f.read()


_CONNECTED = {"curl": _FAKE_CURL + 'printf "Connected.\\n200"'}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "before",
    [_OLDER, _OURS, _CURRENT],
    ids=["older-line", "bare-key", "current"],
)
async def test_pairing_again_leaves_one_line_for_the_key(tmp_path, monkeypatch, before):
    """sshd takes the first line that matches, so an older broad line left
    above the new one would stay in force."""
    _serve(monkeypatch)
    env = _machine_with(tmp_path, _CONNECTED)
    with open(f"{env['HOME']}/.ssh/authorized_keys", "w") as f:
        f.write(f"{_OTHERS}\n{before}\n")

    run = await _run(env)

    assert run.returncode == 0, run.stderr
    assert _keys(env) == f"{_OTHERS}\n{_CURRENT}\n"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "theirs",
    [f'from="10.0.0.9",no-pty {_OURS}', f'from="10.0.0.9",{_OLDER}', f"# {_CURRENT}"],
    ids=["narrowed", "from-before-ours", "commented-out"],
)
async def test_a_line_the_owner_changed_is_kept_and_none_broader_added(
    tmp_path, monkeypatch, theirs
):
    _serve(monkeypatch)
    env = _machine_with(tmp_path, _CONNECTED)
    with open(f"{env['HOME']}/.ssh/authorized_keys", "w") as f:
        f.write(f"{theirs}\n")

    run = await _run(env)

    assert run.returncode == 0, run.stderr
    assert _keys(env) == f"{theirs}\n"
    assert "changed by hand" in run.stdout


@pytest.mark.asyncio
async def test_a_linked_file_still_gets_the_line(tmp_path, monkeypatch):
    """A file the script does not rewrite in place, as one a dotfile manager
    links there, is added to as before."""
    _serve(monkeypatch)
    env = _machine_with(tmp_path, _CONNECTED)
    real = tmp_path / "dotfiles-keys"
    real.write_text(f"{_OTHERS}\n")
    (tmp_path / "home" / ".ssh" / "authorized_keys").symlink_to(real)

    run = await _run(env)

    assert run.returncode == 0, run.stderr
    assert real.read_text() == f"{_OTHERS}\n{_CURRENT}\n"


@pytest.mark.asyncio
@pytest.mark.parametrize("login_from", [[], ["203.0.113.7"]])
async def test_asked_for_the_older_line_the_script_puts_it_in_place_and_reports_again(
    tmp_path, monkeypatch, login_from
):
    """What a Dropbear or an OpenSSH older than 7.2 needs, in one command."""
    _serve(monkeypatch)
    env = _machine_with(
        tmp_path,
        {
            "curl": _FAKE_CURL
            + f"""
n=$(( $(cat "$HOME/reports" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports"
if [ $n = 1 ]; then printf '{script.KEY_CUE}\\nIt takes the older line.\\n202'
else printf 'Connected.\\n200'; fi"""
        },
    )

    run = await _run(env, SSHConfig(login_from=login_from))

    assert run.returncode == 0, run.stderr
    assert "It takes the older line." in run.stdout
    assert _keys(env) == authorized_key_line(_OURS, login_from, restrict=False) + "\n"
    args = (tmp_path / "home" / "curl-args").read_text().splitlines()
    assert args.count("key_line=older") == 1


@pytest.mark.asyncio
async def test_asked_for_the_older_line_over_one_changed_by_hand_the_script_stops(
    tmp_path, monkeypatch
):
    """The line stays as the owner left it, so reporting again on the older
    line would only be turned away the same way, and told as a generic refusal."""
    _serve(monkeypatch)
    theirs = f'from="10.0.0.9",no-pty {_OURS}'
    env = _machine_with(
        tmp_path,
        {
            "curl": _FAKE_CURL
            + f"""
n=$(( $(cat "$HOME/reports" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports"
if [ $n = 1 ]; then printf '{script.KEY_CUE}\\nIt takes the older line.\\n202'
else printf 'Noted.\\n200'; fi"""
        },
    )
    with open(f"{env['HOME']}/.ssh/authorized_keys", "w") as f:
        f.write(f"{theirs}\n")

    run = await _run(env)

    assert run.returncode == 1
    assert "changed by hand. Remove that line" in run.stderr
    assert _keys(env) == f"{theirs}\n"
    args = (tmp_path / "home" / "curl-args").read_text().splitlines()
    assert "key_line=older" not in args
    assert any(a.startswith("failed=") and "changed by hand" in a for a in args)


def _tunnel_fakes(second_answer: str) -> dict[str, str]:
    """A Linux machine whose first report is sent off to tunnel, and whose
    report through the tunnel is answered ``second_answer``."""
    return {
        "curl": _FAKE_CURL
        + f"""
case $(cat "$HOME/curl-config") in
  *'/tunnel"'*) printf 'tunnel_id=11111111-1111-4111-8111-111111111111\\ngateway_host=gw.example\\n'
    printf 'gateway_port=2022\\nknown_hosts=[gw.example]:2022 ssh-ed25519 AAAAgateway\\n200' ;;
  *) n=$(( $(cat "$HOME/reports" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports"
    if [ $n = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'; else printf '{second_answer}'; fi ;;
esac""",
        "ssh-keyscan": "echo localhost ssh-ed25519 AAAAmachine",
        "ssh-keygen": """
y=
while [ $# -gt 0 ]; do case $1 in -y) y=1 ;; -f) f=$2; shift ;; esac; shift; done
if [ -n "$y" ]; then echo "ssh-ed25519 AAAA$(cksum < "$f" | cut -d' ' -f1)"
else echo "key $$" > "$f" && echo "ssh-ed25519 AAAAx" > "$f.pub"; fi""",
        "ssh": "exit 0",
        "systemctl": 'echo "$*" >> "$HOME/systemctl.log"',
        "loginctl": "exit 0",
        "crontab": "exit 0",
        "launchctl": "exit 1",
    }


@pytest.mark.asyncio
async def test_a_failed_pairing_takes_back_the_tunnel_it_set_up(tmp_path, monkeypatch):
    _serve(monkeypatch, tunnels=True)
    env = _machine_with(
        tmp_path,
        _tunnel_fakes(
            "The SSH server offers no key exchange that LangAlpha accepts.\\n422"
        ),
    )

    run = await _run(env)

    assert run.returncode == 1
    assert "offers no key exchange" in run.stdout
    assert "Took the tunnel" in run.stdout
    home = tmp_path / "home"
    assert not (home / ".langalpha" / _TUNNEL_NAME).exists()
    assert not (
        home / ".config" / "systemd" / "user" / f"langalpha-{_TUNNEL_NAME}.service"
    ).exists()
    log = (home / "systemctl.log").read_text().splitlines()
    assert f"--user disable --now langalpha-{_TUNNEL_NAME}.service" in log


@pytest.mark.asyncio
async def test_a_failed_pairing_keeps_a_tunnel_an_earlier_run_left(
    tmp_path, monkeypatch
):
    """That one is how the computers already on the machine are reached."""
    _serve(monkeypatch, tunnels=True)
    env = _machine_with(tmp_path, _tunnel_fakes("Refused.\\n422"))
    folder = tmp_path / "home" / ".langalpha" / _TUNNEL_NAME
    folder.mkdir(parents=True)
    (folder / "tunnel_id").write_text("11111111-1111-4111-8111-111111111111\n")

    run = await _run(env)

    assert run.returncode == 1
    assert "Took the tunnel" not in run.stdout
    assert (folder / "tunnel_id").exists()


@pytest.mark.asyncio
async def test_a_failed_pairing_keeps_the_tunnel_a_run_beside_it_set_up(
    tmp_path, monkeypatch
):
    """A run beside this one set the tunnel up while this one waited for the
    lock, and its computer is reached through it, so it is not this run's to
    take back."""
    _serve(monkeypatch, tunnels=True)
    fakes = _tunnel_fakes("Refused.\\n422")
    # The check for sshd comes after this run looked for an earlier tunnel and
    # before it takes the lock: the run beside it finishes then.
    fakes["ssh-keyscan"] = (
        f'case " $* " in *" localhost "*) d="$HOME/.langalpha/{_TUNNEL_NAME}"\n'
        '  mkdir -p "$d" && echo "key beside" > "$d/id_ed25519"\n'
        '  echo 11111111-1111-4111-8111-111111111111 > "$d/tunnel_id" ;;\nesac\n'
        + fakes["ssh-keyscan"]
    )
    env = _machine_with(tmp_path, fakes)
    folder = tmp_path / "home" / ".langalpha" / _TUNNEL_NAME

    run = await _run(env)

    assert run.returncode == 1
    assert "Took the tunnel" not in run.stdout
    assert (folder / "id_ed25519").read_text() == "key beside\n"


def _missed(code: str, version: str, host: str = "198.51.100.1") -> list[dial.Missed]:
    return [dial.Missed(host, 22, SSHConnectError(code, code, server_version=version))]


@pytest.mark.parametrize(
    "code,version,login_from,asked_before,expected",
    [
        ("key_line_refused", "SSH-2.0-dropbear_2025.89", [], False, True),
        ("key_line_refused", "SSH-2.0-OpenSSH_6.6.1p1", ["203.0.113.7"], False, True),
        # Dropbear has no from=, so no line keeps login_from there.
        ("key_line_refused", "SSH-2.0-dropbear_2025.89", ["203.0.113.7"], False, False),
        # A server whose options are not known may refuse the current line.
        ("auth_failed", "SSH-2.0-SomeSSH_1.0", [], False, True),
        # OpenSSH 7.2 and later takes it: a refusal there is not the line's.
        ("auth_failed", "SSH-2.0-OpenSSH_9.6p1", [], False, False),
        ("key_line_refused", "SSH-2.0-dropbear_2025.89", [], True, False),
        ("key_type_refused", "SSH-2.0-OpenSSH_6.6.1p1", [], False, False),
        ("timeout", "", [], False, False),
    ],
    ids=[
        "dropbear",
        "old-openssh-from",
        "dropbear-from",
        "unknown",
        "openssh-9.6",
        "asked-before",
        "key-type",
        "silent",
    ],
)
def test_the_older_line_is_asked_for_only_where_it_may_help(
    code, version, login_from, asked_before, expected
):
    missed = _missed(code, version)

    assert (
        dial.older_line_asked(missed, login_from, asked_before=asked_before) is expected
    )


def test_on_the_older_line_a_refusal_is_told_as_any_refused_key():
    [missed] = dial.on_the_older_line(
        _missed("key_line_refused", "SSH-2.0-dropbear_2025.89")
    )

    assert missed.failure.code == "auth_failed"
    assert missed.failure.server_version == "SSH-2.0-dropbear_2025.89"


@pytest.mark.parametrize(
    "at,tunnels",
    [("203.0.113.10", False), ("198.51.100.1", True)],
    ids=["its-own-address", "where-the-report-came-from"],
)
def test_an_ssh_server_sharing_nothing_with_us_keeps_the_tunnel_only_off_its_own_address(
    monkeypatch, at, tunnels
):
    """At an address the machine names as its own, it is the machine's sshd,
    and a tunnel ends at the same one; anywhere else it may be a router's."""
    monkeypatch.setattr(dial, "tunnels_enabled", lambda: True)
    machine = dial.parse_report(
        ComputerSSHPairingReport(
            user="dev", host_keys=_KEY, addresses="203.0.113.10", can_tunnel="1"
        ),
        ["198.51.100.1"],
    )

    assert machine.own_addresses == ["203.0.113.10"]
    assert (
        dial.may_tunnel(machine, _missed("unsupported", "SSH-2.0-OpenSSH_10.0", at))
        is tunnels
    )


_REPORT = {
    "user": "dev",
    "hostname": "box",
    "addresses": "203.0.113.10",
    "host_keys": _KEY,
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key_line,status", [("", 202), ("older", 422)], ids=["first", "on-the-older-line"]
)
async def test_a_report_refused_by_dropbear_asks_once_for_the_older_line(
    redis, monkeypatch, caplog, key_line, status
):
    monkeypatch.setattr("src.utils.refusals._seen", {})

    async def probe(private_key, **_):
        raise SSHConnectError(
            "key_line_refused", "refused", server_version="SSH-2.0-dropbear_2025.89"
        )

    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(dial, "probe", probe)
    await _store()

    answer = await flow.report(
        "abc",
        ComputerSSHPairingReport(**_REPORT, key_line=key_line),
        sources=[],
        settings=SSHConfig(allow_private_addresses=True),
    )

    assert answer[0] == status
    fallback = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:ssh.key_install_fallback]")
    ]
    if status == 202:
        assert answer[1].splitlines()[0] == script.KEY_CUE
        [line] = fallback
        assert "dropbear_2025.89" in line and "dev@box" in line
    else:
        assert fallback == []
        view = (await state.load("abc")).view()
        assert view.error.code == "auth_failed"
        assert "refused our key" in view.error.message
