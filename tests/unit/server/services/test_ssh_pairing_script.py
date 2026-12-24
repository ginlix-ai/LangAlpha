"""The pairing script a machine runs: rendering, running, tunnel loop and base."""

import hashlib
import re
import shlex
import shutil
import subprocess
import time
from unittest.mock import AsyncMock

import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers._ssh_authorized_key import authorized_key_line
from src.server.services.egress import reachability
from src.server.services.ssh_pairing import script, state
from src.server.services import ssh_tunnels
from tests.unit.server.services.ssh_pairing_fakes import (
    _FAKE_CURL,
    _KEY,
    _pairing,
    _SETTINGS,
    _TUNNEL,
    _TUNNEL_NAME,
)


def _report_url(token="abc"):
    return f"https://example.com/api/v1/computers/ssh/pairings/{token}/report"



# A token shaped as ``create_pairing`` makes one. Too long to turn up by chance
# in a run's id or a host key, which a short one like "abc" now and then did.
_TOKEN = "5d1c0f7e9a2b4c6d8e0f1a2b3c4d5e6f"


def _serve(monkeypatch, pairing=None, tunnel_name=_TUNNEL_NAME):
    """The script's render for *pairing*, its key ours."""

    async def load(token):
        return pairing if pairing is not None else _pairing(token=token)

    async def key(user_id):
        return {"public_key": f"{_KEY} langalpha"}

    monkeypatch.setattr(state, "load", load)
    monkeypatch.setattr(script, "ensure_client_key", key)
    monkeypatch.setattr(
        script, "deployment_tunnel_name", AsyncMock(return_value=tunnel_name)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("login_from", [[], ["203.0.113.7", "198.51.100.0/24"]])
async def test_the_script_authorizes_the_key_once_and_reports_back(
    tmp_path, monkeypatch, login_from
):
    """The script runs with curl and sshd faked, as a machine would run it.

    The line it writes is the one each start converges to, so a machine
    paired under a ``login_from`` is not rewritten on its first start.
    """
    _serve(monkeypatch)
    rendered = await script.render_script(_TOKEN, SSHConfig(login_from=login_from))

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {
        "uname": "echo Linux",
        "curl": _FAKE_CURL + 'printf "Connected.\\n200"',
    }.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    env = {"HOME": str(tmp_path), "PATH": f"{bin_dir}:/usr/bin:/bin"}
    (tmp_path / ".ssh").mkdir()
    (tmp_path / ".ssh" / "authorized_keys").write_text("ssh-rsa OLD")

    for _ in range(2):
        run = subprocess.run(
            ["sh", "-c", rendered], env=env, capture_output=True, text=True
        )
        assert run.returncode == 0, run.stderr
    assert "Connected." in run.stdout

    keys = (tmp_path / ".ssh" / "authorized_keys").read_text()
    line = authorized_key_line(f"{_KEY} langalpha", login_from)
    assert keys == f"ssh-rsa OLD\n{line}\n"
    args = (tmp_path / "curl-args").read_text()
    # The token stays off curl's arguments, which any account can list.
    assert _TOKEN not in args
    assert "user=" in args
    # Each run names itself, so the server tells the two apart.
    runs = [a for a in args.splitlines() if a.startswith("run=")]
    assert len(runs) == 2 and len(set(runs)) == 2 and "run=" not in runs
    config = (tmp_path / "curl-config").read_text()
    assert config == f'url = "{_report_url(_TOKEN)}"\n'


@pytest.mark.asyncio
async def test_a_rewrite_that_fails_adds_no_second_line_for_the_key(
    tmp_path, monkeypatch
):
    """A line for the key that could not be rewritten is left as it is, not
    given a broader twin beside it."""
    _serve(monkeypatch)
    rendered = await script.render_script(_TOKEN, SSHConfig(login_from=[]))

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {
        "uname": "echo Linux",
        "curl": _FAKE_CURL + 'printf "Connected.\\n200"',
    }.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    ssh = tmp_path / ".ssh"
    ssh.mkdir()
    keys = ssh / "authorized_keys"
    narrow = authorized_key_line(f"{_KEY} langalpha", ["203.0.113.7"])
    keys.write_text(f"{narrow}\n")
    # A lock another run holds, which the rewrite gives up waiting for.
    (ssh / "authorized_keys.langalpha.lock").mkdir()

    run = subprocess.run(
        ["sh", "-c", rendered],
        env={"HOME": str(tmp_path), "PATH": f"{bin_dir}:/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert run.returncode == 1, run.stdout + run.stderr
    assert "Authorized" not in run.stdout
    assert "Could not update" in run.stderr
    assert keys.read_text() == f"{narrow}\n"


@pytest.mark.asyncio
async def test_a_script_that_stops_tells_the_server_why(tmp_path, monkeypatch):
    """Without it the dialog would wait on a run that has ended until it expires."""
    _serve(monkeypatch)
    rendered = await script.render_script("abc", _SETTINGS)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {"uname": "echo Linux", "curl": _FAKE_CURL}.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    # A file where the folder goes: the script cannot authorize the key.
    (tmp_path / ".ssh").write_text("")
    run = subprocess.run(
        ["sh", "-c", rendered],
        env={"HOME": str(tmp_path), "PATH": f"{bin_dir}:/usr/bin:/bin"},
        capture_output=True,
        text=True,
    )

    assert run.returncode == 1
    told = (tmp_path / "curl-args").read_text().splitlines()
    assert f"failed=Could not create {tmp_path}/.ssh." in told
    assert any(a.startswith("run=") and a != "run=" for a in told)
    assert (tmp_path / "curl-config").read_text() == f'url = "{_report_url()}"\n'


# Stand-ins for what a tunneled run reaches on a Linux machine, the service
# managers among them, so nothing here starts, stops or reads a real service.
# The report answers 202 to send the run off to tunnel, and then 200.
_TUNNEL_FAKES = {
    "uname": "echo Linux",
    "curl": _FAKE_CURL
    + """
case $(cat "$HOME/curl-config") in
  *'/tunnel"'*) printf 'tunnel_id=%s\\ngateway_host=gw.example\\ngateway_port=2022\\n' "$TID"
    printf 'known_hosts=[gw.example]:2022 ssh-ed25519 AAAAgateway\\n200' ;;
  *) n=$(( $(cat "$HOME/reports" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports"
    if [ $((n % 2)) = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'; else printf 'Connected.\\n200'; fi ;;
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
    "launchctl": 'echo "$*" >> "$HOME/launchctl.log"; exit 1',
}


@pytest.mark.asyncio
async def test_tunnels_to_two_deployments_live_side_by_side(tmp_path, monkeypatch):
    """One login paired with two deployments keeps a tunnel to each, and
    pairing again with one replaces only its own, keeping its key."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in _TUNNEL_FAKES.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    units = home / ".config" / "systemd" / "user"
    deployments = {
        "tunnel-aaaaaaaa": "11111111-1111-4111-8111-111111111111",
        "tunnel-bbbbbbbb": "22222222-2222-4222-8222-222222222222",
    }

    async def pair(name):
        _serve(monkeypatch, tunnel_name=name)
        run = subprocess.run(
            ["sh", "-c", await script.render_script("abc", _SETTINGS)],
            env={
                "HOME": str(home),
                "PATH": f"{bin_dir}:/usr/bin:/bin",
                "TID": deployments[name],
            },
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert run.returncode == 0, run.stdout + run.stderr

    await pair("tunnel-aaaaaaaa")
    key = (home / ".langalpha" / "tunnel-aaaaaaaa" / "id_ed25519").read_text()
    await pair("tunnel-bbbbbbbb")
    await pair("tunnel-aaaaaaaa")

    for name, tunnel_id in deployments.items():
        d = home / ".langalpha" / name
        assert (d / "tunnel_id").read_text() == f"{tunnel_id}\n"
        uninstall = (d / "uninstall.sh").read_text()
        assert f"label=ai.langalpha.{name}\n" in uninstall
        assert f"unit=langalpha-{name}.service\n" in uninstall
        assert f"ExecStart=/bin/sh {d}/run.sh\n" in (
            units / f"langalpha-{name}.service"
        ).read_text()
    assert (home / ".langalpha" / "tunnel-aaaaaaaa" / "id_ed25519").read_text() == key
    log = (home / "systemctl.log").read_text().splitlines()
    assert log.count("--user enable --now langalpha-tunnel-aaaaaaaa.service") == 2
    assert log.count("--user enable --now langalpha-tunnel-bbbbbbbb.service") == 1
    # Pairing again took down its own service, and never the other's.
    assert log.count("--user disable --now langalpha-tunnel-aaaaaaaa.service") == 1
    assert "--user disable --now langalpha-tunnel-bbbbbbbb.service" not in log


def _tunnel_bin(tmp_path, curl_tail):
    """The tunnel fakes, with *curl_tail* answering a report that is not the tunnel's."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fakes = {
        **_TUNNEL_FAKES,
        "curl": _FAKE_CURL
        + """
case $(cat "$HOME/curl-config") in
  *'/tunnel"'*) printf 'tunnel_id=%s\\ngateway_host=gw.example\\ngateway_port=2022\\n' "$TID"
    printf 'known_hosts=[gw.example]:2022 ssh-ed25519 AAAAgateway\\n200' ;;
  *) n=$(( $(cat "$HOME/reports.$WHO" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports.$WHO"
"""
        + curl_tail
        + "\nesac",
    }
    for name, body in fakes.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    return bin_dir


def _tunnel_env(home, bin_dir, who):
    return {
        "HOME": str(home),
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "TID": "11111111-1111-4111-8111-111111111111",
        "WHO": who,
    }


@pytest.mark.asyncio
async def test_a_confirming_report_whose_answer_is_lost_keeps_the_tunnel(
    tmp_path, monkeypatch
):
    """The server may have recorded the report as ready: the tunnel stays."""
    _serve(monkeypatch)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    home = tmp_path / "home"
    home.mkdir()
    bin_dir = _tunnel_bin(
        tmp_path,
        """  if [ $n = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'; else exit 28; fi
  ;;""",
    )

    run = subprocess.run(
        ["sh", "-c", await script.render_script("abc", _SETTINGS)],
        env=_tunnel_env(home, bin_dir, "A"),
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert run.returncode == 1
    assert "Could not reach" in run.stderr
    d = home / ".langalpha" / _TUNNEL_NAME
    assert (d / "tunnel_id").exists() and (d / "run.sh").exists()


@pytest.mark.asyncio
async def test_a_run_that_fails_leaves_a_tunnel_a_later_run_reuses(
    tmp_path, monkeypatch
):
    """The run that set the tunnel up takes it back only if no other run is on it."""
    _serve(monkeypatch)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    home = tmp_path / "home"
    home.mkdir()
    # Run A is told to tunnel, then waits at its confirming report until the
    # test says to go and is turned away; run B is paired.
    bin_dir = _tunnel_bin(
        tmp_path,
        """  if [ $n = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'
  elif [ "$WHO" = A ]; then
    : > "$HOME/waiting"; while [ ! -e "$HOME/go" ]; do sleep 0.1; done
    printf 'Could not connect.\\n422'
  else printf 'Connected.\\n200'; fi
  ;;""",
    )
    rendered = await script.render_script("abc", _SETTINGS)
    d = home / ".langalpha" / _TUNNEL_NAME

    a = subprocess.Popen(
        ["sh", "-c", rendered],
        env=_tunnel_env(home, bin_dir, "A"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        for _ in range(300):
            if (home / "waiting").exists():
                break
            time.sleep(0.1)
        assert (home / "waiting").exists()
        b = subprocess.run(
            ["sh", "-c", rendered],
            env=_tunnel_env(home, bin_dir, "B"),
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert b.returncode == 0, b.stdout + b.stderr
    finally:
        (home / "go").touch()
        a.communicate(timeout=60)

    assert a.returncode == 1
    assert (d / "tunnel_id").exists() and (d / "run.sh").exists()


@pytest.mark.asyncio
async def test_a_run_paired_through_a_tunnel_beside_it_keeps_that_tunnel(
    tmp_path, monkeypatch
):
    """Run B finds the tunnel run A just set up and is paired through it at its
    first report, never setting one up itself; A, turned away after, leaves it."""
    _serve(monkeypatch)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    home = tmp_path / "home"
    home.mkdir()
    bin_dir = _tunnel_bin(
        tmp_path,
        """  if [ "$WHO" = B ]; then printf 'Connected.\\n200'
  elif [ $n = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'
  else
    : > "$HOME/waiting"; while [ ! -e "$HOME/go" ]; do sleep 0.1; done
    printf 'This command has expired.\\n404'
  fi
  ;;""",
    )
    rendered = await script.render_script("abc", _SETTINGS)
    d = home / ".langalpha" / _TUNNEL_NAME

    a = subprocess.Popen(
        ["sh", "-c", rendered],
        env=_tunnel_env(home, bin_dir, "A"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        for _ in range(300):
            if (home / "waiting").exists():
                break
            time.sleep(0.1)
        assert (home / "waiting").exists()
        b = subprocess.run(
            ["sh", "-c", rendered],
            env=_tunnel_env(home, bin_dir, "B"),
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert b.returncode == 0, b.stdout + b.stderr
        assert "tunnel_id=11111111-1111-4111-8111-111111111111" in (
            home / "curl-args"
        ).read_text()
    finally:
        (home / "go").touch()
        out, _ = a.communicate(timeout=60)

    assert a.returncode == 1
    assert "another run of the command is using it" in out
    assert (d / "tunnel_id").exists() and (d / "run.sh").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "knows,passed",
    [
        (
            # OpenSSH 10: the hybrid first, and only names it lists.
            "diffie-hellman-group14-sha256 ecdh-sha2-nistp256 ecdh-sha2-nistp384 "
            "curve25519-sha256 mlkem768x25519-sha256",
            "-o KexAlgorithms=mlkem768x25519-sha256,curve25519-sha256,"
            "ecdh-sha2-nistp384,ecdh-sha2-nistp256",
        ),
        # An ssh that cannot list them is left to its defaults.
        ("", None),
    ],
    ids=["openssh-10", "unlisted"],
)
async def test_the_tunnel_loop_asks_for_a_post_quantum_key_exchange(
    tmp_path, monkeypatch, knows, passed
):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fakes = {
        **_TUNNEL_FAKES,
        # Lists what it knows; a connect records its arguments and, as a
        # removal would, takes the folder away so the loop ends.
        "ssh": f"""
[ "$1" = -Q ] && {{ for k in {knows}; do echo "$k"; done; exit 0; }}
echo "$*" > "$HOME/ssh-args"; rm -rf "$HOME/.langalpha/{_TUNNEL_NAME}"
""",
        "sleep": "exit 0",
    }
    for name, body in fakes.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    env = {
        "HOME": str(home),
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "TID": "11111111-1111-4111-8111-111111111111",
    }
    _serve(monkeypatch)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    paired = subprocess.run(
        ["sh", "-c", await script.render_script("abc", _SETTINGS)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert paired.returncode == 0, paired.stdout + paired.stderr
    folder = home / ".langalpha" / _TUNNEL_NAME

    subprocess.run(["/bin/sh", str(folder / "run.sh")], env=env, timeout=30)

    args = (home / "ssh-args").read_text()
    if passed is None:
        assert "KexAlgorithms" not in args
    else:
        assert passed + " " in args


# The shells a machine may run the loop under, those this host has.
_SHELLS = [
    shell
    for shell in (["sh"], ["dash"], ["busybox", "sh"])
    if shutil.which(shell[0])
]


@pytest.mark.asyncio
@pytest.mark.parametrize("shell", _SHELLS, ids=lambda s: " ".join(s))
async def test_the_tunnel_loop_logs_each_try_and_waits_long_only_on_refusals(
    tmp_path, monkeypatch, shell
):
    """One refusal is tried again within a minute and only another waits
    minutes; every try's ssh output and exit status is kept in the log,
    which moves aside once it grows past its cap."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    d = home / ".langalpha" / _TUNNEL_NAME
    fakes = {
        **_TUNNEL_FAKES,
        # Refused, refused, dropped, refused.
        "ssh": """
[ "$1" = -Q ] && exit 0
n=$(( $(cat "$HOME/tries" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/tries"
case $n in 3) echo "Connection closed by remote host" >&2 ;;
  *) echo "t@gw.example: Permission denied (publickey)." >&2 ;; esac
exit 255""",
        "sleep": """
echo "$1" >> "$HOME/pauses"
if [ "$(wc -l < "$HOME/pauses" | tr -cd 0-9)" -ge 4 ]; then
  cp "$D/tunnel.log" "$D/tunnel.log.1" "$HOME/" && rm -rf "$D"
fi""",
    }
    for name, body in fakes.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    _serve(monkeypatch)
    env = {
        "HOME": str(home),
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "TID": _TUNNEL,
        "D": str(d),
    }
    paired = subprocess.run(
        ["sh", "-c", await script.render_script("abc", _SETTINGS)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert paired.returncode == 0, paired.stdout + paired.stderr
    (d / "tunnel.log").write_text("x" * 600_000)

    # busybox's sh runs its own sleep before one on PATH, and a function
    # comes before either in every shell, so the fake is reached that way.
    loop = subprocess.run(
        [*shell, "-c", 'sleep() { "$FAKES/sleep" "$@"; }; . "$0"', str(d / "run.sh")],
        env={**env, "FAKES": str(bin_dir)},
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert loop.returncode == 0, loop.stderr
    pauses = [int(p) for p in (home / "pauses").read_text().split()]
    assert 15 <= pauses[0] <= 45  # a first refusal
    assert 300 <= pauses[1] <= 900  # refused again
    assert 2 <= pauses[2] <= 7  # dropped: the short wait, and the refusals forgotten
    assert 15 <= pauses[3] <= 45
    assert (home / "tunnel.log.1").stat().st_size == 600_000
    log = (home / "tunnel.log").read_text().splitlines()
    assert len([line for line in log if " connecting to gw.example:2022" in line]) == 4
    assert log.count("t@gw.example: Permission denied (publickey).") == 3
    assert "Connection closed by remote host" in log
    ended = [
        re.sub(r"after \d+s", "after Ns", line.split(" ", 1)[1])
        for line in log
        if " ssh exited " in line
    ]
    assert ended == [
        f"ssh exited 255 after Ns; trying again in {pause}s" for pause in pauses
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("tunnels", [False, True])
async def test_the_script_parses(monkeypatch, tunnels):
    _serve(monkeypatch)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: tunnels)
    rendered = await script.render_script("abc", _SETTINGS)

    run = subprocess.run(["sh", "-n"], input=rendered, capture_output=True, text=True)

    assert run.returncode == 0, run.stderr
    assert ("setup.lock" in rendered) is tunnels


# Every script as rendered, by sha256, pinned when its parts moved out of
# Python strings: the parts are reassembled, never rewritten. Changed since:
# the key line, which carries its options, the URLs, which reach curl as
# config on its stdin, the host keys asked of the machine's own sshd when no
# file has them, the tunnel loop's waits, drawn at random, the run each
# report and stop names, and the tunnel's folder and service, named for the
# deployment (named ``tunnel``, the tunneled ones render as pinned before),
# the setup lock, a file the shell creates exclusively, the tunnel key's
# type and the key exchanges its ssh is told to prefer, the gateway's own,
# and the key's line, made the only one for the key with its older form at
# hand, and the tunnel a failed run takes back, judged once it holds the lock,
# and a line with from= that no line admitting any address replaces, which
# a rewrite that fails leaves as it is, and a tunnel kept once a report's
# answer is lost, and a tunnel a later run reuses, marked in use by a run
# that finds it before it reports, and a run that stops rather than report
# again on a line changed by hand, and the tunnel loop's log, kept across
# tries, and its shorter wait after a single refusal.
_RENDERED = {
    ("https://langalpha.example.com", False): (
        "9f9322ab11c7f3cc3b039ba05ba0e6f611c3ce28a6c79f6641ea2b1084d58875"
    ),
    ("https://langalpha.example.com", True): (
        "15591992968b963f127bcd4ad09e39a02d2d5617eb0aaeeb27993492408bbb12"
    ),
    ("http://127.0.0.1:8000", False): (
        "74a04858bbb59e1a439ee959984e7781834b8e17fd52854307f63379fe7104c1"
    ),
    ("http://127.0.0.1:8000", True): (
        "265985ec4143d82c39d061904326d9f3d164fcd9d91f171f8a8a8c2f58246867"
    ),
    ("http://[::1]:8000", False): (
        "76b934125e39742f01691f0c6fc13d4ea0ff3820de762cc889d233abc409e0b9"
    ),
    ("http://[::1]:8000", True): (
        "47ce664548c813ad0512bc96add81870ab20ccb81d6fa812bf5246ecd8b2df45"
    ),
    (None, False): "59d0a2e548d9fa61be969ee269ed92e8620e74903b4fc7f3357faf1a8c489c89",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("base,tunnels", list(_RENDERED))
async def test_the_script_renders_byte_for_byte_as_it_did(monkeypatch, base, tunnels):
    async def load(token):
        if base is None:
            return None
        return _pairing(token=token, base=base)

    async def key(user_id):
        assert user_id == "u"
        return {"public_key": f"{_KEY} langalpha"}

    monkeypatch.setattr(state, "load", load)
    monkeypatch.setattr(script, "ensure_client_key", key)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: tunnels)
    monkeypatch.setattr(
        script, "deployment_tunnel_name", AsyncMock(return_value=_TUNNEL_NAME)
    )

    rendered = await script.render_script("0123456789abcdef0123456789abcdef", _SETTINGS)

    assert hashlib.sha256(rendered.encode()).hexdigest() == _RENDERED[(base, tunnels)]


@pytest.mark.asyncio
async def test_the_tunnel_asks_for_the_gateways_key_exchanges(monkeypatch):
    """The machine's ssh is told the gateway's list, in its order, so a key
    exchange the gateway adds or drops reaches the script with it."""
    from src.server.ssh_gateway import algorithms

    async def load(token):
        return _pairing(token=token, base="https://langalpha.example.com")

    async def key(user_id):
        return {"public_key": f"{_KEY} langalpha"}

    monkeypatch.setattr(state, "load", load)
    monkeypatch.setattr(script, "ensure_client_key", key)
    monkeypatch.setattr(script, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(
        script, "deployment_tunnel_name", AsyncMock(return_value=_TUNNEL_NAME)
    )

    rendered = await script.render_script("0123456789abcdef0123456789abcdef", _SETTINGS)

    assert f"kex_wanted='{' '.join(algorithms.KEX_ALGS)}'" in rendered


@pytest.mark.asyncio
async def test_an_expired_command_says_so_instead_of_failing_silently(monkeypatch):
    async def load(token):
        return None

    monkeypatch.setattr(state, "load", load)
    run = subprocess.run(
        ["sh", "-c", await script.render_script("gone", _SETTINGS)],
        capture_output=True,
        text=True,
    )

    assert run.returncode == 1
    assert "expired" in run.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize("login_from", [[], ["203.0.113.7"]])
async def test_the_helper_is_given_the_line_the_script_would_authorize(
    monkeypatch, login_from
):
    _serve(monkeypatch)
    settings = SSHConfig(login_from=login_from)

    line = await script.pairing_key("abc", settings)

    assert line == authorized_key_line(f"{_KEY} langalpha", login_from)
    assert shlex.quote(line) in await script.render_script("abc", settings)


@pytest.mark.asyncio
async def test_an_expired_pairing_gives_the_helper_no_key(monkeypatch):
    monkeypatch.setattr(state, "load", AsyncMock(return_value=None))

    assert await script.pairing_key("gone", _SETTINGS) is None


@pytest.mark.parametrize(
    "base,local",
    [
        ("http://localhost:8000", True),
        ("http://127.0.0.1:8000", True),
        ("http://[::1]:8000", True),
        ("http://app.localhost", True),
        ("http://192.168.1.20:8000", False),
        ("https://langalpha.example.com", False),
    ],
)
def test_a_loopback_base_makes_a_command_for_this_machine_only(base, local):
    assert state.base_is_local(base) is local


@pytest.mark.parametrize(
    "configured,expected",
    [
        ("http://host.docker.internal:8000", "http://127.0.0.1:8000"),
        ("http://host.containers.internal:8000/", "http://127.0.0.1:8000"),
        ("https://langalpha.example.com/", "https://langalpha.example.com"),
        ("http://192.168.1.20:8000", "http://192.168.1.20:8000"),
        ("", "http://127.0.0.1:8000"),
        ("http://localhost:8000", "http://127.0.0.1:8000"),
    ],
)
def test_a_base_only_containers_resolve_gives_way_to_the_browsers(
    monkeypatch, configured, expected
):
    monkeypatch.setattr(reachability, "effective_relay_base_url", lambda kind: configured)

    assert state.pairing_base("http://127.0.0.1:8000/") == expected


@pytest.mark.parametrize(
    "configured,expected",
    [
        ("https://app.example.com/", "https://app.example.com/api/v1"),
        ("http://192.168.1.20:8000", "http://192.168.1.20:8000/api/v1"),
        ("http://localhost:8000", None),
        ("http://host.docker.internal:8000", None),
        ("", None),
    ],
)
def test_a_helper_is_told_the_api_only_where_a_machine_elsewhere_reaches_it(
    monkeypatch, configured, expected
):
    """No request names this server to the gateway, so a base no machine can
    dial is left untold rather than told as an address that reaches nothing."""
    monkeypatch.setattr(reachability, "effective_relay_base_url", lambda kind: configured)

    assert ssh_tunnels.helper_api() == expected
