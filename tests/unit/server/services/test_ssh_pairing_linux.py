"""The installer and its download must agree on the deployment's release."""

import hashlib
import json
import os
import pty
import re
import select
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import computers_ssh as routes
from src.server.services.ssh_pairing import linux_helper as helper


@pytest.fixture
def package(tmp_path, monkeypatch):
    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    monkeypatch.setattr(helper, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(
        helper, "deployment_tunnel_name", AsyncMock(return_value="tunnel-12345678")
    )
    monkeypatch.setattr(
        helper, "ensure_client_key", AsyncMock(return_value={"public_key": f"{_KEY} langalpha"})
    )
    monkeypatch.setattr(routes, "_ssh_settings", AsyncMock())
    digest = hashlib.sha256(b"release").hexdigest()
    (tmp_path / "linux-x86_64.json").write_text(json.dumps({"helper": digest}))
    (tmp_path / f"{digest}.tar.gz").write_bytes(b"release")
    return digest


def test_unconfigured_or_invalid_release_preserves_ssh(package, monkeypatch, tmp_path):
    assert helper.available()
    monkeypatch.setenv("SSH_RELEASE_MIRROR", "https://user:password@example.com")
    assert not helper.available()
    monkeypatch.delenv("SSH_RELEASE_MIRROR")
    (tmp_path / "linux-x86_64.json").write_text('{"helper": "../other"}')
    assert not helper.available()
    monkeypatch.delenv("SSH_RELEASE_DIR")
    assert not helper.available()


@pytest.mark.asyncio
async def test_download_requires_pairing_and_matching_digest(package, monkeypatch):
    load = AsyncMock(
        return_value=SimpleNamespace(
            base="https://example.com",
            token="abc",
            user_id="u",
            computer_id=None,
            tunnel_id=None,
        )
    )
    monkeypatch.setattr(routes.state, "load", load)
    script = (await routes.linux_helper_script("abc")).body
    subprocess.run(["sh", "-n"], input=script, check=True)
    assert package.encode() in script
    assert b"/pairings/abc/linux-helper/download" in script
    req = SimpleNamespace(headers={"X-Helper-Digest": package})
    response = await routes.linux_helper_download("abc", req)
    assert response.path.read_bytes() == b"release"
    assert response.headers["cache-control"] == "no-store"
    with pytest.raises(HTTPException) as mismatch:
        await routes.linux_helper_download(
            "abc", SimpleNamespace(headers={"X-Helper-Digest": "../../etc"})
        )
    assert mismatch.value.status_code == 404
    load.return_value = None
    with pytest.raises(HTTPException) as expired:
        await routes.linux_helper_download("abc", req)
    assert expired.value.status_code == 404


def _computer(computer_id, tunnel):
    return {
        "computer_id": computer_id,
        "kind": "ssh",
        "provider_config": {"tunnel": tunnel},
    }


_MINE, _OTHER, _GIVEN, _LEFT, _THEIRS = (
    f"{n}f8fad5b-d9cb-469f-a165-70867728950e" for n in range(5)
)
_KEY = "ssh-ed25519 AAAAC3+own/key"
_LINE = 'authorized_key=restrict,permitopen="127.0.0.1:*" {} langalpha'
# As the helper keeps a pairing another account made.
_ANOTHERS = f"tunnel_id={_THEIRS}\n" + _LINE.format("ssh-ed25519 AAAAC3+their/key")


@pytest.fixture
def install(package, tmp_path, monkeypatch):
    """Runs the installer over a helper already there, with no systemd or
    download, and says what it did: the steps it took and what it left."""
    monkeypatch.setattr(
        helper,
        "get_computers_for_user",
        AsyncMock(return_value=[_computer("c", _MINE), _computer("d", _OTHER)]),
    )
    monkeypatch.setattr(
        helper, "get_product", lambda: SimpleNamespace(name="Quill & Box")
    )
    root = tmp_path / ".langalpha/helpers/tunnel-12345678"

    async def run(
        record, *, up, reconnect=False, caller="cli", again="", package_starts=None, result="done",
        link="state=connected",
    ):
        script = await helper.render(
            SimpleNamespace(
                base="https://example.com",
                token="abc",
                user_id="u",
                computer_id="c" if reconnect else None,
                tunnel_id=_GIVEN,
            )
        )
        script = script.replace("\ninstall_helper() {", """
step() { echo "$*" >> "$HOME/steps"; }
uname() { echo Linux; }; id() { echo 1000; }; flock() { :; }
systemctl() {
  case "$2 ${3:-}" in
    is-active*) [ -e "$HOME/up" ] ;;
    "enable --now") step start-package; [ -z "$PACKAGE_STARTS" ] || touch "$HOME/up" ;;
    stop*) rm -f "$HOME/up" ;;
  esac
}
install_release() { step install; running || retire true; touch "$HOME/up"; }
retire() { [ "$(saved_pairing)" != replace ] || step retire; }
sleep() { printf 'pairing_id=%s\npairing=%s\n' "$(sed -n s/^id=//p "$dir/pairing")" "$RESULT" > "$dir/state"; }
install_helper() {""", 1)
        (root / "state").mkdir(parents=True, exist_ok=True)
        (root / "state/paired").write_text(record + "\n")
        (root / "state/state").write_text(link + "\n")
        if up:
            (tmp_path / "up").touch()
        if package_starts is not None:
            (root / "package-id").touch()
        ran = subprocess.run(
            ["sh"],
            input=script,
            text=True,
            capture_output=True,
            env={
                **os.environ,
                "HOME": str(tmp_path),
                "LANGALPHA_PAIR_AGAIN": again,
                "LANGALPHA_INSTALLER_CALLER": caller,
                "PACKAGE_STARTS": "yes" if package_starts else "",
                "RESULT": result,
            },
        )
        steps = tmp_path / "steps"
        return SimpleNamespace(
            code=ran.returncode,
            said=ran.stdout + ran.stderr,
            steps=steps.read_text().split("\n")[:-1] if steps.exists() else [],
            asked=(root / "state/pairing").exists(),
            packaged=(root / "package-id").exists(),
        )

    return run


@pytest.mark.asyncio
@pytest.mark.parametrize("caller", ["", "cli"])
@pytest.mark.parametrize(
    ("record", "reconnect", "again", "replaced"),
    [
        (f"tunnel_id={_MINE}", False, "", False),
        (f"tunnel_id={_MINE}\nremoved=", False, "", False),
        (f"tunnel_id={_MINE}\nremoved=2026-12-08T13:50:02Z", False, "", True),
        # Unreadable, so the helper serves nothing on it.
        ("garbage", False, "", True),
        # Asked for by the person at the machine, since its computer is not listed.
        (f"tunnel_id={_MINE}", False, "yes", True),
        (f"tunnel_id={_MINE}", True, "", True),
        # The owner's, left by a computer since deleted or a pairing never confirmed.
        (f"tunnel_id={_LEFT}\n{_LINE.format(_KEY)}", True, "", True),
        # The command of one computer, run on the machine of another.
        (f"tunnel_id={_OTHER}", True, "", False),
        (f"tunnel_id={_OTHER}", True, "yes", True),
    ],
)
async def test_which_pairing_the_installer_replaces(
    install, record, reconnect, again, replaced, caller
):
    ran = await install(record, up=False, reconnect=reconnect, again=again, caller=caller)
    # A helper that is down is repaired either way, and starts on its pairing
    # only where that one stays: the app cannot reconnect a computer that the
    # old one is starting.
    assert ran.steps == ["install"] + ["retire"] * replaced, ran.said
    assert ran.asked == replaced
    # On this status alone the CLI asks before replacing a connection.
    assert ran.code == (3 if caller and not replaced else 0)
    assert ("already connected" in ran.said) == (not replaced and not caller)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("record", "reconnect", "code"),
    [
        (f"tunnel_id={_MINE}", False, 3),
        (_ANOTHERS, False, 3),
        (f"tunnel_id={_OTHER}", True, 3),
        (_ANOTHERS, True, 4),
    ],
)
async def test_a_helper_that_works_is_not_touched_before_the_person_agrees(
    install, record, reconnect, code
):
    ran = await install(record, up=True, reconnect=reconnect)
    # The CLI names another account on 4 alone, so only where it is one.
    assert (ran.code, ran.steps, ran.asked) == (code, [], False)


@pytest.mark.asyncio
async def test_a_reconnect_leaves_another_accounts_connection_until_told(install):
    ran = await install(_ANOTHERS, up=False, reconnect=True)
    assert (ran.code, ran.steps, ran.asked) == (4, ["install"], False)
    # The script has no one to ask, so it says whose it is and how to go on.
    ran = await install(_ANOTHERS, up=True, reconnect=True, caller="")
    assert (ran.code, ran.asked) == (0, False)
    assert "another Quill & Box account." in ran.said
    assert "LANGALPHA_PAIR_AGAIN=yes sh" in ran.said
    ran = await install(_ANOTHERS, up=True, reconnect=True, again="yes")
    assert (ran.code, ran.asked) == (0, True)


@pytest.mark.asyncio
@pytest.mark.parametrize(("refused", "replaced"), [(_THEIRS, True), (_LEFT, False)])
async def test_only_a_refusal_of_this_connection_ends_it(install, refused, replaced):
    # As after the server forgot it while the machine was off. A state the
    # helper had yet to write again tells of the connection before.
    ran = await install(
        _ANOTHERS, up=True, reconnect=True, link=f"state=refused\ntunnel_id={refused}"
    )
    assert (ran.code, ran.asked) == ((0, True) if replaced else (4, False))


@pytest.mark.asyncio
@pytest.mark.parametrize("up", [True, False])
@pytest.mark.parametrize("reconnect", [True, False])
async def test_the_same_command_again_keeps_what_it_connected(install, reconnect, up):
    ran = await install(f"tunnel_id={_GIVEN}", up=up, reconnect=reconnect)
    # The code is bound to the machine's keys by now, so a helper that stopped
    # since is started on this pairing: another could not be made with it.
    assert (ran.code, ran.steps, ran.asked) == (0, [] if up else ["install"], False)
    assert "already connected this computer" in ran.said


@pytest.mark.asyncio
@pytest.mark.parametrize(("landed", "code"), [(_GIVEN, 0), (_OTHER, 3)])
async def test_a_pairing_the_helper_had_yet_to_move_in_is_the_one_that_counts(
    install, tmp_path, landed, code
):
    # Retiring moves it in first, so the older record would have it retired.
    following = tmp_path / ".langalpha/helpers/tunnel-12345678/state/next"
    following.mkdir(parents=True)
    (following / "paired").write_text(f"tunnel_id={landed}\n")
    ran = await install(f"tunnel_id={_MINE}", up=False, reconnect=True)
    assert (ran.code, ran.steps, ran.asked) == (code, ["install"], False)


@pytest.mark.asyncio
async def test_a_refused_pairing_says_why(install):
    ran = await install("garbage", up=True, result="failed\npairing_detail=Computer not found")
    assert ran.code == 1
    assert "Pairing failed: Computer not found\n" in ran.said


@pytest.mark.asyncio
async def test_a_pairing_the_server_removed_is_not_called_connected(install):
    ran = await install(f"tunnel_id={_GIVEN}\nremoved=2026-12-08T13:50:02Z", up=True)
    assert ran.asked


@pytest.mark.asyncio
@pytest.mark.parametrize("starts", [True, False])
async def test_a_package_helper_that_cannot_start_gives_way_to_the_release(install, starts):
    ran = await install(f"tunnel_id={_MINE}", up=False, reconnect=True, package_starts=starts)
    assert ran.code == 0
    assert ran.packaged == starts
    assert ran.steps[:2] == ["retire", "start-package"]
    assert ("install" in ran.steps) == (not starts)


def test_cli_command_carries_the_pairing_to_this_server(monkeypatch):
    base = "https://example.com/app"
    monkeypatch.setattr(helper, "CLI_PACKAGE", "langalpha")
    assert (
        helper.cli_command("abc", base)
        == f"LANGALPHA_CODE=abc npx langalpha@latest connect --server {base}"
    )
    # Another distribution's CLI is not the package npm has under this name.
    monkeypatch.setattr(helper, "CLI_PACKAGE", "quillbox-cli")
    assert helper.cli_command("abc", base) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("computer_id, action", [(None, "new"), ("c", "reconnect")])
async def test_package_target_needs_live_pairing_and_gateway(
    package, monkeypatch, computer_id, action
):
    load = AsyncMock(
        return_value=SimpleNamespace(computer_id=computer_id, package_code="abcd1234")
    )
    monkeypatch.setattr(routes.state, "load", load)
    monkeypatch.delenv("SSH_RELEASE_DIR")
    response = await routes.linux_helper_script("abc", target=True)
    assert response.body == f"tunnel-12345678 {action} abcd1234\n".encode()
    assert response.headers["cache-control"] == "no-store"
    monkeypatch.setattr(helper, "tunnels_enabled", lambda: False)
    with pytest.raises(HTTPException) as disabled:
        await routes.linux_helper_script("abc", target=True)
    assert disabled.value.status_code == 404
    monkeypatch.setattr(helper, "tunnels_enabled", lambda: True)
    load.return_value = None
    with pytest.raises(HTTPException) as expired:
        await routes.linux_helper_script("abc", target=True)
    assert expired.value.status_code == 404


def test_install_instructions_pin_the_same_apt_source():
    source = Path("helper/debian/langalpha-helper.sources")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    guide = Path("helper/debian/README.md").read_text()
    settings = Path("web/src/pages/ChatAgent/components/helperApt.ts").read_text()
    policy = next(line.split(" | ")[0] for line in guide.splitlines() if line.startswith("printf "))
    assert policy in settings
    for instructions in (guide, settings):
        assert f"https://packages.langalpha.ai/apt/{source.name}" in instructions
        assert f"{digest}  $source_file" in instructions
        assert "/etc/apt/preferences.d/00-langalpha-helper.pref" in instructions

    # The package host must not be the source of its own bootstrap command.
    page = Path("helper/debian/site/public/index.html").read_text()
    assert digest not in page
    assert "sudo " not in page and "<script" not in page
    assert "Install with APT" in page and "github.com/ginlix-ai/LangAlpha" in page


def test_package_reads_the_displayed_command_as_data(tmp_path):
    token = "a" * 32
    base = f"https://example.com/api/v1/computers/ssh/pairings/{token}"
    command = helper.command(base + "/script")

    # Capture what curl sees after confirmation. Credentials must
    # travel in stdin even when the URL came from the standalone installer.
    def parse(value, answer="yes", response="tunnel-12345678 new abcd1234"):
        return subprocess.run(
            [
                "bash",
                "-c",
                """
                source helper/debian/cli
                curl() { echo "$*" > "$args"; cat > "$body"; echo "$reply"; }
                confirm() { [[ $answer = yes ]] || fail Cancelled; }
                read_target
                echo "$deployment $mode $pair_url"
                """,
            ],
            env=dict(
                os.environ,
                args=str(tmp_path / "args"),
                body=str(tmp_path / "body"),
                reply=response,
                answer=answer,
            ),
            input=f"{value}\nabcd1234\n",
            text=True,
            capture_output=True,
        )

    for bad in (
        command + f"; touch {tmp_path}/unexpected",
        base.replace("https:", "http:") + "/script",
        base.replace("example.com", "evil@example.com") + "/script",
        base + "/script?redirect=other",
    ):
        assert parse(bad).returncode != 0
    assert parse(command, "no").returncode != 0
    assert not (tmp_path / "args").exists()
    assert not (tmp_path / "unexpected").exists()
    for value in (command, base + "/script"):
        result = parse(value)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == f"tunnel-12345678 new {base}/script"
        assert token not in result.stderr + (tmp_path / "args").read_text()
        assert (
            tmp_path / "body"
        ).read_text() == f'url = "{base}/linux-helper?target=true"\n'
    assert parse(command, response="#!/bin/sh").returncode != 0
    assert parse(command, response="tunnel-12345678 new").returncode != 0
    mismatch = parse(command, response="tunnel-12345678 new ffff1234")
    assert mismatch.returncode != 0 and "mismatch" in mismatch.stderr
    assert "ffff1234" not in mismatch.stderr


@pytest.mark.parametrize(
    "initial, mode, message",
    [
        ("active", "new", "Use Reconnect"),
        ("activating", "new", "Wait for"),
        ("activating", "reconnect", "Wait for"),
        ("inactive", "new", "changed"),
    ],
)
def test_package_connect_protects_restarting_pairing(tmp_path, initial, mode, message):
    result = subprocess.run(
        [
            "bash",
            "-c",
            """
            source helper/debian/cli
            select_target tunnel-12345678
            mkdir -p "$dir"
            touch "$root/package-id" "$dir/paired"
            session() { :; }
            read_target() { :; }
            flock() { :; }
            confirm() { initial=activating; }
            service() {
                [[ $* = "show -p ActiveState --value $unit" ]] || exit 72
                echo "$initial"
            }
            connect
            """,
        ],
        env=dict(
            os.environ,
            HOME=str(tmp_path),
            XDG_CONFIG_HOME=str(tmp_path),
            initial=initial,
            mode=mode,
        ),
        text=True,
        capture_output=True,
    )
    assert result.returncode == 1, result.stderr
    assert message in result.stderr
    assert (tmp_path / ".langalpha/helpers/tunnel-12345678/state/paired").is_file()


@pytest.mark.parametrize("failure", ["disable", "stop", "start", "is-active"])
def test_package_rollback_keeps_login_policy_and_retry_guard(tmp_path, failure):
    result = subprocess.run(
        [
            "bash",
            "-c",
            """
            source helper/debian/cli
            select_target tunnel-12345678
            mkdir -p "$root" "$standalone.d"
            touch "$root/package-id" "$guard"
            service() {
                echo "$*"
                # A power cut here must leave adopt eligible for retry.
                [[ -f $guard ]] || exit 72
                [[ $1 != "$failure" ]]
            }
            restore_standalone
            """,
        ],
        env=dict(
            os.environ,
            HOME=str(tmp_path),
            XDG_CONFIG_HOME=str(tmp_path),
            failure=failure,
        ),
        text=True,
        capture_output=True,
    )
    assert not list(tmp_path.rglob("package-id"))
    assert "stop langalpha-helper@tunnel-12345678.service" in result.stdout
    assert "enable" not in result.stdout + result.stderr
    restore = "start langalpha-helper-tunnel-12345678.service"
    assert (restore in result.stdout) == (failure != "stop")
    if failure == "disable":
        # A failed disable still allows a direct stop and restore.
        assert result.returncode == 0, result.stderr
        assert not list(tmp_path.rglob("langalpha-adopt.conf"))
    else:
        assert result.returncode == 1, result.stderr
        assert restore in result.stderr
        assert list(tmp_path.rglob("langalpha-adopt.conf"))


@pytest.mark.parametrize(
    "interrupt", ["enable", "start", "archive", "retry_disabled", "stale"]
)
def test_package_adoption_interrupted(tmp_path, interrupt):
    result = subprocess.run(
        [
            "bash",
            "-c",
            r"""
            source helper/debian/cli
            select_target tunnel-12345678
            mkdir -p "$dir" "$root/current" "$XDG_CONFIG_HOME/systemd/user"
            echo "# managed by langalpha-helper-$deployment" > "$XDG_CONFIG_HOME/systemd/user/$old"
            touch "$dir/paired" "$root/current/langalpha-helper"
            chmod +x "$root/current/langalpha-helper"
            LANGALPHA_PACKAGE_INSTALLATION=$HOME/installation
            echo current > "$LANGALPHA_PACKAGE_INSTALLATION"
            # The previous boot's helper had the same PID as the new one.
            printf 'pid=42\nstate=connected\n' > "$dir/state"
            sleep() { :; }
            session() { :; }
            flock() { :; }
            if [[ $interrupt = retry_disabled ]]; then
                # Adoption stopped a manually started service before the ID rename.
                mkdir -p "$standalone.d"
                printf '[Unit]\nConditionPathExists=!%%h/.langalpha/helpers/%s/package-id\n' "$deployment" > "$guard"
            fi
            service() {
                echo "$*" >&2
                if [[ $interrupt = retry_disabled && $1 = is-* && $3 = "$old" ]]; then return 1; fi
                if [[ $1 = "$interrupt" && $2 = "$unit" ]]; then
                    # A reboot skips the EXIT trap and leaves both units enabled.
                    trap - EXIT
                    exit 72
                fi
                if [[ $1 = start && $2 = "$unit" && $interrupt != stale ]]; then
                    printf 'pid=42\nstate=connected\n' > "$dir/state"
                fi
                if [[ $1 = show ]]; then echo 42; fi
            }
            mv() {
                command mv "$2" "$3"
                if [[ $3 = "$root/standalone.service" ]]; then exit 72; fi
            }
            adopt
            """,
        ],
        env=dict(
            os.environ,
            HOME=str(tmp_path),
            XDG_CONFIG_HOME=str(tmp_path),
            interrupt=interrupt,
        ),
        text=True,
        capture_output=True,
    )
    root = tmp_path / ".langalpha/helpers/tunnel-12345678"
    old = tmp_path / "systemd/user/langalpha-helper-tunnel-12345678.service"
    guard = old.parent / f"{old.name}.d/langalpha-adopt.conf"
    if interrupt == "stale":
        assert result.returncode == 1, result.stderr
        assert "Package did not connect" in result.stderr
        assert f"start {old.name}" in result.stderr
        assert old.is_file()
        assert not (root / "package-id").exists()
        return
    assert result.returncode == 72, result.stderr
    assert "stop langalpha-helper@" not in result.stderr
    if interrupt in ("archive", "retry_disabled"):
        assert (root / "standalone.service").is_file()
        assert not guard.exists()
    else:
        assert old.is_file()
        assert guard.read_text() == (
            "[Unit]\nConditionPathExists=!%h/.langalpha/helpers/tunnel-12345678/package-id\n"
        )
    if interrupt == "enable":
        assert not (root / "package-id").exists()
    else:
        assert (root / "package-id").read_text().strip() == "current"


@pytest.mark.parametrize("pasted", [True, False])
def test_package_needs_fresh_terminal_confirmation(pasted):
    master, slave = pty.openpty()
    try:
        if pasted:
            os.write(master, b"yes\nyes\n")
        with subprocess.Popen(
            [
                "bash",
                "-c",
                "source helper/debian/cli; confirm 'Replace saved connection?'",
            ],
            stdin=slave,
            stderr=subprocess.PIPE,
        ) as proc:
            try:
                assert select.select([proc.stderr], [], [], 5)[0]
                prompt = proc.stderr.readline()
                code = re.search(rb"Type ([0-9a-f]{6}) to confirm", prompt)
                assert code, prompt
                if not pasted:
                    os.write(master, code[1] + b"\n")
                assert (proc.wait(timeout=5) == 0) is not pasted
            finally:
                proc.kill()
    finally:
        os.close(master)
        os.close(slave)


@pytest.mark.parametrize(
    "error,advice",
    [
        (6, "DNS"),
        (7, "firewall"),
        (28, "network"),
        (35, "handshake"),
        (60, "TLS"),
        (63, "server address"),
        (22, "fresh link"),
        (1, "deployment"),
    ],
)
def test_package_network_advice_keeps_url_private(error, advice):
    token = "f" * 32
    result = subprocess.run(
        [
            "bash",
            "-c",
            """
            source helper/debian/cli
            confirm() { :; }
            curl() { cat >/dev/null; return "$error"; }
            read_target
        """,
        ],
        env=dict(os.environ, error=str(error)),
        input=f"https://example.org/api/v1/computers/ssh/pairings/{token}/script\n",
        text=True,
        capture_output=True,
    )
    assert result.returncode and advice in result.stderr
    assert token not in result.stdout + result.stderr
