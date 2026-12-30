"""The Windows command, and the script it runs on a person's PC."""

import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.app import computers_ssh as routes
from src.server.services import windows_start
from src.server.services.ssh_pairing import linux_helper, windows_helper

_IMAGE = b"environment"
_DIGEST = hashlib.sha256(_IMAGE).hexdigest()
_TUNNEL = "0f8fad5b-d9cb-469f-a165-70867728950e"


@pytest.fixture
def release(tmp_path, monkeypatch):
    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    monkeypatch.setattr(linux_helper, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(
        windows_helper, "deployment_tunnel_name", AsyncMock(return_value="tunnel-12345678")
    )
    monkeypatch.setattr(
        windows_helper,
        "get_computer",
        AsyncMock(
            return_value={"kind": "ssh", "provider_config": {"tunnel": _TUNNEL}}
        ),
    )
    monkeypatch.setattr(routes, "_ssh_settings", AsyncMock())
    helper = hashlib.sha256(b"helper").hexdigest()
    (tmp_path / f"{helper}.tar.gz").write_bytes(b"helper")
    (tmp_path / f"{_DIGEST}.wsl").write_bytes(_IMAGE)
    manifest = tmp_path / "linux-x86_64.json"
    manifest.write_text(json.dumps({"helper": helper, "windows": _DIGEST}))
    return manifest


def _pairing(**over):
    return SimpleNamespace(
        **{"token": "abc", "base": "https://example.com", "user_id": "u", "computer_id": None}
        | over
    )


async def _script(monkeypatch, *, product="LangAlpha", **over) -> str:
    monkeypatch.setattr(
        windows_helper, "get_product", lambda: SimpleNamespace(name=product)
    )
    monkeypatch.setattr(routes.state, "load", AsyncMock(return_value=_pairing(**over)))
    return (await routes.windows_script("abc")).body.decode()


def test_is_offered_only_with_an_environment_to_install(release):
    assert windows_helper.available()
    whole = json.loads(release.read_text())
    # Half on each processor connects neither.
    release.write_text(json.dumps({"helper": whole["helper"]}))
    release.with_name("linux-aarch64.json").write_text(
        json.dumps({"helper": "a" * 64, "windows": whole["windows"]})
    )
    assert not windows_helper.available()
    assert windows_helper.command("https://example.com/p/abc/script") == (
        "irm 'https://example.com/p/abc/windows' | iex"
    )


@pytest.mark.asyncio
async def test_script_is_this_deployments(release, monkeypatch):
    script = await _script(monkeypatch, product="Quill’s & Box")
    assert "$product = 'Quill’’s & Box'" in script
    assert "$environment = 'Quill-s-Box'" in script
    assert "$deployment = 'tunnel-12345678'" in script
    assert f"'AMD64' {{ '{_DIGEST}' }} 'ARM64' {{ '' }}" in script
    assert "$reconnecting = ''" in script
    # The uninstaller travels in it, quoted once more.
    assert "$product = ''Quill’’’’s & Box''" in script
    assert not re.search(r"\b(UNINSTALLER|FIXER|KEY|RECONNECT_URL|INSTALLER_CONFIG|DOWNLOAD_CONFIG|SERVER)\b", script)
    assert "# include" not in script
    # The code reaches curl on its input: arguments are logged on many a PC.
    assert "'#', 'url = \"https://example.com" in script
    assert not re.search(r"curl\.exe[^\n]*abc", script)


@pytest.mark.asyncio
async def test_what_stays_on_the_pc_holds_no_code(release, monkeypatch):
    monkeypatch.setattr(windows_helper.env, "PUBLIC_APP_URL", "https://app.example.com")
    fill = linux_helper.fill
    left = {}

    def keep(name, values, quote):
        left[name] = fill(name, values, quote)
        return left[name]

    monkeypatch.setattr(linux_helper, "fill", keep)
    script = await _script(monkeypatch, token="0123456789abcdef")
    del left["windows.ps1"]
    assert set(left) == {"windows_fix.ps1", "windows_uninstall.ps1"}
    for text in left.values():
        assert "0123456789abcdef" not in text and "/pairings/" not in text
    assert "'https://app.example.com/settings?tab=computers&reconnect=windows'" in left["windows_fix.ps1"]
    # The link the app opens is the one registered, and what it says goes nowhere.
    assert await windows_helper.fix_link() == "langalpha-tunnel-12345678:fix"
    assert "$key = 'langalpha-tunnel-12345678'" in script
    assert not re.search(r"fix\.ps1[^\n]*%1", script)


class _PC:
    """A connected PC, whose PowerShell prints *said*."""

    def __init__(self, said):
        self.said, self.ran = said, []

    async def run_on_machine(self, script, *, timeout):
        self.ran.append(script)
        if isinstance(self.said, Exception):
            raise self.said
        return self.said


@pytest.mark.parametrize(
    ("said", "starts"),
    [
        ("start=on\n", True),
        ("start=off\n", False),
        ("", None),
        ("start=", None),
        (TimeoutError(), None),
    ],
)
@pytest.mark.asyncio
async def test_a_pc_that_does_not_say_how_it_starts_is_not_known(monkeypatch, said, starts):
    monkeypatch.setattr(
        windows_start, "deployment_tunnel_name", AsyncMock(return_value="tunnel-12345678")
    )
    pc = _PC(said)
    assert await windows_start.starts_with_windows(pc) is starts
    # Neither runs the whole fix, which can restart what the agent is using.
    assert pc.ran[0].count("fix.ps1") == pc.ran[0].count("fix.ps1) -Check") == 1
    await windows_start.starts_with_windows(pc, turn_on=True)
    assert pc.ran[1].count("fix.ps1") == pc.ran[1].count("fix.ps1) -Start") == 1


@pytest.mark.asyncio
async def test_reconnect_names_the_tunnel_to_look_for(release, monkeypatch):
    script = await _script(monkeypatch, computer_id="c")
    assert f"$reconnecting = '{_TUNNEL}'" in script


@pytest.mark.parametrize(
    ("product", "name"), [("LangAlpha", "LangAlpha"), ("-Q & A.", "Q-A"), ("智研", "Agent")]
)
def test_environment_is_named_as_wsl_takes_it(product, name):
    assert windows_helper.environment_name(product) == name


@pytest.mark.asyncio
async def test_expired_code_says_so_in_powershell(release, monkeypatch):
    monkeypatch.setattr(routes.state, "load", AsyncMock(return_value=None))
    script = (await routes.windows_script("abc")).body.decode()
    # One line for the desktop app to read, the other for a person.
    assert script.count("\n") == 1
    assert "{ Write-Host '@result failed " in script and "else { Write-Host '" in script


@pytest.mark.asyncio
async def test_environment_downloads_by_its_digest(release, monkeypatch):
    monkeypatch.setattr(routes.state, "load", AsyncMock(return_value=_pairing()))
    request = SimpleNamespace(headers={"X-Helper-Digest": _DIGEST})
    response = await routes.linux_helper_download("abc", request)
    assert response.path.read_bytes() == _IMAGE


@pytest.mark.skipif(not shutil.which("pwsh"), reason="PowerShell is not installed")
@pytest.mark.asyncio
async def test_all_scripts_parse(release, monkeypatch, tmp_path):
    script = tmp_path / "windows.ps1"
    script.write_text(await _script(monkeypatch, product="Quill’s & Box"), "utf-8-sig")
    said = subprocess.run(
        [
            shutil.which("pwsh"), "-NoProfile", "-Command",
            "$e = $null; $a = [Management.Automation.Language.Parser]::ParseFile($env:SCRIPT, [ref]$null, [ref]$e); $e;"
            "$inner = $a.FindAll({ $args[0] -is [Management.Automation.Language.StringConstantExpressionAst] -and"
            " $args[0].Value -match '^# (Takes off|Checks what keeps) this PC' }, $true);"
            "if ($inner.Count -ne 2) { 'one of the two it leaves is missing' };"
            "$inner | ForEach-Object { $null = [Management.Automation.Language.Parser]::ParseInput($_.Value, [ref]$null, [ref]$e); $e }",
        ],
        env={"SCRIPT": str(script), "PATH": "/usr/bin:/bin", "HOME": str(tmp_path)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert said.stdout.strip() == ""


_SYSTEM_PATH = "/usr/bin:/bin"


def _has_the_environments_tools() -> bool:
    """GNU tools as recent as Ubuntu 24.04's: ``find`` takes a list from 4.9."""
    listed = ["find", "-files0-from", "-", "-maxdepth", "0"]
    return sys.platform == "linux" and not subprocess.run(
        listed, input=b"/\0", capture_output=True, env={"PATH": _SYSTEM_PATH}
    ).returncode


@pytest.mark.skipif(not _has_the_environments_tools(), reason="needs GNU findutils 4.9 or newer")
def test_uninstall_copy_leaves_out_the_keys_and_nothing_of_the_person(tmp_path):
    """The environment is deleted once this says "copied", so a file missing
    from the copy is lost."""
    text = (Path(windows_helper.__file__).parent / "scripts/windows_uninstall.ps1").read_text()
    script = re.search(r"root @'\n(set -eu.*?)\n'@", text, re.S).group(1)
    home, copy, linked, stubs = (tmp_path / n for n in ("home", "copy", "linked", "stubs"))
    script = script.replace("find / -xdev", f"find {home} -xdev").replace("/home/agent", str(home))
    computer = "0123456789abcdef" * 2
    files = {
        "langalpha/.langalpha-root": computer,
        "langalpha/_internal/.vault_secrets.json": "key",
        "langalpha/_internal/leftovers/old.txt": "kept",
        "langalpha/work/report.md": "kept",
        "_internal/notes.md": "kept",
        "project/.langalpha-root": ".",
        "project/_internal/data.txt": "kept",
        "-odd [1]*.txt": "kept",
        ".hidden/we[i]rd/.langalpha-root": computer,
        ".hidden/we[i]rd/_internal/.cli_token.json": "key",
        ".hidden/we[i]rd/plan.md": "kept",
        "linked/.langalpha-root": computer,
        # A folder of the person's by the name the copy gives workspaces elsewhere.
        "outside the home folder/mine.txt": "kept",
    }
    for name, content in files.items():
        (home / name).parent.mkdir(parents=True, exist_ok=True)
        (home / name).write_text(content)
    for folder in (copy, linked, stubs):
        folder.mkdir()
    (linked / "file.txt").write_text("kept")
    (home / "linked/_internal").symlink_to(linked)
    for name, body in {"systemctl": "exit 0", "id": "echo 1000", "pkill": "exit 1", "pgrep": "exit 1"}.items():
        (stubs / name).write_text(f"#!/bin/sh\n{body}\n")
        (stubs / name).chmod(0o755)

    def run(script):
        shutil.rmtree(copy)
        copy.mkdir()
        time.sleep(0.01)
        return subprocess.run(
            ["sh", "-c", script],
            env={"PATH": f"{stubs}:{_SYSTEM_PATH}", "LANGALPHA_TO": str(copy)},
            capture_output=True,
            text=True,
        )

    said = run(script)
    assert said.stdout == "copied\n", said.stderr
    there = {str(f.relative_to(copy)): f.read_text() for f in copy.rglob("*") if f.is_file()}
    assert there.items() >= {n: c for n, c in files.items() if c == "kept"}.items()
    assert "key" not in there.values()
    assert (linked / "file.txt").exists()

    # One lost there meanwhile, one there under another name, and one changed here.
    last = "\nsort -z -o expected expected\n"
    assert script.count(last) == 1
    report = "langalpha/work/report.md"
    for meanwhile in (f"rm {copy}/{report}", f"mv {copy}/{report} {copy}/other", f"echo more >> {home}/{report}"):
        assert "copied" not in run(script.replace(last, f"\n{meanwhile}{last}")).stdout
