"""The Python every runtime on a login shares: a damaged one is replaced, and
nothing that goes wrong on the way costs the login the one it has."""

import gzip
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers import _ssh_python as shared
from harness.core.sandbox.providers._ssh_packages import PYTHON_ONLY_PROBE, runtime_probe
from harness.core.sandbox.providers._ssh_shortfall import InstallShort, Shortfall

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")

# As uv 0.12: a Python that is there is accepted unless its build settings do
# not read, and only a missing one is fetched, or taken from the archive kept.
UV = """#!/bin/sh
p="$UV_PYTHON_INSTALL_DIR/cpython-3.12.9-test"
if [ -e "$T/uv-broken" ]; then exit 1; fi
if [ -e "$p" ]; then [ ! -e "$p/unreadable" ]; exit; fi
a="$UV_PYTHON_CACHE_DIR/python.tar.gz"
if [ ! -e "$a" ]; then
  if [ -n "$UV_OFFLINE" ] || [ -e "$T/offline" ]; then
    echo "error: Failed to install cpython-3.12.9-test"
    echo '  cause: Failed to download `https://github.com/python.tar.gz`'
    exit 1
  fi
  echo x >> "$T/downloads"; mkdir -p "$UV_PYTHON_CACHE_DIR"; echo python | gzip > "$a"
fi
gzip -t "$a" 2>/dev/null || { echo "error: Failed to extract archive"; exit 1; }
mkdir -p "$p/bin"; cp "$T/python" "$p/bin/python3"
ln -sfn "$p" "$UV_PYTHON_INSTALL_DIR/cpython-3.12-test"
if [ -e "$T/bad-copies" ]; then touch "$p/broken"; fi
"""
# Answers the check unless damaged, and marks the copy whose paths were moved.
PYTHON = """#!/bin/sh
d=${0%/bin/python3}
if [ $# -gt 2 ]; then echo "$3 $4" > "$d/repointed"; exit 0; fi
[ -e "$d/broken" ] || [ -e "$d/unreadable" ] || echo yes
"""


class Machine:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.pythons = tmp_path / "pythons"
        self.python = self.pythons / "cpython-3.12.9-test"
        self.archive = tmp_path / "archives/python.tar.gz"
        for name, text in (("uv", UV), ("python", PYTHON)):
            (tmp_path / name).write_text(text)
            (tmp_path / name).chmod(0o755)

    def ensure(self, *, anew: bool = False) -> subprocess.CompletedProcess:
        script = shared.ensure_python_script("3.12", str(self.archive.parent))
        return subprocess.run(
            ["bash", "-c", f'set -euo pipefail\necho "__phase python 1"\n{shared.PYTHON_SH}{script}ensure_python "$T/uv" "{"1" if anew else ""}" || exit 1'],
            env={"PATH": "/usr/bin:/bin", "T": str(self.tmp), "UV_PYTHON_INSTALL_DIR": str(self.pythons)},
            text=True, stdout=subprocess.PIPE,
        )

    def downloads(self) -> int:
        log = self.tmp / "downloads"
        return len(log.read_text().splitlines()) if log.exists() else 0

    def leftovers(self) -> list[Path]:
        return list(self.pythons.glob(".fresh.*"))


@pytest.fixture
def machine(tmp_path):
    machine = Machine(tmp_path)
    assert machine.ensure().returncode == 0
    (tmp_path / "downloads").unlink()
    return machine


def test_a_sound_python_is_left_alone_with_no_network(machine):
    (machine.tmp / "offline").touch()
    (machine.python / "same").touch()
    assert machine.ensure().returncode == 0
    assert (machine.python / "same").exists()


@pytest.mark.parametrize("damage", ["unreadable", "broken"])
def test_a_damaged_python_is_replaced(machine, damage):
    """Whether uv itself refuses it or only running it shows the damage."""
    (machine.python / damage).touch()
    assert machine.ensure().returncode == 0
    assert not (machine.python / damage).exists()
    built, placed = (machine.python / "repointed").read_text().split()
    assert ".fresh." in built and placed == str(machine.python)
    assert machine.downloads() == 1
    assert not machine.archive.exists() and not machine.leftovers()


def test_a_sound_python_is_not_replaced_for_a_failure_of_uvs_own(machine):
    (machine.tmp / "uv-broken").touch()
    (machine.python / "same").touch()
    assert machine.ensure().returncode == 0
    assert (machine.python / "same").exists()


def test_what_venvs_link_to_is_what_counts(machine):
    """uv finds the Python without its link, and every venv stays broken."""
    link = machine.pythons / "cpython-3.12-test"
    link.unlink()
    (machine.tmp / "uv-broken").touch()
    assert machine.ensure().returncode == 1
    (machine.tmp / "uv-broken").unlink()
    (machine.python / "unreadable").touch()
    assert machine.ensure().returncode == 0
    assert link.resolve() == machine.python.resolve()


def test_a_uv_that_cannot_run_is_not_called_damage(machine):
    (machine.python / "broken").touch()
    (machine.tmp / "uv-broken").touch()
    done = machine.ensure()
    assert done.returncode == 1
    assert Shortfall.read(done.stdout).kind == "other"


def test_one_left_aside_by_a_killed_install_comes_back(machine):
    """Damaged as it is, a computer may still run on it."""
    (machine.python / "broken").touch()
    aside = machine.pythons / ".fresh.killed/old"
    aside.mkdir(parents=True)
    machine.python.rename(aside / machine.python.name)
    (machine.tmp / "offline").touch()
    assert machine.ensure().returncode == 1
    assert (machine.python / "broken").exists() and not machine.leftovers()


@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root writes anywhere")
def test_one_left_aside_is_kept_until_it_can_come_back(machine):
    aside = machine.pythons / ".fresh.killed/old"
    aside.mkdir(parents=True)
    machine.python.rename(aside / machine.python.name)
    (machine.tmp / "offline").touch()
    machine.pythons.chmod(0o555)
    try:
        assert machine.ensure().returncode == 1
    finally:
        machine.pythons.chmod(0o755)
    assert machine.ensure().returncode == 0
    assert (machine.python / "bin/python3").exists() and not machine.leftovers()


def test_an_empty_interpreter_does_not_pass(tmp_path):
    """A shell runs an empty file as a command that succeeds."""
    python = tmp_path / "venv/bin/python"
    python.parent.mkdir(parents=True)
    python.touch(mode=0o755)
    for probe in (PYTHON_ONLY_PROBE, runtime_probe(minimal=True)):
        assert subprocess.run(["bash", "-c", f'{probe}healthy "$1"', "_", str(tmp_path)]).returncode


def test_a_damaged_python_stays_until_there_is_another(machine):
    (machine.python / "broken").touch()
    (machine.tmp / "offline").touch()
    done = machine.ensure()
    assert done.returncode == 1
    assert (machine.python / "bin/python3").exists() and not machine.leftovers()
    assert Shortfall.read(done.stdout).kind == "network"


def test_a_machine_nothing_helps_downloads_once(machine):
    (machine.python / "broken").touch()
    (machine.tmp / "bad-copies").touch()
    for _ in range(2):
        done = machine.ensure()
        assert done.returncode == 1
        assert Shortfall.read(done.stdout).kind == "blocked"
    assert machine.downloads() == 1

    # Kept, but no use once it is damaged too: uv would never replace it.
    (machine.tmp / "bad-copies").unlink()
    machine.archive.write_bytes(gzip.compress(b"python")[:-4])
    assert machine.ensure().returncode == 0
    assert machine.downloads() == 2


def test_a_repair_replaces_a_python_that_passes(machine):
    """The check meets only some damage, so a repair does not ask it. The one
    there stays when no other can be had."""
    (machine.python / "same").touch()
    (machine.tmp / "offline").touch()
    assert machine.ensure(anew=True).returncode == 1
    assert (machine.python / "same").exists()
    (machine.tmp / "offline").unlink()
    assert machine.ensure(anew=True).returncode == 0
    assert not (machine.python / "same").exists() and not machine.leftovers()


@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root writes anywhere")
@pytest.mark.parametrize("had", [True, False], ids=["damaged", "none_there"])
def test_a_folder_that_takes_no_new_copy_is_named(machine, had):
    if had:
        (machine.python / "broken").touch()
    else:
        shutil.rmtree(machine.python)
    machine.pythons.chmod(0o555)
    try:
        done = machine.ensure()
    finally:
        machine.pythons.chmod(0o755)
    assert done.returncode == 1
    said = Shortfall.read(done.stdout)
    assert said.kind == "locked" and "write access to ~/.langalpha/python" in said.for_owner


@pytest.mark.parametrize("output, reason", [
    ("__phase uv 1\ncurl: (22) The requested URL returned error: 403\n__unfetched github.com\n", "a setup file from github.com"),
    ("__phase packages 1\nerror: Failed to fetch: `https://me:SECRET@idx.example/simple/x`\n", "Python packages from idx.example"),
    # An earlier phase went on without it, so it is not what stopped this one.
    ("__phase browsers 1\nerror: Failed to fetch: `https://a.example`\n__phase packages 2\nboom\n", None),
    ("__phase packages 1\nerror: Failed to fetch: `https://a.example/x`: 404 Not Found\n", None),
])
def test_a_failed_download_names_the_server(output, reason):
    found = Shortfall.read(output)
    assert found.kind == ("network" if reason else "other")
    if reason:
        assert found.for_owner.startswith(f"Couldn't download {reason}. ")


@pytest.mark.parametrize("tool, status, named", [("curl", 22, True), ("curl", 28, True), ("curl", 23, False)])
def test_the_scripts_own_download_names_its_server(tmp_path, tool, status, named):
    """Whatever words the tool has for it, unless it was the disk that failed."""
    script = bootstrap.bootstrap_script(lock_wait_s=1, computer="c1")
    fetch = script[script.index("fetch() {") : script.index("verify() {")]
    (tmp_path / tool).write_text(f"#!/bin/sh\nexit {status}\n")
    (tmp_path / tool).chmod(0o755)
    done = subprocess.run(
        ["bash", "-c", f"set -euo pipefail\n{fetch}fetch https://github.com/a/b.tgz {tmp_path}/b; echo went on"],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin"}, text=True, stdout=subprocess.PIPE,
    )
    assert done.returncode == 1
    assert done.stdout == ("__unfetched github.com\n" if named else "")


def test_every_failed_install_has_a_code_and_a_sentence():
    said = InstallShort(Shortfall("other"))
    assert said.code == "install_failed" and str(said)
