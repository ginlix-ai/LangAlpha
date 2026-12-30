"""Runtimes on one login shared by computers at different recipes, run against
shims for everything the install would download: a computer joins a complete
runtime of its recipe first, else builds one beside its own; what its former
venv held beyond the recipe goes along, or it stays where it was; what no
computer holds goes, never the top-level one older code uses nor an entry of
another form."""

from __future__ import annotations

import fcntl
import os
import shlex
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers._ssh_python import UNSOUND_MARK
from harness.core.sandbox.providers._ssh_shell import env_file
from tests.unit.server.services.test_ssh_removal import _machine_with_a_computer, _uninstall

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")

ALL = None
CORE = bootstrap.selected_groups([])
DOCS = bootstrap.selected_groups(["documents"])
_ARCH = "x86_64-unknown-linux-musl"
# A venv's Python, which runs only the carry's own snippet (the one call with
# -I), with the real interpreter, and passes the check of the shared Python.
_PYTHON = f'#!/bin/sh\ncase "$1" in -IBc) echo yes ;; -I) exec {shlex.quote(sys.executable)} "$@" ;; esac\nexit 0\n'
# ``uv pip list`` of a fake venv, from its ``frozen`` lines: an editable is
# named by its folder, a direct reference by its name, at the version in the
# file's name where there is one.
_PIP_LIST = r"""import json, re, sys
from pathlib import Path
frozen, form = Path(sys.argv[1]), sys.argv[2]
rows = []
for line in (frozen.read_text().splitlines() if frozen.exists() else []):
    line = line.strip()
    if not line:
        continue
    if line.startswith("-e "):
        where = line[3:].removeprefix("file://")
        rows.append({"name": Path(where).name, "version": "0", "editable_project_location": where})
    elif " @ " in line:
        name, url = line.split(" @ ", 1)
        v = re.search(r"-([0-9][^-/]*)-", url)
        rows.append({"name": name, "version": v.group(1) if v else "0"})
    else:
        name, _, version = line.partition("==")
        rows.append({"name": name, "version": version or "0"})
print(json.dumps(rows) if form == "json" else "\n".join(f"{r['name']}=={r['version']}" for r in rows))
"""


class Login:
    """A login's home, with a fake uv that keeps each venv's packages in a
    ``frozen`` file, and the downloads served from local tarballs."""

    def __init__(self, tmp_path: Path) -> None:
        self.home = tmp_path / "home"
        self.state = self.home / bootstrap.STATE_DIR
        self.shim = tmp_path / "shim"
        self.log = tmp_path / "installed"
        self.fetched = tmp_path / "fetched"
        self.fail = tmp_path / "fail"
        # With this file, an offline install misses the cache.
        self.miss = tmp_path / "miss"
        # Fails every venv.
        self.no_venv = tmp_path / "no-venv"
        # What every install was constrained to.
        self.constraints = tmp_path / "constraints"
        # Fails the reading of a venv's packages.
        self.unlisted = tmp_path / "unlisted"
        self._tool(tmp_path / "venv-python", _PYTHON)
        q = lambda path: shlex.quote(str(path))  # noqa: E731
        self.uv = uv = (
            "#!/bin/sh\n"
            f'case "$1" in --version) echo "uv {bootstrap.UV_VERSION}" ;;\n'
            # The shared Python, at uv's link, answers as a venv's does.
            '  python) d="$UV_PYTHON_INSTALL_DIR/cpython-3.12.9-test"; mkdir -p "$d/bin"; '
            f"cp {q(tmp_path / 'venv-python')} \"$d/bin/python3\"; "
            'ln -sfn "$d" "$UV_PYTHON_INSTALL_DIR/cpython-3.12-test" ;;\n'
            # As uv's, which seeds pip last and takes no folder that is there.
            f'  venv) [ ! -e {q(self.no_venv)} ] || exit 1; for a; do d=$a; done\n'
            '    case "$*" in *--allow-existing*) ;; *) [ ! -e "$d" ] || exit 1 ;; esac; mkdir -p "$d/bin"\n'
            f'    case "$*" in *--seed*) [ -z "${{UV_OFFLINE:-}}" ] || [ ! -e {q(self.miss)} ] || exit 1 ;; esac; '
            f"cp {q(tmp_path / 'venv-python')} \"$d/bin/python\" ;;\n"
            '  pip) op=$2; shift 2; py=; pk=; rq=; cs=; fm=; dry=\n'
            # A requirements file is read where it is named, whatever its path holds.
            '    while [ $# -gt 0 ]; do case "$1" in --python) py=$2; shift ;; -r) rq="$rq$(cat "$2")\n"; shift ;;\n'
            '      -c) cs=$2; shift ;; --format) fm=$2; shift ;; --color) shift ;;\n'
            '      --dry-run) dry=1 ;; -*) ;; *) pk="$pk $1" ;; esac; shift; done\n'
            '    v=${py%/bin/python}\n'
            '    case "$op" in freeze) cat "$v/frozen" 2>/dev/null ;;\n'
            f'      list) [ ! -e {q(self.unlisted)} ] || exit 1\n'
            f'        {q(sys.executable)} -c {shlex.quote(_PIP_LIST)} "$v/frozen" "$fm" ;;\n'
            f'      install) [ ! -e {q(self.fail)} ] || exit 1\n'
            f'        [ -z "${{UV_OFFLINE:-}}" ] || [ ! -e {q(self.miss)} ] || exit 1\n'
            '        all=$({ for p in $pk; do echo "$p"; done; printf "%s" "$rq"; })\n'
            # A requirement naming "gone" is not there to install; one naming
            # "replaces" would take out another build of what the venv holds.
            '        case "$all" in *unresolvable*|*gone*) exit 1 ;; esac\n'
            '        if [ -n "$dry" ]; then case "$all" in *replaces*) echo " - core==1.0" ;; esac; exit 0; fi\n'
            f'        echo "$v ${{UV_OFFLINE:+offline}}" >> {q(self.log)}\n'
            f'        [ -z "$cs" ] || cat "$cs" >> {q(self.constraints)}\n'
            '        echo "$all" >> "$v/frozen" ;; esac ;;\n'
            "esac\nexit 0\n"
        )
        rg = f"#!/bin/sh\necho ripgrep {bootstrap.RIPGREP_VERSION}\n"
        downloads = tmp_path / "downloads"
        self._tarball(downloads / "uv.tgz", {f"uv-{_ARCH}/uv": uv, f"uv-{_ARCH}/uvx": uv})
        self._tarball(
            downloads / "rg.tgz", {f"ripgrep-{bootstrap.RIPGREP_VERSION}-{_ARCH}/rg": rg}
        )
        self._tool(self.shim / "uname", '#!/bin/sh\ncase "$1" in -m) echo x86_64 ;; *) echo Linux ;; esac\n')
        self._tool(
            self.shim / "curl",
            "#!/bin/sh\n"
            'while [ $# -gt 0 ]; do case "$1" in -o) o=$2; shift ;; http*) u=$1 ;; esac; shift; done\n'
            f'echo "$u" >> {q(self.fetched)}\n'
            f'case "$u" in *astral-sh*) cp {q(downloads / "uv.tgz")} "$o" ;; *) cp {q(downloads / "rg.tgz")} "$o" ;; esac\n',
        )
        self._tool(
            self.shim / "sha256sum",
            f'#!/bin/sh\ncase "$1" in *uv.tgz) echo "{bootstrap._UV_SHA256[_ARCH]}  $1" ;;\n'
            f'  *) echo "{bootstrap._RIPGREP_SHA256[_ARCH]}  $1" ;; esac\n',
        )

    @staticmethod
    def _tool(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        path.chmod(0o755)

    def _tarball(self, path: Path, members: dict[str, str]) -> None:
        staged = path.parent / "staged"
        for name, text in members.items():
            self._tool(staged / name, text)
        with tarfile.open(path, "w:gz") as tar:
            for name in members:
                tar.add(staged / name, arcname=name)

    def env(self) -> dict[str, str]:
        return {"PATH": f"{self.shim}:/usr/bin:/bin", "HOME": str(self.home)}

    def computer(self, name: str, *, record: str | None = None, ran: bool = False) -> Path:
        """A computer's folder; *ran* gives it the env file a start leaves."""
        folder = self.state / "computers" / name
        folder.mkdir(parents=True, exist_ok=True)
        if record is not None:
            (folder / bootstrap.RUNTIME_RECORD).write_text(record + "\n")
        if ran:
            (folder / "env.sh").write_text("export A=1\n")
        return folder

    def legacy(self, *, packages: str = "") -> None:
        """The top-level runtime older code installs, complete for ALL."""
        for tool in ("uv", "uvx"):
            self._tool(self.state / "bin" / tool, self.uv)
        self._tool(self.state / "venv" / "bin" / "python", _PYTHON)
        (self.state / "venv" / "frozen").write_text(packages)
        (self.state / ".bootstrap").write_text(bootstrap.recipe_hash() + "\n")

    def check(self, computer: str, groups: frozenset[str] | None) -> str:
        return subprocess.run(
            ["bash", "-c", bootstrap.stamp_check_script(computer, groups)],
            env=self.env(), capture_output=True, text=True, check=True,
        ).stdout.strip()

    def install(self, computer: str, groups: frozenset[str] | None, *, wait: int = 5) -> subprocess.CompletedProcess:
        done = subprocess.run(
            ["bash", "-c", bootstrap.bootstrap_script(lock_wait_s=wait, computer=computer, groups=groups)],
            env=self.env(), capture_output=True, text=True,
        )
        deadline = time.monotonic() + 10
        while any(self.state.glob(".langalpha-removing.*")) and time.monotonic() < deadline:
            time.sleep(0.05)
        return done

    def record(self, computer: str) -> str:
        return (self.state / "computers" / computer / bootstrap.RUNTIME_RECORD).read_text().strip()

    def runtime(self, computer: str) -> Path:
        return self.state / "runtime" / self.record(computer)

    def stamp(self, runtime: Path) -> str:
        return (runtime / bootstrap.STAMP_FILE).read_text().strip()

    def runtimes(self) -> list[str]:
        return sorted(p.name for p in (self.state / "runtime").iterdir())

    def installs(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []

    def frozen(self, computer: str) -> str:
        return (self.runtime(computer) / "venv" / "frozen").read_text()

    def add(self, computer: str, *packages: str) -> None:
        """Packages the agent installed into the computer's venv."""
        with open(self.runtime(computer) / "venv" / "frozen", "a") as frozen:
            frozen.write("".join(f"{p}\n" for p in packages))


def test_an_update_is_built_beside_the_runtime_and_takes_its_packages(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    former = login.record("a")
    login.add("a", "mine==1.0")
    fetched = login.fetched.read_text()

    done = login.install("a", ALL)

    assert done.returncode == 0, done.stderr
    assert "mine==1.0" in login.frozen("a")
    assert login.stamp(login.runtime("a")) == bootstrap.recipe_hash(ALL)
    assert login.record("a") != former and login.runtimes() == [login.record("a")]
    assert login.fetched.read_text() == fetched
    assert login.check("a", ALL) == "current"


def test_a_runtime_that_runs_starts_while_its_python_cannot_be_replaced(tmp_path):
    """Damage only pip and uv meet is worth a repair, never a failed start."""
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    runtime = login.runtime("a")
    for python in (runtime / "venv/bin/python", tmp_path / "venv-python"):
        python.write_text(_PYTHON.replace("echo yes", 'case "$2" in *sysconfig*) exit 1 ;; esac; echo yes'))

    assert login.check("a", CORE) == "stale"
    done = login.install("a", CORE)
    assert done.returncode == 0, done.stdout
    assert "__phase packages" not in done.stdout
    assert login.runtime("a") == runtime and login.stamp(runtime) == bootstrap.recipe_hash(CORE)

    # The next start does not wait on the same download. One a day later does.
    assert login.check("a", CORE) == "current"
    tried = login.state / UNSOUND_MARK
    os.utime(tried, (0, 0))
    assert login.check("a", CORE) == "stale"


def test_a_venv_its_owner_broke_is_not_installed_again(tmp_path):
    """Only the shared Python is replaced. A new venv would lose what was added."""
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    login.add("a", "mine==1.0")
    venv = login.runtime("a") / "venv"
    # As uv links it. The venv's own start fails, the interpreter's does not.
    shared = tmp_path / "shared-python"
    shared.write_text("#!/bin/sh\ncase \"$0\" in */venv/*) exit 1 ;; esac\necho yes\n")
    shared.chmod(0o755)
    (venv / "bin/python").unlink()
    (venv / "bin/python").symlink_to(shared)

    assert login.check("a", CORE) == "current"
    assert login.install("a", CORE).returncode == 0
    assert "mine==1.0" in login.frozen("a")


def test_a_first_install_with_nothing_cached_goes_to_the_index(tmp_path):
    """The try from the cache leaves half a venv, which the next must not meet."""
    login = Login(tmp_path)
    login.computer("a")
    login.miss.touch()
    done = login.install("a", CORE)
    assert done.returncode == 0, done.stdout
    assert login.check("a", CORE) == "current"


def test_a_venv_whose_python_went_away_keeps_its_packages(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    login.add("a", "mine==1.0")
    venv = login.runtime("a") / "venv"
    (venv / f"lib/python{bootstrap.PYTHON_VERSION}").mkdir(parents=True)
    (venv / "bin/python").unlink()

    assert login.check("a", CORE) == "stale"
    # A uv that cannot link it leaves it for the next start.
    login.no_venv.touch()
    assert login.install("a", CORE).returncode != 0
    assert "mine==1.0" in login.frozen("a")
    login.no_venv.unlink()
    assert login.install("a", CORE).returncode == 0
    assert login.check("a", CORE) == "current"
    assert "mine==1.0" in login.frozen("a")


def test_two_recipes_keep_a_runtime_each_and_a_start_reinstalls_neither(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")

    assert login.install("a", ALL).returncode == 0
    assert login.install("b", CORE).returncode == 0
    assert login.runtime("a") != login.runtime("b")
    assert login.check("a", ALL) == login.check("b", CORE) == "current"
    installs = login.installs()

    # Starts alternate: each finds its own runtime complete, nothing installs.
    for computer, groups in (("a", ALL), ("b", CORE), ("a", ALL)):
        done = login.install(computer, groups)
        assert done.returncode == 0, done.stderr
        assert "__phase packages" not in done.stdout
    assert login.installs() == installs
    assert login.stamp(login.runtime("a")) == bootstrap.recipe_hash(ALL)
    assert login.stamp(login.runtime("b")) == bootstrap.recipe_hash(CORE)


def test_a_computer_takes_a_complete_runtime_of_its_recipe(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", ALL).returncode == 0
    installs = login.installs()

    done = login.install("b", ALL)

    assert done.returncode == 0, done.stderr
    assert "__phase packages" not in done.stdout
    assert login.record("b") == login.record("a")
    assert login.installs() == installs


def test_a_shared_runtime_is_left_alone_and_its_packages_go_along(tmp_path):
    """The computer at a new recipe moves to a runtime of its own, which takes
    what the agent installed beyond the recipe; the other keeps the shared one
    untouched."""
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", ALL).returncode == 0
    assert login.install("b", ALL).returncode == 0
    shared = login.runtime("a")
    with open(shared / "venv" / "frozen", "a") as frozen:
        frozen.write("agent-pkg==1.0\n")
    before = (shared / "venv" / "frozen").read_text()

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    assert login.runtime("b") == shared
    assert login.runtime("a") != shared
    assert login.stamp(shared) == bootstrap.recipe_hash(ALL)
    assert (shared / "venv" / "frozen").read_text() == before
    assert "agent-pkg==1.0" in (login.runtime("a") / "venv" / "frozen").read_text()
    assert "from=" not in (login.runtime("a") / ".bootstrap.layers").read_text()
    # b joins a's runtime of the new recipe, and the one they shared goes.
    assert login.install("b", CORE).returncode == 0
    assert login.runtime("b") == login.runtime("a")
    assert login.runtimes() == [login.record("a")]


@pytest.mark.parametrize("fails", ["fail", "no_venv"])
def test_an_update_that_fails_leaves_the_computer_on_what_it_had(tmp_path, fails):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    runtime = login.runtime("a")
    getattr(login, fails).touch()

    assert login.install("a", ALL).returncode != 0

    assert login.runtime("a") == runtime
    assert login.runtimes() == [runtime.name]
    assert login.check("a", CORE) == "current"
    getattr(login, fails).unlink()
    assert login.install("a", ALL).returncode == 0
    assert login.check("a", ALL) == "current"


def test_a_first_install_that_fails_leaves_nothing(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    login.fail.touch()
    assert login.install("a", ALL).returncode != 0
    assert login.runtimes() == []
    login.fail.unlink()
    assert login.install("a", ALL).returncode == 0


def test_a_repair_trusts_nothing_that_is_there(tmp_path):
    """Damage the start's check does not meet: a fresh Python, uv, ripgrep and
    packages, the owner's own along, and none of it from the kept cache."""
    login = Login(tmp_path)
    folder = login.computer("a")
    login.computer("b")
    for computer in "ab":
        assert login.install(computer, CORE).returncode == 0
    shared = login.record("b")
    login.add("a", "mine==1.0")
    cache = login.state / "cache/uv"
    cache.mkdir(parents=True, exist_ok=True)
    (cache / "damaged").touch()
    fetched = len(login.fetched.read_text().splitlines())
    (folder / bootstrap.REPAIR_REQUEST).write_text("token\n")

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    assert "Installing the shared Python 3.12 again." in done.stdout
    assert len(login.fetched.read_text().splitlines()) == fetched + 2
    assert not (cache / "damaged").exists()
    assert "mine==1.0" in login.frozen("a")
    assert login.record("a") != shared == login.record("b")
    # The second half of it, the platform's own files, is the next sync's.
    assert (folder / bootstrap.REPAIR_ASSETS).read_text() == "token\n"
    assert not (folder / bootstrap.REPAIR_REQUEST).exists()


def test_a_failed_chromium_download_is_tried_again_alone(tmp_path):
    """Else the stamp check reports current and the download is never tried again."""
    chromium = bootstrap.selected_groups(["chromium"])
    login = Login(tmp_path)
    login.computer("a")
    online = tmp_path / "online"
    python = f'[ "$1" != -m ] || [ -e {shlex.quote(str(online))} ] || exit 1\nexit 0\n'
    (tmp_path / "venv-python").write_text(_PYTHON.removesuffix("exit 0\n") + python)

    assert login.install("a", chromium).returncode == 0
    runtime, installs = login.runtime("a"), login.installs()
    assert not (runtime / bootstrap.STAMP_FILE).exists()
    assert login.check("a", chromium) == "stale"
    online.touch()
    assert login.install("a", chromium).returncode == 0
    assert login.runtime("a") == runtime and login.installs() == installs
    assert login.check("a", chromium) == "current"


def test_the_check_and_the_install_wait_for_the_lock(tmp_path):
    """A start whose runtime is not complete decides nothing while another
    install holds the lock: no record, nothing installed, nothing collected."""
    login = Login(tmp_path)
    login.computer("a")
    orphan = login.state / "runtime" / "Orphan01"
    orphan.mkdir(parents=True)

    with open(login.state / bootstrap.LOCK_FILE, "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        assert login.check("a", ALL) == "stale"
        done = login.install("a", ALL, wait=1)

    assert done.returncode == 75
    assert not (login.state / "computers" / "a" / bootstrap.RUNTIME_RECORD).exists()
    assert login.runtimes() == ["Orphan01"]


def test_what_no_computer_names_goes_but_the_top_level_runtime_stays(tmp_path):
    """One no computer names goes at the next install."""
    login = Login(tmp_path)
    login.legacy()
    login.computer("old", ran=True)
    login.computer("b")
    login.computer("new")
    assert login.install("b", CORE).returncode == 0
    (login.state / "runtime" / "Orphan01" / "venv").mkdir(parents=True)
    (login.state / "runtime" / "Orphan01" / ".bootstrap").write_text("0" * 16)
    assert login.install("new", DOCS).returncode == 0
    assert login.runtimes() == sorted({login.record("b"), login.record("new")})
    (login.state / "runtime" / "Orphan02" / "venv").mkdir(parents=True)
    (login.state / ".langalpha-removing.dead" / "venv").mkdir(parents=True)

    assert login.install("b", CORE).returncode == 0

    assert login.runtimes() == sorted({login.record("b"), login.record("new")})
    assert not (login.state / ".langalpha-removing.dead").exists()
    assert (login.state / "venv" / "bin" / "python").exists()
    assert login.stamp(login.state) == bootstrap.recipe_hash(ALL)


def test_a_computer_older_code_started_moves_off_the_top_level_runtime(tmp_path):
    """Its runtime stays for older code; the new one takes its packages, and
    uv from it rather than a download."""
    login = Login(tmp_path)
    login.legacy(packages="pandas==1.0\nagent-pkg==2.0\n")
    login.computer("old", ran=True)

    done = login.install("old", ALL)

    assert done.returncode == 0, done.stderr
    runtime = login.runtime("old")
    assert runtime.parent == login.state / "runtime"
    frozen = (runtime / "venv" / "frozen").read_text()
    assert "agent-pkg==2.0" in frozen and "pandas==1.0" not in frozen
    assert "astral-sh" not in login.fetched.read_text()
    assert (login.state / "venv" / "frozen").read_text() == "pandas==1.0\nagent-pkg==2.0\n"


def test_a_new_computer_takes_nothing_from_the_top_level_runtime(tmp_path):
    login = Login(tmp_path)
    login.legacy(packages="agent-pkg==2.0\n")
    login.computer("new")

    assert login.install("new", CORE).returncode == 0

    assert "agent-pkg" not in (login.runtime("new") / "venv" / "frozen").read_text()


def test_a_part_built_runtime_is_not_current_for_the_computer_that_names_it(tmp_path):
    login = Login(tmp_path)
    login.computer("a", record="Runtime1")
    (login.state / "runtime" / "Runtime1" / "venv" / "bin").mkdir(parents=True)

    assert login.check("a", ALL) == "stale"


def _source_env(login: Login, record: str | None, *, shell: str = "bash") -> tuple[list[str], str]:
    folder = login.computer("c1", record=record)
    (folder / "env.sh").write_text(env_file({"A": "1"}, str(login.home), "/root", "c1"))
    done = subprocess.run(
        [shell, "-c", '. "$1"; printf "%s\\n" "$VIRTUAL_ENV" "$PATH" "${__la_R-unset}"', shell, str(folder / "env.sh")],
        capture_output=True, text=True, check=True, env={"PATH": "/usr/bin:/bin"},
    )
    return done.stdout.splitlines(), done.stderr


@pytest.mark.parametrize(("record", "venv"), [(None, ".langalpha/venv"), ("Runtime1", ".langalpha/runtime/Runtime1/venv")], ids=["no record", "a record"])
def test_the_env_follows_the_record_each_time_it_is_sourced(tmp_path, record, venv):
    login = Login(tmp_path)
    (login.state / "runtime" / "Runtime1").mkdir(parents=True)

    out, err = _source_env(login, record)

    assert out[0] == f"{login.home}/{venv}"
    assert out[1].startswith(f"{login.home}/{venv}/bin:{login.home}/{venv[: -len('/venv')]}/bin:")
    assert out[2] == "unset"
    assert err == ""


@pytest.mark.parametrize("shell", ["bash", "sh"])
@pytest.mark.parametrize(
    ("record", "said"),
    [("../../elsewhere", "cannot read"), ("", "cannot read"), ("Missing1", "is gone")],
    ids=["reaching out", "empty", "naming a runtime that is gone"],
)
def test_an_env_whose_record_does_not_lead_to_a_runtime_says_so(tmp_path, record, said, shell):
    """Only no record at all means the top-level runtime: another one is never
    used in silence."""
    login = Login(tmp_path)

    out, err = _source_env(login, record, shell=shell)

    assert said in err and len(err.splitlines()) == 1
    assert not out[0].startswith(f"{login.state}/venv")
    assert f"{login.state}/bin:" not in out[1]


@pytest.mark.skipif(hasattr(__import__("os"), "geteuid") and __import__("os").geteuid() == 0, reason="root reads any file")
def test_an_env_whose_record_cannot_be_read_says_so(tmp_path):
    login = Login(tmp_path)
    folder = login.computer("c1", record="Runtime1")
    (folder / bootstrap.RUNTIME_RECORD).chmod(0)
    try:
        out, err = _source_env(login, None, shell="sh")
    finally:
        (folder / bootstrap.RUNTIME_RECORD).chmod(0o600)

    assert "cannot read" in err
    assert not out[0].startswith(f"{login.state}/venv")


def test_the_runtime_only_the_removed_computer_used_goes_and_the_others_stay(tmp_path):
    """c1's runtime goes, c2's stays named by c2, and the top-level one stays
    for older code while any computer is left; the shared stores stay."""
    home = tmp_path.resolve()
    root = _machine_with_a_computer(home)
    state = home / ".langalpha"
    for name, runtime in (("c1", "Runtime1"), ("c2", "Runtime2")):
        (state / "runtime" / runtime / "venv").mkdir(parents=True)
        (state / "computers" / name).mkdir(parents=True)
        (state / "computers" / name / "runtime").write_text(runtime + "\n")
    (state / "python").mkdir()
    # A trash a killed delete left goes too.
    (state / ".langalpha-removing.dead" / "venv").mkdir(parents=True)
    # c1's own folder goes before the uninstall runs.
    (state / "computers" / "c1" / "runtime").unlink()
    (state / "computers" / "c1").rmdir()

    files = _uninstall(home, str(root))

    assert files.runtime_kept
    assert [p.name for p in (state / "runtime").iterdir()] == ["Runtime2"]
    assert sorted(p.name for p in state.iterdir()) == [
        ".bootstrap", ".bootstrap.lock", ".install.dead", "computers", "python",
        "runtime", "tun-1", "venv",
    ]


def test_computers_on_one_runtime_stay_on_one_across_upgrades(tmp_path):
    """The first to start at a new recipe makes its runtime, and the others
    join it rather than each making one of their own."""
    login = Login(tmp_path)
    for c in "abc":
        login.computer(c)
        assert login.install(c, ALL).returncode == 0
    assert len(login.runtimes()) == 1

    for groups in (CORE, DOCS):
        for c in "abc":
            done = login.install(c, groups)
            assert done.returncode == 0, done.stderr
        assert len({login.record(c) for c in "abc"}) == 1
        assert login.runtimes() == [login.record("a")]
        assert login.stamp(login.runtime("a")) == bootstrap.recipe_hash(groups)


def test_a_join_goes_before_an_install(tmp_path):
    """A computer alone on its runtime still joins a complete one of its
    recipe, and its own goes."""
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", CORE).returncode == 0
    assert login.install("b", ALL).returncode == 0
    own = login.record("b")
    installs = len(login.installs())

    assert login.install("b", CORE).returncode == 0

    assert login.record("b") == login.record("a")
    assert own not in login.runtimes()
    # The carry only added to it.
    assert login.stamp(login.runtime("a")) == bootstrap.recipe_hash(CORE)
    assert all(line.startswith(str(login.runtime("a"))) for line in login.installs()[installs:])


def test_a_computer_with_packages_of_its_own_never_installs_into_anothers_runtime(tmp_path):
    """Two packages may write the same file, which uv does not refuse, so
    what another computer runs on is joined only with nothing to add."""
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", CORE).returncode == 0
    assert login.install("b", ALL).returncode == 0
    login.add("b", "agent-pkg==1.0")
    before = login.frozen("a")

    done = login.install("b", CORE)

    assert done.returncode == 0, done.stderr
    assert login.record("b") != login.record("a")
    assert login.frozen("a") == before
    assert "agent-pkg==1.0" in login.frozen("b")


def test_a_carry_that_will_not_go_in_together_goes_one_by_one(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", ALL).returncode == 0
    login.add("a", "agent-one==1.0", "unresolvable==2.0", "agent-two==3.0")
    runtime = login.runtime("a")

    done = login.install("a", CORE)

    # The rest went, and the one that did not holds the update.
    assert done.returncode != 0
    assert any("agent" not in line for line in login.installs())
    assert "Not installed again from the former runtime: unresolvable" in done.stderr
    assert "__why unresolvable\t" in done.stdout
    assert login.runtime("a") == runtime and "unresolvable==2.0" in login.frozen("a")


def test_an_install_takes_from_the_cache_first_and_the_index_only_when_it_misses(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    assert all(line.endswith("offline") for line in login.installs())

    login.miss.touch()
    done = login.install("a", ALL)

    assert done.returncode == 0, done.stderr
    assert not login.installs()[-1].endswith("offline")
    assert "Fetching what uv's cache does not hold" in done.stdout


def _gc(login: Login) -> None:
    subprocess.run(
        ["bash", "-c", f'{bootstrap.TRASH_SH}{bootstrap.GC_SH}la_gc "$HOME/.langalpha"'],
        env=login.env(), check=True,
    )
    deadline = time.monotonic() + 10
    while any(login.state.glob(".langalpha-removing.*")) and time.monotonic() < deadline:
        time.sleep(0.05)


def test_the_collector_keeps_the_source_of_a_carry_still_to_run(tmp_path):
    """A computer that moved off a runtime, its install cut short, still takes
    the packages from it when it resumes."""
    login = Login(tmp_path)
    runtimes = login.state / "runtime"
    for r in ("Source01", "Target01", "Stray001", "Source02"):
        (runtimes / r / "venv").mkdir(parents=True)
    login.computer("a", record="Target01")
    (runtimes / "Target01" / ".bootstrap.layers").write_text(f"from={login.state}/runtime/Source01\n")
    # A carry into a runtime nobody names holds nothing.
    (runtimes / "Stray001" / ".bootstrap.layers").write_text(f"from={login.state}/runtime/Source02\n")

    _gc(login)

    assert login.runtimes() == ["Source01", "Target01"]


def test_the_collector_leaves_entries_of_another_form(tmp_path):
    login = Login(tmp_path)
    runtimes = login.state / "runtime"
    for r in ("Unnamed1", "v2-0123456789abcdef", "short", "Has.Dot1"):
        (runtimes / r).mkdir(parents=True)
    (runtimes / "file0001").write_text("")

    _gc(login)

    assert login.runtimes() == ["Has.Dot1", "file0001", "short", "v2-0123456789abcdef"]


def test_a_new_runtime_takes_the_browsers_of_its_former_one_as_links(tmp_path):
    """Playwright's own Chromium, about 600 MB, is not downloaded again, nor
    copied where no other computer uses it."""
    chromium = bootstrap.selected_groups(["chromium"])
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", chromium).returncode == 0
    built = login.runtime("a") / "ms-playwright" / "chromium-1" / "chrome"
    built.parent.mkdir(parents=True)
    built.write_text("browser")
    (built.parent / "INSTALLATION_COMPLETE").touch()
    inode = built.stat().st_ino

    done = login.install("a", chromium | {"documents"})

    assert done.returncode == 0, done.stderr
    taken = login.runtime("a") / "ms-playwright" / "chromium-1" / "chrome"
    assert taken != built and taken.read_text() == "browser"
    assert taken.stat().st_ino == inode


def test_a_cut_short_install_still_takes_the_packages_it_owed(tmp_path):
    """A fork cut short before its carry, then a runtime of its recipe finished
    by another computer: the packages still come from where the fork came."""
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", ALL).returncode == 0
    assert login.install("b", ALL).returncode == 0
    login.add("a", "agent-pkg==1.0")
    login.fail.touch()
    assert login.install("a", CORE).returncode != 0
    login.fail.unlink()
    login.computer("c")
    assert login.install("c", CORE).returncode == 0

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    assert "agent-pkg==1.0" in login.frozen("a")
    assert "agent-pkg==1.0" not in login.frozen("c")


def test_editable_and_direct_reference_installs_go_along(tmp_path):
    login = Login(tmp_path)
    login.legacy(
        packages="-e file:///home/u/research\nlocalpkg @ file:///home/u/localpkg-1.0.whl\nagent-pkg==2.0\n"
    )
    login.computer("old", ran=True)

    done = login.install("old", ALL)

    assert done.returncode == 0, done.stderr
    frozen = login.frozen("old")
    assert "-e file:///home/u/research" in frozen
    assert "localpkg @ file:///home/u/localpkg-1.0.whl" in frozen
    assert "agent-pkg==2.0" in frozen


def test_a_package_list_that_cannot_be_read_takes_everything_along(tmp_path):
    """With no telling which packages came with the runtime, all that the new
    one lacks count as its owner's."""
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    login.add("a", "agent-pkg==1.0")
    (login.runtime("a") / ".baseline.json").write_text("{")

    done = login.install("a", ALL)

    assert done.returncode == 0, done.stderr
    assert "agent-pkg==1.0" in login.frozen("a")


@pytest.mark.parametrize("python", ["gone", "empty"])
def test_a_broken_runtime_never_holds_a_computer_back_for_a_package(tmp_path, python):
    """Its packages are read without its Python. One that cannot be installed
    again stays in a copy beside the new runtime, not in the way of a start."""
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    login.add("a", "agent-pkg==1.0", "unresolvable==2.0")
    venv = login.runtime("a") / "venv"
    (venv / "lib/python3.12/site-packages").mkdir(parents=True)
    (venv / "bin/python").unlink()
    if python == "empty":  # Which a shell runs as a command that succeeds.
        (venv / "bin/python").touch(mode=0o755)
    else:
        (venv / "bin/python").symlink_to("/nowhere")
    (login.state / "computers/a" / bootstrap.REPAIR_REQUEST).write_text("token\n")

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stdout + done.stderr
    assert login.check("a", CORE) == "current"
    assert "agent-pkg==1.0" in login.frozen("a") and "unresolvable" not in login.frozen("a")
    (kept,) = (login.state / "runtime").glob("*.unreadable.*")
    assert "unresolvable==2.0" in (kept / "venv/frozen").read_text()


def test_a_runtime_with_nothing_left_to_read_is_kept_before_a_join(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", CORE).returncode == 0
    assert login.install("b", ALL).returncode == 0
    login.add("b", "agent-pkg==1.0")
    (login.runtime("b") / "venv/bin/python").unlink()

    assert login.install("b", CORE).returncode == 0
    (kept,) = (login.state / "runtime").glob("*.unreadable.*")
    assert "agent-pkg==1.0" in (kept / "venv/frozen").read_text()


@pytest.mark.parametrize("linked", [False, True, "unreadable"])
def test_a_cache_some_venv_links_into_is_never_cleaned(tmp_path, linked):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    cached = login.state / "cache/uv/package.py"
    cached.parent.mkdir(exist_ok=True)
    cached.write_text("")
    if linked:
        site = login.state / "venv/lib/python3.12/site-packages"
        site.mkdir(parents=True)
        (site / "package.py").symlink_to(cached)
    (login.state / "computers/a" / bootstrap.REPAIR_REQUEST).write_text("token\n")

    if linked == "unreadable":
        if os.geteuid() == 0:
            pytest.skip("root reads anything")
        site.parents[1].chmod(0o300)
    try:
        assert login.install("a", CORE).returncode == 0
    finally:
        if linked:
            site.parents[1].chmod(0o755)
    assert cached.exists() is bool(linked)


@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root reads anything")
@pytest.mark.parametrize("hidden", ["computers/a", "computers/a/runtime", "computers", "runtime/Source01"])
def test_nothing_is_collected_while_a_record_cannot_be_read(tmp_path, hidden):
    login = Login(tmp_path)
    for r in ("Source01", "Target01", "Unnamed1"):
        (login.state / "runtime" / r / "venv").mkdir(parents=True)
    login.computer("a", record="Target01")
    (login.state / "runtime/Target01/.bootstrap.layers").write_text(f"from={login.state}/runtime/Source01\n")
    path = login.state / hidden
    path.chmod(0)
    try:
        _gc(login)
    finally:
        path.chmod(0o700)
    assert login.runtimes() == ["Source01", "Target01", "Unnamed1"]


@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root reads anything")
def test_a_runtime_whose_computer_cannot_be_read_is_kept(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    login.computer("b")
    assert login.install("a", CORE).returncode == 0
    login.add("a", "agent-pkg==1.0")
    runtime = login.runtime("a")
    record = login.state / "computers/a" / bootstrap.RUNTIME_RECORD
    record.chmod(0)
    try:
        assert login.install("b", ALL).returncode == 0
        assert runtime.is_dir()
        # Nor is it taken for a computer with nothing installed.
        done = login.install("a", ALL)
        assert done.returncode != 0 and "cannot be read" in done.stderr
    finally:
        record.chmod(0o600)
    assert login.runtime("a") == runtime and "agent-pkg==1.0" in login.frozen("a")


def test_an_editable_of_a_name_the_runtime_holds_does_not_replace_it(tmp_path):
    """An editable goes along only where its distribution is new to the
    runtime: one of a name it holds would replace it, at the same version too."""
    login = Login(tmp_path)
    login.legacy(packages="-e file:///home/u/mcp\n-e file:///home/u/research\n")
    login.computer("a", ran=True)

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    frozen = login.frozen("a")
    assert "-e file:///home/u/research" in frozen
    assert "-e file:///home/u/mcp" not in frozen


def _joining(login: Login, packages: str) -> None:
    """Computer c on a runtime of CORE, and computer a, started by older code
    on the top-level runtime that holds *packages*, still to join it."""
    login.computer("c")
    assert login.install("c", CORE).returncode == 0
    login.legacy(packages=packages)
    login.computer("a", ran=True)


def test_a_package_that_would_replace_one_the_runtime_holds_keeps_the_computer_back(tmp_path):
    """The carry only adds: a resolution taking out what the runtime holds,
    another build of the same version too, is refused."""
    login = Login(tmp_path)
    _joining(login, "replaces-core==1.0\nfine==1.0\n")
    before = login.frozen("c")

    done = login.install("a", CORE)

    assert done.returncode != 0
    assert login.frozen("c") == before
    assert login.runtimes() == [login.record("c")]
    assert "Not installed again from the former runtime: replaces-core" in done.stderr


def test_a_direct_reference_goes_whole_even_with_a_double_equals_in_its_url(tmp_path):
    login = Login(tmp_path)
    _joining(login, "odd @ file:///w==gone/odd-1.0-py3-none-any.whl\n")

    done = login.install("a", CORE)

    assert done.returncode != 0
    assert "odd @ file:///w\n" not in login.frozen("c") + "\n"
    assert "Not installed again from the former runtime: odd" in done.stderr


def test_a_carry_that_cannot_read_the_runtime_keeps_the_computer_where_it_was(tmp_path):
    """Nothing read is a carry not done: the join waits for the next start,
    so the collector never takes the only copy of the agent's packages."""
    login = Login(tmp_path)
    _joining(login, "agent-pkg==1.0\n")
    login.unlisted.touch()

    assert login.install("a", CORE).returncode != 0
    assert not (login.state / "computers" / "a" / bootstrap.RUNTIME_RECORD).exists()
    assert (login.state / "venv" / "frozen").read_text() == "agent-pkg==1.0\n"

    login.unlisted.unlink()
    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    assert "agent-pkg==1.0" in login.frozen("a")


def test_a_runtime_record_that_is_a_folder_fails_the_start(tmp_path):
    login = Login(tmp_path)
    (login.computer("a") / bootstrap.RUNTIME_RECORD).mkdir()

    done = login.install("a", CORE)

    assert done.returncode != 0
    assert "runtime record is a folder" in done.stderr


def test_what_a_killed_start_left_under_a_runtime_is_cleared(tmp_path):
    login = Login(tmp_path)
    login.computer("a")
    assert login.install("a", CORE).returncode == 0
    left = login.runtime("a") / ".install.carry.abc123"
    left.mkdir()

    assert login.install("a", CORE).returncode == 0

    assert not left.exists()


def test_a_login_whose_home_path_holds_a_space(tmp_path):
    """A whole install and a join's carry, every path holding a space."""
    login = Login(tmp_path / "with space")
    login.computer("a")

    done = login.install("a", CORE)

    assert done.returncode == 0, done.stderr
    assert login.check("a", CORE) == "current"
    login.legacy(packages="agent-pkg==1.0\n")
    login.computer("b", ran=True)
    done = login.install("b", CORE)
    assert done.returncode == 0, done.stderr
    assert "agent-pkg==1.0" in login.frozen("b")
