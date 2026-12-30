"""The SSH runtime's scripts on a Mac, run against shims: its exclusions, which
reach a machine whose install is already current as well as one being
installed, and the packages it takes."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers._ssh_bootstrap import recipe_hash, stamp_check_script


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")
def test_a_current_install_on_a_mac_is_still_kept_out_of_backups(tmp_path):
    """The stamp check returns before any install runs, so it applies them,
    and retries a Time Machine exclusion tmutil refused."""
    home = tmp_path / "home"
    runtime = home / bootstrap.RUNTIMES / "r1"
    (runtime / "venv/bin").mkdir(parents=True)
    (runtime / "venv/bin/python").write_text("#!/bin/sh\necho yes\n")
    (runtime / "venv/bin/python").chmod(0o755)
    (runtime / bootstrap.STAMP_FILE).write_text(recipe_hash())
    (home / bootstrap.COMPUTERS / "c1").mkdir(parents=True)
    (home / bootstrap.COMPUTERS / "c1" / bootstrap.RUNTIME_RECORD).write_text("r1\n")
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "uname").write_text("#!/bin/sh\necho Darwin\n")
    # Refuses once, as without Full Disk Access, then takes it.
    (shim / "tmutil").write_text(
        f'#!/bin/sh\n[ -e {tmp_path}/granted ] || {{ touch {tmp_path}/granted; exit 1; }}\n'
        f"echo \"$@\" >> {tmp_path}/excluded\n"
    )
    for tool in ("uname", "tmutil"):
        (shim / tool).chmod(0o755)
    base = home / bootstrap.STATE_DIR

    def check() -> str:
        return subprocess.run(
            ["bash", "-c", stamp_check_script("c1")],
            env={"PATH": f"{shim}:/usr/bin:/bin", "HOME": str(home)},
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    assert check() == "current\n"
    assert (base / ".metadata_never_index").exists()
    assert not (base / ".tm-excluded").exists()
    assert check() == "current\n"
    assert (base / ".tm-excluded").exists()
    (runtime / "venv/bin/python").unlink()
    assert check() == "stale\n"
    assert (tmp_path / "excluded").read_text() == f"addexclusion {base}\n"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")
@pytest.mark.parametrize(("system", "builds"), [("Darwin", False), ("Linux", True)])
def test_a_mac_takes_only_packages_with_a_wheel(tmp_path, system, builds):
    """The newest cryptography has none for an Intel Mac, and building it there
    needs headers and compilers most Macs lack."""
    home = tmp_path / "home"
    p = bootstrap.RuntimePaths.of(str(home / bootstrap.STATE_DIR), str(home / bootstrap.RUNTIMES / "r1"))
    (home / bootstrap.COMPUTERS / "c1").mkdir(parents=True)
    (home / bootstrap.COMPUTERS / "c1" / bootstrap.RUNTIME_RECORD).write_text("r1\n")
    shim, bin_dir = tmp_path / "shim", Path(p.bin)
    for d in (shim, bin_dir):
        d.mkdir(parents=True)
    scripts = {
        shim / "uname": f'#!/bin/sh\ncase "$1" in -m) echo x86_64 ;; *) echo {system} ;; esac\n',
        shim / "tmutil": "#!/bin/sh\nexit 0\n",
        bin_dir / "uv": f'#!/bin/sh\n[ "$1" = --version ] && echo "uv {bootstrap.UV_VERSION}"\n'
        f'[ "$1 $2" = "pip install" ] && echo "$@" >> {tmp_path}/installs\n'
        'case "$1" in python) d="$UV_PYTHON_INSTALL_DIR/cpython-3.12-test/bin/python3" ;;\n'
        '  venv) for d; do :; done; d="$d/bin/python" ;; *) exit 0 ;; esac\n'
        'mkdir -p "${d%/*}"; printf "#!/bin/sh\necho yes\n" > "$d"; chmod +x "$d"\n',
        bin_dir / "uvx": f'#!/bin/sh\necho "uvx {bootstrap.UV_VERSION}"\n',
        bin_dir / "rg": f"#!/bin/sh\necho ripgrep {bootstrap.RIPGREP_VERSION}\n",
    }
    for path, text in scripts.items():
        path.write_text(text)
        path.chmod(0o755)
    subprocess.run(
        ["bash", "-c", bootstrap.bootstrap_script(lock_wait_s=5, computer="c1")],
        env={"PATH": f"{shim}:/usr/bin:/bin", "HOME": str(home)},
        capture_output=True,
        text=True,
        check=True,
    )
    [install] = (tmp_path / "installs").read_text().splitlines()
    assert ("--no-build" not in install.split()) is builds
