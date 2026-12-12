"""The computer's ``langalpha`` shim, run by ``/bin/sh`` where no ``node`` is
on the PATH, as on a Mac whose Homebrew is off an SSH login's PATH: it names
the Node lines the bundle's own guard takes, so a Node 23 reads as too old."""

import re
import subprocess
from pathlib import Path

_CLI = Path(__file__).resolve().parents[4] / "cli"
SHIM = _CLI / "sandbox" / "shim"
GUARD = _CLI / "scripts" / "node-guard.js"


def _guard_floors() -> str:
    found = re.search(
        r'"langalpha needs (Node\.js [^(]+?) \(this is', GUARD.read_text()
    )
    assert found is not None, "node-guard.js no longer says which Node it needs"
    return found[1]


def test_no_node_names_the_lines_the_guard_takes(tmp_path):
    done = subprocess.run(
        ["/bin/sh", str(SHIM), "--help"],
        env={"PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
    )

    assert done.returncode == 127
    assert done.stdout == ""
    assert _guard_floors() in done.stderr
    assert done.stderr.startswith("shim: ")
