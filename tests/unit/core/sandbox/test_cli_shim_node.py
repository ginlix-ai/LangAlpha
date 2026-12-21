"""The computer's ``langalpha`` shim, run by ``/bin/sh`` where no ``node`` is
on the PATH, as on a Mac whose Homebrew is off an SSH login's PATH: it names
the Node lines the bundle's own guard takes, including the version floor."""

import json
import re
import runpy
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_CLI = Path(__file__).resolve().parents[4] / "cli"
SHIM = _CLI / "sandbox" / "shim"
GUARD = _CLI / "scripts" / "node-guard.js"


def _guard_floors() -> str:
    found = re.search(
        r'" needs (Node\.js [^(]+?) \(this is', GUARD.read_text()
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


def test_a_standalone_harness_needs_no_cli_but_a_bundle_needs_its_identity(tmp_path):
    module = tmp_path / "src/config/cli.py"
    module.parent.mkdir(parents=True)
    shutil.copyfile(_CLI.parent / "src/config/cli.py", module)
    standalone = runpy.run_path(str(module))
    assert standalone["CLI_NAMES"] == ("langalpha", "la")
    bundle = tmp_path / "cli/dist/la.mjs"
    bundle.parent.mkdir(parents=True)
    bundle.touch()
    with pytest.raises(FileNotFoundError):
        runpy.run_path(str(module))


def test_stock_commands_still_identify_recorded_runs_after_a_switch(tmp_path):
    from langchain_core.messages import AIMessage

    module = tmp_path / "src/config/cli.py"
    module.parent.mkdir(parents=True)
    shutil.copyfile(_CLI.parent / "src/config/cli.py", module)
    manifest = tmp_path / "cli/sandbox/identity.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({"command": "quillbox", "aliases": ["qbx"], "namespace": "quillbox"}))

    configured = runpy.run_path(str(module))
    assert configured["CLI_NAMES"] == ("quillbox", "qbx")
    recorded = configured["cli_program"]
    for name in ("quillbox", "qbx", "langalpha", "la"):
        assert recorded("Bash", {"command": f"{name} threads list"}) == name
    for other in ("lab", "qbx-extra", "myquillbox"):
        assert recorded("Bash", {"command": f"{other} threads list"}) is None
    reply = AIMessage(content="", tool_calls=[
        {"id": "a", "name": "Bash", "args": {"command": "qbx message targets"}},
        {"id": "b", "name": "ExecuteCode", "args": {"code": "os.system('quillbox threads list')"}},
        {"id": "c", "name": "Bash", "args": {"command": "qbx-extra message targets"}},
    ])
    configured["stamp_cli_calls"](reply)
    assert reply.response_metadata["cli_program_by_call"] == {"a": "qbx", "b": "quillbox"}


def test_installer_checks_the_bundle_against_the_active_identity(tmp_path):
    from src.config.cli import check_cli_bundle

    bundle = tmp_path / "la.mjs"
    manifest = json.loads((_CLI / "sandbox/identity.json").read_text())

    def write(**changes):
        bundle.write_text("#!/usr/bin/env node\n// cli-identity " + json.dumps({**manifest, **changes}) + "\n")

    write()
    check_cli_bundle(bundle)
    for change in ({"namespace": "quillbox"}, {"aliases": []}, {"command": "quillbox"}):
        write(**change)
        with pytest.raises(ValueError, match="mismatched CLI identity"):
            check_cli_bundle(bundle)
    for header in ("", "// cli-identity {", "// cli-identity {}", "// cli-identity null"):
        bundle.write_text("#!/usr/bin/env node\n" + header)
        with pytest.raises(ValueError, match="Rebuild the CLI"):
            check_cli_bundle(bundle)


def test_backend_can_import_cli_identity_before_the_sandbox():
    subprocess.run(
        [sys.executable, "-c", "from src.config.cli import CLI_NAMES"],
        cwd=_CLI.parent,
        check=True,
    )
