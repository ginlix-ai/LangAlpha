"""Gate test: each sandbox SDK's imports stay inside the modules allowed them.

Uses AST analysis to scan all .py files under src/, so SDK coupling cannot
leak back into the rest of the codebase.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ALLOWED_DAYTONA_IMPORTS = {
    "src/harness/core/sandbox/providers/daytona.py",
    "src/harness/core/sandbox/providers/_daytona_errors.py",
    "src/harness/core/sandbox/providers/_daytona_exec.py",
    "src/harness/core/sandbox/providers/_daytona_stream.py",
    "src/harness/core/sandbox/providers/daytona_runtime.py",
    "src/harness/core/sandbox/providers/daytona_secrets.py",
    "src/harness/core/sandbox/providers/_daytona_v2_client.py",
    "src/harness/core/sandbox/providers/_daytona_v2_exec.py",
    "src/harness/core/sandbox/providers/daytona_v2.py",
    "src/harness/core/sandbox/providers/daytona_v2_runtime.py",
    "src/harness/core/sandbox/providers/daytona_v2_secrets.py",
}

ALLOWED_E2B_IMPORTS = {
    "src/harness/core/sandbox/providers/e2b.py",
    "src/harness/core/sandbox/providers/_e2b_stream.py",
    "src/harness/core/sandbox/providers/e2b_runtime.py",
    "src/harness/core/sandbox/providers/e2b_secrets.py",
}

ALLOWED_ASYNCSSH_IMPORTS = {
    "src/harness/core/sandbox/providers/ssh.py",
    "src/harness/core/sandbox/providers/ssh_runtime.py",
    "src/harness/core/sandbox/providers/_ssh_transport.py",
    "src/harness/core/sandbox/providers/_ssh_connect.py",
    "src/harness/core/sandbox/providers/_ssh_connect_errors.py",
    "src/harness/core/sandbox/providers/_ssh_algorithms.py",
    # The tunnel gateway is an SSH server of its own, run beside the backend.
    "src/server/ssh_gateway/server.py",
    "src/server/ssh_gateway/uplink.py",
    "src/server/ssh_gateway/admission.py",
    "src/server/ssh_gateway/algorithms.py",
    "src/server/ssh_gateway/relay.py",
    "src/server/ssh_gateway/endings.py",
    "src/server/ssh_gateway/control.py",
    "src/server/ssh_gateway/login.py",
    "src/server/ssh_gateway/websocket.py",
    # A helper's report is signed by its tunnel's key, which the gateway logs in.
    "src/server/services/ssh_tunnel_report.py",
}

SDKS = [
    ("daytona", ALLOWED_DAYTONA_IMPORTS),
    ("e2b", ALLOWED_E2B_IMPORTS),
    ("asyncssh", ALLOWED_ASYNCSSH_IMPORTS),
]

SRC_ROOT = Path(__file__).resolve().parents[4] / "src"


def _imports(filepath: Path, module: str) -> bool:
    """Whether *filepath* imports *module* or anything under it (AST-based)."""
    try:
        source = filepath.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(filepath))
    except (SyntaxError, UnicodeDecodeError):
        return False

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [node.module or ""]
        else:
            continue
        if any(name == module or name.startswith(f"{module}.") for name in names):
            return True
    return False


@pytest.mark.parametrize(("module", "allowed"), SDKS)
def test_no_sdk_import_leaks(module: str, allowed: set[str]) -> None:
    assert SRC_ROOT.is_dir(), f"src root not found: {SRC_ROOT}"

    violations = sorted(
        rel
        for py_file in SRC_ROOT.rglob("*.py")
        if "__pycache__" not in py_file.parts
        and (rel := str(py_file.relative_to(SRC_ROOT.parent))) not in allowed
        and _imports(py_file, module)
    )

    assert violations == [], f"{module} imported outside allowed modules"


@pytest.mark.parametrize(("module", "allowed"), SDKS)
def test_allowed_files_import_their_sdk(module: str, allowed: set[str]) -> None:
    """A file that is gone or no longer imports the SDK leaves the list."""
    for path in allowed:
        assert _imports(SRC_ROOT.parent / path, module), f"{path} does not import {module}"
