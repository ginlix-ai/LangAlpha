"""Which runs keep the developer's environment (``_selects_live_tiers`` in
``tests/conftest.py``): any run that may reach the integration, regression or
Yahoo tiers, read from the marker expression pytest applies and the paths
given. A unit run is scrubbed to what CI has; a live run is not, since its
tests read their keys from ``.env``."""

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from tests.conftest import _selects_live_tiers

REPO = Path(__file__).resolve().parents[2]
DEFAULT = "not integration and not slow and not regression"


@pytest.mark.parametrize(
    ("markexpr", "paths"),
    [
        (DEFAULT, []),
        (DEFAULT, ["tests/unit/"]),
        ("not (integration or regression)", ["tests/unit/llms"]),
        ('not pack(name="finance") and not integration and not regression', []),
    ],
)
def test_a_unit_run_is_scrubbed(markexpr, paths):
    assert _selects_live_tiers(markexpr, paths, REPO) is False


@pytest.mark.parametrize(
    ("markexpr", "paths"),
    [
        ("integration", []),
        ("integration and not yahoo", []),
        ("provider_daytona", []),
        ("not slow", ["tests"]),
        ("", []),
        ("not (not integration)", []),
        ("yahoo", ["tests/integration/"]),
        (DEFAULT, ["tests/regression"]),
        (DEFAULT, ["tests/integration/sandbox/test_x.py::test_y"]),
        ('pack(name="finance") or macos_scripts', []),
        ("not (", []),
    ],
)
def test_a_run_that_may_reach_a_live_tier_keeps_the_environment(markexpr, paths):
    assert _selects_live_tiers(markexpr, paths, REPO) is True


def test_a_relative_path_from_a_subfolder_is_resolved():
    assert _selects_live_tiers(DEFAULT, ["sandbox"], REPO / "tests" / "integration") is True


_REPORT = """
import os, pytest

def pytest_configure(config):
    print("LIVE=" + os.environ["LANGALPHA_TEST_LIVE"])
    pytest.exit("reported", 0)
"""


@pytest.mark.parametrize(
    ("args", "live"),
    [
        ([], "0"),
        (["-qm", "integration", "tests/unit/"], "1"),
        (["-o", "addopts=", "tests/unit/"], "1"),
        (["@{argfile}"], "1"),
        (["-c", "{ini}", "tests/unit/"], "1"),
    ],
)
def test_pytest_s_own_parse_of_the_command_line_decides(tmp_path, args, live):
    """Clustered flags, ``-o``, argument files and another config file, end to
    end: the conftest reads what pytest parsed, not the raw arguments."""
    (tmp_path / "report_live.py").write_text(textwrap.dedent(_REPORT))
    (tmp_path / "live.args").write_text("-m\nintegration\ntests/unit/\n")
    (tmp_path / "other.ini").write_text(f"[pytest]\nrootdir = {REPO}\n")
    args = [a.format(argfile=tmp_path / "live.args", ini=tmp_path / "other.ini") for a in args]
    env = {k: v for k, v in os.environ.items() if k not in ("LANGALPHA_TEST_LIVE", "PYTEST_ADDOPTS") and not k.startswith("PYTEST_XDIST")}
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(tmp_path), env.get("PYTHONPATH")]))
    out = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "report_live", "-p", "no:cacheprovider", *args],
        cwd=REPO, env=env, capture_output=True, text=True, timeout=120,
    )
    assert f"LIVE={live}" in out.stdout, out.stdout + out.stderr
