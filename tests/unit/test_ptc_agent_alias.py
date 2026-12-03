"""``ptc_agent`` resolves to ``harness`` itself, and nothing shadows ``harness``.

Each check runs in a fresh interpreter, since an earlier import of either name
decides what the next one finds.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_DIR = REPO_ROOT / "src" / "harness"


def _run(script: str, cwd: Path = REPO_ROOT) -> dict:
    env = {**os.environ, "PYTHON_DOTENV_DISABLED": "1", "PYTHONPATH": str(REPO_ROOT)}
    done = subprocess.run(
        [sys.executable, "-W", "always::DeprecationWarning", "-c", script],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stderr[-4000:]
    return json.loads(done.stdout.strip().splitlines()[-1])


def test_every_module_under_the_old_name_is_the_module_under_the_new():
    result = _run(r'''
import importlib, json, pkgutil, warnings

with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    import ptc_agent
import harness

names, skipped, different, walked = [], {}, [], 0


def unreadable(name):
    skipped[name] = "package did not import"


for info in pkgutil.walk_packages(harness.__path__, "harness.", onerror=unreadable):
    if info.name.endswith(".__main__"):
        continue
    walked += 1
    try:
        new = importlib.import_module(info.name)
    except Exception as e:
        skipped[info.name] = f"{type(e).__name__}: {e}"
        continue
    old = importlib.import_module("ptc_agent" + info.name[len("harness"):])
    names.append(info.name)
    if old is not new or new.__spec__.name != info.name:
        different.append(info.name)
print(json.dumps({
    "root": ptc_agent is harness,
    "modules": len(names),
    "walked": walked,
    "different": different,
    "skipped": skipped,
    "warnings": [str(w.message) for w in caught if w.category is DeprecationWarning],
}))
''')
    assert result["root"]
    assert result["modules"] + len(result["skipped"]) == result["walked"]
    assert len(result["skipped"]) <= 3 and not result["different"], result
    assert result["warnings"] == ["ptc_agent is renamed harness; import harness"]
    # Modules that need an optional extra or a platform library may not
    # import here at all; under neither name, so no second identity either.
    assert all("ptc_agent" not in error for error in result["skipped"].values()), result["skipped"]


def test_the_old_name_imported_first_still_gives_one_module():
    result = _run(r'''
import json, sys

import ptc_agent.core.paths as old
import harness.core.paths as new
from ptc_agent import AgentBuilder
import harness

print(json.dumps({
    "same": old is new,
    "one_entry": sys.modules["ptc_agent.core.paths"] is sys.modules["harness.core.paths"],
    "spec": new.__spec__.name,
    "class": AgentBuilder is harness.AgentBuilder,
    "class_module": AgentBuilder.__module__,
}))
''')
    assert result == {
        "same": True,
        "one_entry": True,
        "spec": "harness.core.paths",
        "class": True,
        "class_module": "harness.agent.agent",
    }


def test_a_patch_through_the_old_name_is_seen_through_the_new():
    result = _run(r'''
import json
from unittest import mock

import harness.agent.parts as parts

marker = ("marker",)
with mock.patch("ptc_agent.agent.parts._installed", marker):
    seen = parts.installed() is marker
print(json.dumps({"seen": seen, "restored": parts.installed() is not marker}))
''')
    assert result == {"seen": True, "restored": True}


def test_a_pickle_naming_the_old_module_loads_the_new_class():
    result = _run(r'''
import json, pickle

from harness.config.core import ResourceTier

tier = ResourceTier(cpu=2, memory=4, disk=10)
payload = pickle.dumps(tier, protocol=0)
assert b"harness.config.core" in payload
old = payload.replace(b"harness.config.core", b"ptc_agent.config.core")
loaded = pickle.loads(old)
print(json.dumps({"type": type(loaded) is ResourceTier, "equal": loaded == tier}))
''')
    assert result == {"type": True, "equal": True}


def test_nothing_shadows_the_package():
    script = r'''
import json
import harness
print(json.dumps({"file": harness.__file__}))
'''
    expected = str(PACKAGE_DIR / "__init__.py")
    for cwd in (REPO_ROOT, REPO_ROOT / "scripts" / "drive_mount"):
        assert _run(script, cwd)["file"] == expected, cwd
    import harness

    assert harness.__file__ == expected


def test_a_name_the_new_package_lacks_is_missing_under_the_old():
    result = _run(r'''
import importlib.util, json

import ptc_agent

try:
    import ptc_agent.nope
    raised = None
except ModuleNotFoundError as e:
    raised = e.name
print(json.dumps({"spec": importlib.util.find_spec("ptc_agent.nope") is None, "raised": raised}))
''')
    assert result == {"spec": True, "raised": "ptc_agent.nope"}


def test_a_module_runs_with_dash_m_under_the_old_name():
    folder = PACKAGE_DIR / "core" / "sandbox"
    args = {
        "pattern": "glob_runtime.py",
        "search_path": str(folder),
        "excluded_dirs": [],
        "history_children": {},
        "mounts": [],
        "denied": [],
    }
    env = {**os.environ, "PYTHON_DOTENV_DISABLED": "1", "PYTHONPATH": str(REPO_ROOT)}
    done = subprocess.run(
        [sys.executable, "-m", "ptc_agent.core.sandbox.glob_runtime", json.dumps(args)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stderr[-4000:]
    assert done.stdout.splitlines()[-1] == str(folder / "glob_runtime.py")
