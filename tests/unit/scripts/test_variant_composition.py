"""The composition dump: every section, the same bytes on every run, and a
diff that names what an older dump lacks."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = "scripts/variant/composition.py"
SECTIONS = {"packs", "builtin_parts", "routes", "server_parts", "hook_executors", "agent_parts"}


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    # A fresh interpreter in the suite's environment, so the dump is of what
    # a process of this configuration boots, not of this session's setup.
    return subprocess.run(
        [sys.executable, SCRIPT, *args], cwd=ROOT, capture_output=True, text=True, timeout=600
    )


def test_the_dump_is_stable_and_a_diff_names_an_added_route(tmp_path):
    first = tmp_path / "first.json"
    run = _run("--out", str(first))
    assert run.returncode == 0, run.stderr[-3000:]
    dump = json.loads(first.read_text())
    assert set(dump) == SECTIONS
    assert dump["routes"] and dump["builtin_parts"] and dump["hook_executors"]
    assert set(dump["builtin_parts"]) <= set(dump["server_parts"])
    assert "runtime" in dump["agent_parts"]

    # An older dump that lacks one route: the diff names it as added, and the
    # second run writes the same bytes as the first.
    route = sorted(dump["routes"])[0]
    old = dict(dump, routes={k: v for k, v in dump["routes"].items() if k != route})
    older = tmp_path / "older.json"
    older.write_text(json.dumps(old))
    second = tmp_path / "second.json"
    run = _run("--out", str(second), "--diff", str(older))
    assert run.returncode == 1, run.stderr[-3000:]
    assert run.stdout.splitlines() == ["[routes]", f"  added {route}: {json.dumps(dump['routes'][route])}"]
    assert second.read_bytes() == first.read_bytes()
