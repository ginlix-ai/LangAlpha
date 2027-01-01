"""``--shard`` (tests/shards.py) must never leave a test file out of every part."""

import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from tests import shards


def _runs(shard: shards._Shard, path: Path) -> bool:
    return shard.pytest_ignore_collect(path) is not True


@pytest.mark.parametrize("parts", [1, 3, 4])
def test_each_test_file_is_in_exactly_one_part(parts):
    every = [shards._Shard(part, parts) for part in range(1, parts + 1)]
    for suite in ("unit", "integration"):
        files = list((shards.TESTS / suite).rglob("test_*.py"))
        assert files
        assert [f for f in files if sum(_runs(s, f) for s in every) != 1] == []
        assert all(any(_runs(s, f) for f in files) for s in every)


def test_a_file_no_part_was_given_runs_in_all_of_them():
    stray = shards.TESTS / "unit" / "late_test.py"
    assert all(_runs(shards._Shard(part, 3), stray) for part in (1, 2, 3))


def test_the_workers_of_a_real_run_leave_the_other_part_out(tmp_path):
    # A run that ignored the option would pass, with the whole suite in every part.
    folder = shards.TESTS / "unit" / "deploy"
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTEST_")}
    command = [sys.executable, "-m", "pytest", folder, "-n", "2", "-q", "-p", "no:cacheprovider"]

    def files_run(part: int) -> set[str]:
        results = tmp_path / f"{part}.xml"
        done = subprocess.run(
            [*command, f"--shard={part}/2", f"--junitxml={results}"],
            cwd=shards.TESTS.parent, env=env, capture_output=True, text=True, timeout=120,
        )
        assert done.returncode in (pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED), done.stdout[-2000:] + done.stderr[-2000:]
        cases = ET.parse(results).iter("testcase")
        return {name for case in cases for name in case.get("classname").split(".") if name.startswith("test_")}

    with ThreadPoolExecutor() as pool:
        ran = [name for part in pool.map(files_run, (1, 2)) for name in part]
    assert sorted(ran) == sorted(f.stem for f in folder.glob("test_*.py"))


@pytest.mark.parametrize("value", ["0/3", "4/3", "1", "1/", "/3", "a/b", "1/0", "-1/3"])
def test_a_part_that_does_not_exist_is_refused(value):
    with pytest.raises(pytest.UsageError):
        shards.parse(value)
