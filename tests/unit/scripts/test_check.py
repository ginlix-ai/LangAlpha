"""``make check`` (scripts/check), run for real on a small repository: which
tests a change picks, what a failure is called, and that suites take turns."""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from scripts.check import testmap, values
from scripts.check import turn as lock
from scripts.check.turn import Turn

ROOT = Path(__file__).resolve().parents[3]

# rerunfailures opens a socket, which an agent's sandbox may forbid (tests/conftest.py).
PYPROJECT = "[tool.pytest.ini_options]\npythonpath = ['.', 'src']\naddopts = '-p no:rerunfailures'\n"
FILES = {
    "pyproject.toml": PYPROJECT,
    "uv.lock": "",
    ".gitignore": ".check/\n__pycache__/\n.pytest_cache/\n",
    "src/__init__.py": "",
    "src/limits.py": "MOST = 5\n\ndef double(n):\n    return n * 2\n",
    "src/service.py": "from src.limits import MOST\n\ndef allowed(n):\n    return n <= MOST\n",
    "src/greeting.py": (
        "from pathlib import Path\n\ndef greet(name):\n"
        "    return Path(__file__).with_name('greeting.txt').read_text().format(name=name)\n"
    ),
    "src/greeting.txt": "Hello {name}",
    "src/table.json": '{"a": 1}',
    "src/table.py": "import json\nfrom pathlib import Path\n\nTABLE = json.loads(Path(__file__).with_name('table.json').read_text())\n",
    "src/lookup.py": "from src.table import TABLE\n\ndef look(key):\n    return TABLE[key]\n",
    # A constant made from another file's, a name one package hands on, and text a
    # decorator reads.
    "src/twice.py": "from src.limits import MOST\n\nTWICE = MOST * 2\n",
    "src/far.py": "from src.twice import TWICE\n\ndef far():\n    return TWICE > 1\n",
    "src/other.py": "def triple(n):\n    return n * 3\n",
    "src/handed/__init__.py": "from src.limits import double as grow\n",
    "src/uses.py": "from src.handed import grow\n\ndef use():\n    return grow(2) > 1\n",
    "src/tools.py": "def tool(fn):\n    fn.description = fn.__doc__\n    return fn\n",
    "src/search.py": "from src.tools import tool\n\n@tool\ndef search():\n    'Find it.'\n    return 1\n",
    "src/job.sh": "echo done\n",
    "notes.md": "Nothing reads this.\n",
    "tests/__init__.py": "",
    "tests/unit/__init__.py": "",
    "tests/unit/test_double.py": "from src.limits import double\n\ndef test_double():\n    assert double(2) == 4\n",
    "tests/unit/test_service.py": "from src.service import allowed\n\ndef test_allowed():\n    assert allowed(5)\n",
    "tests/unit/test_greeting.py": "from src.greeting import greet\n\ndef test_greet():\n    assert greet('Ann').startswith('Hello')\n",
    "tests/unit/test_lookup.py": "from src.lookup import look\n\ndef test_look():\n    assert look('a')\n",
    "tests/unit/test_far.py": "from src.far import far\n\ndef test_far():\n    assert far()\n",
    "tests/unit/test_uses.py": "from src.uses import use\n\ndef test_use():\n    assert use()\n",
    "tests/unit/test_search.py": "from src.search import search\n\ndef test_description():\n    assert search.description\n",
    "tests/unit/sub/test_sub.py": "def test_sub():\n    pass\n",
    "tests/unit/test_job.py": (
        "import subprocess\nfrom pathlib import Path\n\ndef test_job():\n"
        "    job = Path(__file__).parents[2] / 'src/job.sh'\n"
        "    assert subprocess.run(['sh', str(job)], capture_output=True, text=True).stdout == 'done\\n'\n"
    ),
    "tests/unit/test_layout.py": (
        "from pathlib import Path\n\ndef test_every_script_is_named_job():\n"
        "    assert [p.name for p in (Path(__file__).parents[2] / 'src').glob('*.sh')] == ['job.sh']\n"
    ),
}
EVERY = {
    "test_double", "test_look", "test_allowed", "test_greet", "test_job", "test_every_script_is_named_job",
    "test_far", "test_use", "test_description", "test_sub",
}


def without(*prefixes: str) -> dict[str, str]:
    """The environment less some of it: a git hook, for one, names its own repository there."""
    return {k: v for k, v in os.environ.items() if not k.startswith(prefixes)}


class Repo:
    def __init__(self, root: Path) -> None:
        self.root = root

    def make(self) -> None:
        for name, text in FILES.items():
            self.write(name, text)
        shutil.copytree(ROOT / "scripts/check", self.root / "scripts/check", ignore=shutil.ignore_patterns("__pycache__"))
        self.git("init", "-q")
        self.git("add", "-A")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "start")

    def git(self, *args: str) -> None:
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True, env=without("GIT_"))

    def write(self, name: str, text: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def check(self, *args: str, limit: float = 120, **env: str) -> subprocess.CompletedProcess:
        clean = without("GIT_", "PYTEST_", "COV", "TESTMON", "CHECK_", "LANGALPHA_TEST")
        return subprocess.run(
            [sys.executable, "-m", "scripts.check", *args], cwd=self.root, capture_output=True, text=True, timeout=limit,
            env={**clean, "CHECK_WORKERS": "0", "CHECK_LOCK": str(self.root.parent / "lock"),
                 "XDG_CACHE_HOME": str(self.root.parent / "cache"), **env},
        )

    def ran(self) -> set[str]:
        """The tests the last check ran, by name."""
        listed = (self.root / ".check/backend-tests.txt").read_text()
        return {line.split("::")[-1] for line in listed.split()}


def copied(root: Path, to: Path) -> Repo:
    # Not pytest's compiled tests, which name the folder they were compiled in.
    shutil.copytree(root, to, ignore=shutil.ignore_patterns("__pycache__"))
    return Repo(to)


@pytest.fixture(scope="module")
def checked(tmp_path_factory) -> Path:
    """A repository after its first check, which runs every test. On two
    processes, as the real one runs on several."""
    made = Repo(tmp_path_factory.mktemp("check") / "repo")
    made.make()
    first = made.check(CHECK_WORKERS="2")
    assert first.returncode == 0, first.stdout + first.stderr
    assert "every test (there is no test map yet)" in first.stdout
    assert "saves its map only when it finishes" in first.stdout
    assert made.ran() == EVERY
    return made.root


@pytest.fixture
def repo(checked: Path, tmp_path: Path) -> Repo:
    return copied(checked, tmp_path / "repo")


@pytest.mark.parametrize(
    ("change", "text", "picked"),
    [
        (None, "", set()),
        # testmon's own: a function a test ran.
        ("src/limits.py", "MOST = 5\n\ndef double(n):\n    return n + n\n", {"test_double", "test_use"}),
        # A constant runs at import, so no test ran it; the files that hold it did.
        ("src/limits.py", "MOST = 6\n\ndef double(n):\n    return n * 2\n", {"test_double", "test_use", "test_allowed", "test_far"}),
        ("src/handed/__init__.py", "from src.other import triple as grow\n", {"test_use"}),
        ("src/search.py", FILES["src/search.py"].replace("Find it", "Look for it"), {"test_description"}),
        ("tests/unit/sub/conftest.py", "import pytest\n\n@pytest.fixture(autouse=True)\ndef ready():\n    pass\n", {"test_sub"}),
        ("src/greeting.txt", "Hello there {name}", {"test_greet"}),
        # Read once, when a module the test never ran was imported.
        ("src/table.json", '{"a": 2}', {"test_look"}),
        ("src/job.sh", "echo done # still\n", {"test_job"}),
        ("src/notes.txt", "a new file in a folder a test lists\n", {"test_every_script_is_named_job"}),
        ("notes.md", "Still nothing.\n", set()),
        ("pyproject.toml", PYPROJECT + "\n", EVERY),
    ],
    ids=["nothing", "function", "constant", "re-export", "decorated-text", "new-conftest", "template", "data-at-import", "script", "new-file", "unread", "settings"],
)
def test_a_change_picks_the_tests_that_depend_on_it(repo: Repo, change, text, picked):
    if change:
        repo.write(change, text)
    done = repo.check()
    assert done.returncode == 0, done.stdout + done.stderr
    assert repo.ran() == picked
    if change == "src/job.sh":
        assert "the tests this change can affect (about 1), progress" in done.stdout
    if change is None:
        assert "nothing this change can affect" in done.stdout
    if change == "notes.md":
        assert "no unit test runs or reads 1 of the changed files: notes.md" in done.stdout
    # What passed is not run again until something else changes.
    assert repo.check().returncode == 0
    assert repo.ran() == set()


def test_a_file_that_does_not_load_fails_every_check_until_it_does(repo: Repo):
    """Its tests are not collected, and testmon forgets the ones it knew."""
    repo.write("src/limits.py", "import missing_module\n" + FILES["src/limits.py"])
    for _ in range(2):
        done = repo.check(CHECK_WORKERS="2")
        assert done.returncode == 1, done.stdout
        assert "tests/unit/test_double.py" in done.stdout and "missing_module" in done.stdout
    # Nor does a first run that could not load them make a map for another worktree.
    shutil.rmtree(repo.root / ".check")
    assert repo.check(CHECK_WORKERS="2").returncode == 1
    other = Repo(repo.root.parent / "other")
    repo.git("worktree", "add", "-q", str(other.root), "-b", "other")
    other.write("src/limits.py", (repo.root / "src/limits.py").read_text())
    assert other.check(CHECK_WORKERS="2").returncode == 1
    repo.write("src/limits.py", FILES["src/limits.py"])
    assert repo.check().returncode == 0


def test_a_worker_that_dies_leaves_no_map_that_passes(repo: Repo):
    repo.write("tests/unit/test_dies.py", "import os\n\ndef test_dies():\n    os._exit(3)\n")
    for _ in range(2):
        assert repo.check(CHECK_WORKERS="2").returncode == 1
    shutil.rmtree(repo.root / ".check")
    for _ in range(2):
        assert repo.check(CHECK_WORKERS="2").returncode == 1
    repo.write("tests/unit/test_dies.py", "def test_dies():\n    pass\n")
    assert repo.check(CHECK_WORKERS="2").returncode == 0


def test_a_module_only_constants_come_from_is_loaded_too(repo: Repo):
    """No test ran it, so none is picked for something new in it."""
    repo.write("src/lookup.py", FILES["src/lookup.py"])
    repo.write("src/table.py", FILES["src/table.py"] + "BAD = 1 / 0\n")
    done = repo.check()
    assert done.returncode == 1
    assert "ZeroDivisionError" in done.stdout


SHARED = {
    # Read or run once, by whichever test came first, for every test that shares it.
    "tests/unit/test_cached.py": (
        "from functools import cache\nfrom pathlib import Path\n\n@cache\ndef words():\n    return len(Path('src/greeting.txt').read_text())\n\n"
        "def test_first():\n    words()\n\ndef test_second():\n    assert words() < 20\n"
    ),
    "tests/unit/wide/conftest.py": (
        "import pytest\nfrom pathlib import Path\nfrom src.other import triple\nfrom src.service import allowed\n\n"
        "@pytest.fixture(scope='session')\ndef wide():\n    return len(Path('notes.md').read_text()), triple(2), allowed(5)\n"
    ),
    "tests/unit/wide/test_one.py": "def test_one(wide):\n    pass\n",
    "tests/unit/wide/test_two.py": "def test_two(wide):\n    assert wide[0] < 50 and wide[1] == 6 and wide[2]\n",
    "src/within.py": (
        "from functools import cache\n\n@cache\ndef within():\n    from src.greeting import greet\n    return greet('Al')\n"
    ),
    "tests/unit/test_within.py": "from src.within import within\n\ndef test_warm():\n    within()\n\ndef test_within():\n    assert len(within()) < 20\n",
    "src/preset.py": "from src.limits import MOST\n\ndef preset(n=MOST):\n    return n\n",
    "tests/unit/test_preset.py": "import inspect\nfrom src.preset import preset\n\ndef test_preset():\n    assert inspect.signature(preset).parameters['n'].default == 5\n",
    "tests/unit/data.py": "from pathlib import Path\n\nDATA = Path('src/greeting.txt').read_text()\n",
    "tests/unit/test_data.py": "from tests.unit.data import DATA\n\ndef test_data():\n    assert len(DATA) < 20\n",
    "src/maybe.py": "try:\n    from src.extra import MORE\nexcept ImportError:\n    MORE = 1\n\ndef more():\n    return MORE\n",
    "tests/unit/test_maybe.py": "from src.maybe import more\n\ndef test_maybe():\n    assert more() == 1\n",
    "tests/unit/test_search_text.py": (
        "import subprocess\n\ndef test_no_bad_word():\n    assert subprocess.run(['git', 'grep', '-l', 'BAD' + 'WORD', '--', '*.md'], capture_output=True).returncode == 1\n"
    ),
    "src/kept.py": "from functools import lru_cache\nfrom src.other import triple\n\n@lru_cache\ndef kept():\n    return triple(1)\n",
    "tests/unit/test_kept.py": "from src.kept import kept\n\ndef test_warm():\n    kept()\n\ndef test_kept():\n    assert kept() == 3\n",
    "tests/unit/test_guard.py": (
        "import subprocess\n\ndef test_guard():\n    assert 'bad.py' not in subprocess.run(['git', 'ls-files'], capture_output=True, text=True).stdout\n"
    ),
    "tests/unit/test_optional.py": (
        "def test_optional():\n    try:\n        assert open('src/extra.txt').read() == 'fine'\n    except FileNotFoundError:\n        pass\n"
    ),
    "tests/unit/test_signature.py": "import inspect\nfrom src.search import search\n\ndef test_signature():\n    assert not inspect.signature(search).parameters\n",
    # A package installed from its own folder, as those in libs/ are.
    "libs/market-kit/market_kit/fresh.py": "LIVE = 5\n",
    "src/live.py": "from market_kit.fresh import LIVE\n\ndef live():\n    return LIVE\n",
    "tests/unit/test_live.py": "import sys\nsys.path.insert(0, 'libs/market-kit')\nfrom src.live import live\n\ndef test_live():\n    assert live() == 5\n",
    "src/builds.py": "def build():\n    return 1\n",
    "src/made.py": "from src.builds import build\n\ndef made(n=build()):\n    return n\n",
    "tests/unit/test_made.py": "from src.made import made\n\ndef test_made():\n    assert made() == 1\n",
    # Read as the first test imports the module, for the second too.
    # An app that collects its routes through a function, once, as the server's does.
    "src/server/app/hub.py": (
        "class Router:\n    def __init__(self):\n        self.routes = []\n\n    def get(self, path):\n        self.routes.append(path)\n        return lambda fn: fn\n\n"
        "def routers():\n    from src.server.app import more, things\n    return [things.router]\n"
    ),
    "src/server/app/things.py": "from src.server.app.hub import Router\n\nrouter = Router()\n\n@router.get('/a')\ndef a():\n    return 1\n",
    "src/server/app/more.py": "from src.server.app.things import router\n\n@router.get('/b')\ndef b():\n    return 1\n",
    "src/server/app/setup.py": "from src.server.app.hub import routers\n\napp = [path for router in routers() for path in router.routes]\n",
    "tests/unit/test_app.py": (
        "def test_starts():\n    import src.server.app.setup\n\ndef test_routes():\n    from src.server.app.setup import app\n    assert sorted(app) == ['/a', '/b']\n"
    ),
    "tests/unit/test_things.py": (
        "import importlib\nfrom src.server.app.things import router\n\ndef test_things():\n"
        "    importlib.import_module('src.server.app.more')\n    assert len(router.routes) < 3\n"
    ),
    # Read and kept by the root conftest, before pytest configures its plugins.
    "early.txt": "one",
    "src/early.py": "from functools import cache\nfrom pathlib import Path\n\n@cache\ndef early():\n    return Path('early.txt').read_text()\n",
    "tests/conftest.py": "from src.early import early\n\nearly()\n",
    "tests/unit/test_early.py": "from src.early import early\n\ndef test_early():\n    assert early() == 'one'\n",
    # A fixture for the session, set up inside one for a file.
    "src/base.py": "def base():\n    return 1\n",
    "tests/unit/deep/conftest.py": "import pytest\nfrom src.base import base as made\n\n@pytest.fixture(scope='session')\ndef base():\n    return made()\n",
    "tests/unit/deep/test_a.py": (
        "import pytest\n\n@pytest.fixture(scope='module')\ndef outer(request):\n    return request.getfixturevalue('base')\n\ndef test_outer(outer):\n    pass\n"
    ),
    "tests/unit/deep/test_b.py": "def test_base(base):\n    assert base == 1\n",
    "src/state.txt": "one",
    "src/state.py": "from pathlib import Path\n\nSTATE = Path(__file__).with_name('state.txt').read_text()\n",
    "tests/unit/test_state.py": "def test_loads():\n    import src.state\n\ndef test_state():\n    from src.state import STATE\n    assert STATE == 'one'\n",
    "assets/pkg/data.txt": "one\n",
    "tests/unit/test_assets.py": (
        "import os\n\ndef test_assets():\n    assert os.listdir('assets') == ['pkg']\n\n"
        "def test_here():\n    assert 'stray.txt' not in os.listdir()\n\n"
        "def test_updates():\n    with open('assets/pkg/data.txt', 'r+') as f:\n        assert f.read() == 'one\\n'\n"
    ),
    "tests/unit/test_empty.py": "",
    "tests/unit/test_skipped.py": "import pytest\nfrom src.other import triple\n\ndef test_skipped():\n    if triple(1) == 3:\n        pytest.skip()\n    assert False\n",
}


@pytest.fixture(scope="module")
def sharing(checked: Path, tmp_path_factory) -> Path:
    made = copied(checked, tmp_path_factory.mktemp("sharing") / "repo")
    for name, text in SHARED.items():
        made.write(name, text)
    assert made.check(CHECK_WORKERS="2").returncode == 0
    return made.root


@pytest.fixture
def shared(sharing: Path, tmp_path: Path) -> Repo:
    return copied(sharing, tmp_path / "repo")


@pytest.mark.parametrize(
    ("change", "text", "failing"),
    [
        ("src/greeting.txt", "Hello {name}" + "!" * 20, "test_second"),
        ("notes.md", "x" * 60, "test_two"),
        ("src/other.py", "def triple(n):\n    return n * 4\n", "test_two"),
        ("src/limits.py", FILES["src/limits.py"].replace("5", "4"), "test_two"),
        ("src/other.py", "def triple(n):\n    return n * 4\n", "test_kept"),
        ("src/greeting.txt", "Hello {name}" + "!" * 20, "test_within"),
        ("src/limits.py", FILES["src/limits.py"].replace("5", "4"), "test_preset"),
        ("src/greeting.txt", "Hello {name}" + "!" * 20, "test_data"),
        ("src/extra.py", "MORE = 2\n", "test_maybe"),
        ("notes.md", "BADWORD\n", "test_no_bad_word"),
        ("src/extra.txt", "other", "test_optional"),
        ("src/search.py", FILES["src/search.py"].replace("search()", "search(most=5)"), "test_signature"),
        ("src/other.py", "def triple(n):\n    return n * 4\n", "test_skipped"),
        ("tests/unit/test_empty.py", "def test_new():\n    assert False\n", "test_new"),
        ("conftest.py", "import pytest\n\n@pytest.fixture(autouse=True)\ndef broken():\n    assert False\n", "test_sub"),
        ("libs/market-kit/market_kit/fresh.py", "LIVE = 6\n", "test_live"),
        ("src/builds.py", "def build():\n    return 2\n", "test_made"),
        ("assets/new.txt", "", "test_assets"),
        ("assets/new/deep/a.txt", "", "test_assets"),
        ("assets/pkg", None, "test_assets"),
        ("stray.txt", "", "test_here"),
        ("assets/pkg/data.txt", "two\n", "test_updates"),
        ("src/state.txt", "two", "test_state"),
        ("early.txt", "two", "test_early"),
        ("src/server/app/things.py", "from src.server.app.hub import Router\n\nrouter = Router()\n\n@router.get('/a')\ndef a():\n    return 1\n\n@router.get('/c')\ndef c():\n    return 1\n", "test_routes"),
        ("src/server/app/more.py", "from src.server.app.things import router\n\n@router.get('/d')\ndef b():\n    return 1\n", "test_routes"),
        ("src/server/app/more.py", "from src.server.app.things import router\n\n@router.get('/b')\ndef b():\n    return 1\n\n@router.get('/d')\ndef d():\n    return 1\n", "test_things"),
        ("src/base.py", "def base():\n    return 2\n", "test_base"),
    ],
    ids=["cached-read", "shared-read", "shared-code", "shared-constant", "cached-code", "cached-through-a-local-import", "default",
         "read-by-a-test-helper", "optional-import", "text-git-searches", "file-that-was-missing", "signature", "skipped", "first-test-in-a-file", "root-conftest", "installed-library", "default-made-by-a-call", "file-in-a-folder-of-folders",
         "folder-in-a-folder-of-folders", "folder-gone", "listing-of-the-working-folder", "read-and-write", "read-by-a-late-import", "read-by-the-root-conftest", "new-route", "changed-route", "route-on-a-router-from-elsewhere", "fixture-in-a-fixture"],
)
def test_what_tests_share_is_a_reason_to_run_each_of_them(shared: Repo, change, text, failing):
    if text is None:
        shutil.rmtree(shared.root / change)
    else:
        shared.write(change, text)
    done = shared.check(CHECK_WORKERS="2")
    assert done.returncode == 1, done.stdout
    assert f"::{failing}" in done.stdout


def test_a_script_that_may_no_longer_run_is_a_change(repo: Repo):
    repo.write("tests/unit/test_job.py", FILES["tests/unit/test_job.py"].replace("['sh', str(job)]", "[str(job)]"))
    repo.write("src/job.sh", "#!/bin/sh\necho done\n")
    (repo.root / "src/job.sh").chmod(0o755)
    assert repo.check().returncode == 0
    (repo.root / "src/job.sh").chmod(0o644)
    done = repo.check()
    assert done.returncode == 1 and "::test_job" in done.stdout, done.stdout


def test_a_guard_over_the_files_git_has_runs_when_one_is_staged(shared: Repo):
    shared.write("src/bad.py", "")
    assert shared.check().returncode == 0
    shared.git("add", "src/bad.py")
    done = shared.check()
    assert done.returncode == 1 and "::test_guard" in done.stdout
    shared.git("rm", "-q", "--cached", "src/bad.py")
    (shared.root / "src/bad.py").unlink()
    assert shared.check().returncode == 0
    # A commit changes no file, so there is nothing to run.
    shared.git("add", "-A")
    shared.check()
    shared.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "more")
    assert "nothing this change can affect" in shared.check().stdout


def test_a_search_with_git_sees_a_file_once_it_is_staged(shared: Repo):
    shared.write("more.md", "BADWORD\n")
    assert shared.check().returncode == 0
    shared.git("add", "more.md")
    done = shared.check()
    assert done.returncode == 1 and "::test_no_bad_word" in done.stdout


def test_a_shell_s_pytest_options_do_not_narrow_the_map(repo: Repo):
    repo.write("uv.lock", "# every test again\n")
    repo.write("src/greeting.txt", "Bye {name}")
    assert repo.check(PYTEST_ADDOPTS="-k test_double").returncode == 1


def test_a_real_failure_is_named_and_picked_again_until_it_passes(repo: Repo):
    repo.write("src/limits.py", FILES["src/limits.py"].replace("n * 2", "n * 3"))
    for _ in range(2):
        done = repo.check()
        assert done.returncode == 1
        assert "FAILS ON ITS OWN" in done.stdout
        assert "tests/unit/test_double.py::test_double" in done.stdout
        assert "assert 6 == 4" in done.stdout
        assert "FAILS ONLY AMONG" not in done.stdout
    repo.write("src/limits.py", FILES["src/limits.py"])
    assert repo.check().returncode == 0


def test_a_failure_only_among_others_still_fails_the_run(repo: Repo):
    repo.write(
        "tests/unit/test_order.py",
        "SEEN = []\n\ndef test_leaves_something():\n    SEEN.append(1)\n\ndef test_wants_nothing():\n    assert not SEEN\n",
    )
    done = repo.check()
    assert done.returncode == 1
    assert "FAILS ONLY AMONG OTHER TESTS" in done.stdout
    assert "test_order.py::test_wants_nothing" in done.stdout
    assert "FAILS ON ITS OWN" not in done.stdout


def test_tests_run_in_the_order_pytest_collects_them(repo: Repo):
    """testmon would put the slow one last, and the one after it would fail."""
    repo.write(
        "tests/unit/test_order.py",
        "import time\nSEEN = []\n\ndef test_slow_one_makes_it():\n    time.sleep(0.3)\n    SEEN.append(1)\n\n"
        "def test_quick_one_needs_it():\n    assert SEEN\n",
    )
    assert repo.check().returncode == 0
    repo.write("uv.lock", "# every test again, with timings now\n")
    done = repo.check()
    assert "every test (uv.lock changed)" in done.stdout
    assert done.returncode == 0, done.stdout


def test_a_suite_that_cannot_start_is_not_a_pass(repo: Repo):
    repo.write("tests/unit/conftest.py", "raise RuntimeError('broken setup')\n")
    done = repo.check()
    assert done.returncode == 1
    assert "broken setup" in done.stdout
    assert "check: FAILED" in done.stdout


def test_a_suite_that_ends_early_is_not_a_pass(repo: Repo):
    repo.write("tests/unit/test_double.py", "import os\n\ndef test_quits():\n    os._exit(0)\n")
    for args in ([], ["tests/unit/test_double.py"]):
        done = repo.check(*args)
        assert done.returncode == 1 and "before every test had a result" in done.stdout, done.stdout


def test_a_full_run_that_finds_no_tests_is_not_a_pass(repo: Repo):
    repo.write("pyproject.toml", PYPROJECT.replace("-p no", "-m nothing -p no"))
    done = repo.check()
    assert done.returncode == 1 and "found no tests" in done.stdout, done.stdout


def test_a_file_edited_while_its_tests_run_is_tested_again(repo: Repo):
    """testmon keeps the file as it is afterwards, with a result from before."""
    repo.write(
        "tests/unit/test_edited.py",
        "from pathlib import Path\nfrom src.other import triple\n\ndef test_triple():\n    assert triple(2) == 6\n"
        "    Path('src/other.py').write_text('def triple(n):\\n    return n * 4\\n')\n",
    )
    assert repo.check().returncode == 0
    done = repo.check()
    assert done.returncode == 1
    assert "assert 8 == 6" in done.stdout


def test_a_stopped_run_leaves_the_map_as_it_was(repo: Repo):
    """What its tests read is lost with it, so their results must not count."""
    store = repo.root / ".check/default/testmon.db"
    rows = "SELECT name, deps FROM test ORDER BY name"
    before = sqlite3.connect(store).execute(rows).fetchall()
    tests = testmap.TestMap(store.parent, repo.root)
    tests.begin()
    tests.close()
    store.write_bytes(b"half a run")
    testmap.TestMap(store.parent, repo.root).close()
    assert before and sqlite3.connect(store).execute(rows).fetchall() == before


@pytest.fixture
def web(repo: Repo) -> Repo:
    """A web app whose ``pnpm`` says which tests import a changed file, and
    writes down what it was asked to run."""
    repo.write(".gitignore", FILES[".gitignore"] + "node_modules/\npnpm-calls\n")
    repo.write("web/node_modules/x", "")
    repo.write("web/src/a.ts", "export const a = 1;\n")
    repo.write("web/src/a.test.ts", "import { a } from './a';\n")
    repo.write("web/src/colors.css", "a { color: red }\n")
    repo.write("web/src/guard.test.ts", "import { readFileSync } from 'node:fs';\n")
    repo.write("web/src/books/index.ts", "import fs from 'fs';\n")
    repo.write("web/src/shelf.ts", "export * from './books';\n")
    repo.write("web/src/parse.test.ts", "import { book } from './shelf';\n")
    repo.write("web/src/page.html", "<p>\n")
    repo.write("web/src/page.test.ts", "import page from './page.html?raw';\n")
    repo.write("web/package.json", "{}")
    repo.write(
        "bin/pnpm",
        f"#!{sys.executable}\nimport json, sys\nfrom pathlib import Path\n"
        "args = sys.argv[1:]\nout = Path(next(a.split('=', 1)[1] for a in args if 'json=' in a))\n"
        "if 'list' in args:\n    out.write_text(json.dumps([{'file': str(Path('src/a.test.ts').resolve())}]))\n"
        "else:\n    Path('../pnpm-calls').write_text(' '.join(a for a in args if a.startswith('src/')) or 'everything')\n"
        "    out.write_text(json.dumps({'numFailedTests': 0, 'numPassedTests': 1, 'testResults': []}))\n",
    )
    (repo.root / "bin/pnpm").chmod(0o755)
    repo.git("add", "-A")
    repo.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "web")
    repo.git("update-ref", "refs/remotes/origin/main", "HEAD")
    return repo


@pytest.mark.parametrize(
    ("change", "asked"),
    [
        # Beside the tests Vitest names, those that read files by path: no import
        # connects them to what they read.
        ("web/src/colors.css", "src/a.test.ts src/guard.test.ts src/parse.test.ts"),
        ("web/package.json", "everything"),
        ("web/src/page.html", "everything"),
        ("-web/src/a.ts", "everything"),
        ("src/job.sh", None),
    ],
)
def test_a_web_change_runs_the_tests_that_read_files_too(web: Repo, change, asked):
    if change.startswith("-"):
        (web.root / change[1:]).unlink()
    else:
        web.write(change, (web.root / change).read_text() + "\n")
    done = web.check(PATH=f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}")
    assert done.returncode == 0, done.stdout + done.stderr
    calls = web.root / "pnpm-calls"
    assert (calls.read_text() if calls.exists() else None) == asked


@pytest.mark.parametrize("fails", ["diff", "grep"])
def test_git_failing_is_not_nothing_changed(web: Repo, fails):
    web.write("web/src/colors.css", "a { color: blue }\n")
    web.write("bin/git", f"#!/bin/sh\ncase \"$*\" in {fails}*) echo 'index is broken' >&2; exit 128;; esac\nexec '{shutil.which('git')}' \"$@\"\n")
    (web.root / "bin/git").chmod(0o755)
    done = web.check("--only", "web", PATH=f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}")
    assert done.returncode == 1 and "index is broken" in done.stdout, done.stdout + done.stderr
    env = {"PATH": f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}"}
    assert web.check("web/src/a.test.ts", **env).returncode == 0


def test_a_named_run_that_ends_as_another_starts_is_no_trouble(monkeypatch, tmp_path: Path):
    from scripts.check import __main__ as check

    ended = tmp_path / ".check/named-1"
    monkeypatch.setattr(check.Path, "glob", lambda self, pattern: [ended])
    assert check.named_folder(tmp_path).is_dir()


def test_without_a_main_to_compare_with_every_web_test_runs(web: Repo):
    web.git("update-ref", "-d", "refs/remotes/origin/main")
    done = web.check(PATH=f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}")
    assert "every test (there is no origin/main" in done.stdout
    assert (web.root / "pnpm-calls").read_text() == "everything"


def test_one_side_is_checked_alone(web: Repo):
    env = {"PATH": f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}"}
    web.write("web/src/colors.css", "a { color: blue }\n")
    web.write("src/greeting.txt", "Bye {name}")
    done = web.check("--only", "web", **env)
    assert done.returncode == 0 and "passed (web only)" in done.stdout
    (web.root / "pnpm-calls").unlink()
    done = web.check("--only", "backend", **env)
    assert done.returncode == 1 and "FAILED (backend only)" in done.stdout
    assert not (web.root / "pnpm-calls").exists()


def test_named_tests_run_alone_and_the_next_check_still_looks_at_the_change(web: Repo):
    env = {"PATH": f"{web.root / 'bin'}{os.pathsep}{os.environ['PATH']}"}
    web.write("src/greeting.txt", "Bye {name}")
    done = web.check("tests/unit/test_double.py", "./web/src/a.test.ts", **env)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "backend: 1 passed" in done.stdout and "only the tests you named" in done.stdout
    assert (web.root / "pnpm-calls").read_text() == "src/a.test.ts"
    # As make hands them on: names no shell has read.
    web.write("tests/unit/test_named.py", "import pytest\n\n@pytest.mark.parametrize('n', ['a | b'])\ndef test_named(n):\n    pass\n")
    done = web.check(CHECK_TESTS="'tests/unit/test_named.py::test_named[a | b]' tests/unit/test_double.py", **env)
    assert done.returncode == 0 and "backend: 2 passed" in done.stdout, done.stdout + done.stderr
    (web.root / "tests/unit/test_named.py").unlink()
    assert web.check("web/", **env).returncode == 0
    assert (web.root / "pnpm-calls").read_text() == "everything"
    done = web.check("tests/unit/test_greeting.py", **env)
    assert done.returncode == 1 and "FAILS ON ITS OWN" in done.stdout
    # Its own folder, as another run may go on beside it; kept for its log.
    assert len(list((web.root / ".check").glob("named-*/backend.log"))) == 1
    assert web.check(**env).returncode == 1
    assert web.ran() == {"test_greet"}


@pytest.mark.parametrize(("name", "said"), [("tests/unit/test_gone.py", "not in this repository"), ("src/limits.py", "no unit tests in")])
def test_a_name_without_tests_is_not_a_pass(repo: Repo, name, said):
    done = repo.check(name)
    assert done.returncode and said in done.stdout + done.stderr


@pytest.mark.parametrize("target", ["check-backend", "check-web", "check-all"])
def test_a_target_that_would_ignore_named_tests_refuses_them(repo: Repo, target):
    """It ran the whole side instead, for 15 minutes."""
    repo.write("bin/uv", f'#!/bin/sh\nshift 2\nexec "{sys.executable}" "$@"\n')  # for: uv run python
    (repo.root / "bin/uv").chmod(0o755)
    recipe = subprocess.run(
        ["make", "-s", "-f", str(ROOT / "Makefile"), target, "TESTS=tests/unit/test_double.py"], cwd=repo.root, capture_output=True, text=True,
        env={**without("MAKE", "CHECK_"), "PATH": f"{repo.root / 'bin'}{os.pathsep}{os.environ['PATH']}"},
    )
    assert recipe.returncode and "TESTS= works only with `make check`" in recipe.stderr, recipe.stdout + recipe.stderr


def test_only_a_large_run_waits_and_not_for_long(repo: Repo):
    with Turn(Path("a-long-suite"), print, 0, repo.root.parent / "lock") as other:
        assert other.take()
        repo.write("src/greeting.txt", "Hello there {name}")
        for small in ([], ["tests/unit/test_double.py"]):
            done = repo.check(*small)
            assert done.returncode == 0 and "waiting" not in done.stdout, done.stdout
        repo.write("uv.lock", "# every test\n")
        done = repo.check(CHECK_WAIT="2")
        assert "waiting up to 2s for the suite in a-long-suite" in done.stdout
        assert "starting beside the other suite" in done.stdout
        assert done.returncode == 0 and repo.ran() == EVERY
        assert "waiting" not in repo.check("tests/unit/sub", CHECK_WAIT="0").stdout


def test_a_change_made_while_a_check_waits_is_tested(repo: Repo):
    repo.write("uv.lock", "# every test\n")
    assert repo.check().returncode == 0
    code = repo.root / "scripts/check/__main__.py"
    code.write_text(code.read_text().replace("FEW_WORKERS = 50, 5, 2", "FEW_WORKERS = 0, 5, 2"))
    repo.write("src/greeting.txt", "Hello there {name}")
    with Turn(Path("a-long-suite"), print, 0, repo.root.parent / "lock") as other:
        assert other.take()
        waiting = threading.Timer(3, repo.write, ("src/limits.py", FILES["src/limits.py"].replace("n * 2", "n * 3")))
        waiting.start()
        done = repo.check(CHECK_WAIT="6")
    assert done.returncode == 1 and "test_double.py::test_double" in done.stdout, done.stdout


def test_two_checks_of_one_worktree_share_its_map_in_turn(repo: Repo):
    repo.write("uv.lock", "# every test\n")
    with ThreadPoolExecutor() as pool:
        both = list(pool.map(lambda _: repo.check(CHECK_WAIT="0"), range(2)))
    assert [done.returncode for done in both] == [0, 0]
    assert sorted("nothing this change can affect" in done.stdout for done in both) == [False, True]


def test_a_test_that_hangs_is_stopped_and_named(repo: Repo):
    code = repo.root / "scripts/check/__main__.py"
    code.write_text(code.read_text().replace("TEST_LIMIT, SILENT_LIMIT = 300, 600", "TEST_LIMIT, SILENT_LIMIT = 3, 60"))
    repo.write("tests/unit/test_stuck.py", "import threading\n\ndef test_stuck():\n    threading.Event().wait()\n")
    done = repo.check(CHECK_WORKERS="2")
    assert done.returncode == 1
    assert "FAILS ON ITS OWN" in done.stdout and "test_stuck.py::test_stuck" in done.stdout
    assert "stopped after 3s" in done.stdout
    assert "in test_stuck" in (repo.root / ".check/backend.log").read_text()


def test_a_suite_that_goes_silent_is_stopped(monkeypatch, tmp_path: Path):
    from scripts.check import __main__ as check

    monkeypatch.setattr(check, "SILENT_LIMIT", 1)
    talks = "import time\nfor _ in range(8):\n    print('.', flush=True)\n    time.sleep(0.4)\n"
    assert check.run([sys.executable, "-c", talks], tmp_path, tmp_path / "log") == 0
    assert check.run([sys.executable, "-c", "import time; time.sleep(60)"], tmp_path, tmp_path / "log") == check.STUCK
    assert "printed nothing for 1s" in (tmp_path / "log").read_text()


def test_another_worktree_starts_from_the_last_complete_run(repo: Repo):
    every = repo.check("--all")
    # Not a pass: this repository has no web app to run.
    assert every.returncode == 1 and "web/ is not installed" in every.stdout
    other = Repo(repo.root.parent / "other")
    repo.git("worktree", "add", "-q", str(other.root), "-b", "other")
    other.write("src/greeting.txt", "Hello again {name}")
    done = other.check()
    assert done.returncode == 0, done.stdout + done.stderr
    assert "starting from the test map" in done.stdout
    assert "saves its map only when it finishes" not in done.stdout
    assert other.ran() == {"test_greet"}


def test_suites_take_turns_and_a_killed_one_gives_its_turn_up(tmp_path: Path):
    lock = tmp_path / "lock"
    script = (
        "import sys, time\nfrom pathlib import Path\nfrom scripts.check.turn import Turn\n"
        "with Turn(Path(sys.argv[1]), lambda t: print(t, flush=True), 60, Path(sys.argv[2])) as turn:\n"
        "    print(turn.take(), flush=True); time.sleep(float(sys.argv[3]))\n"
    )

    def start(name: str, seconds: str) -> subprocess.Popen:
        return subprocess.Popen([sys.executable, "-c", script, name, str(lock), seconds], cwd=ROOT, stdout=subprocess.PIPE, text=True)

    first = start("first-tree", "60")
    assert first.stdout.readline() == "True\n"
    second = start("second-tree", "0")
    assert "for the suite in first-tree since" in second.stdout.readline()
    time.sleep(0.2)
    assert second.poll() is None
    first.kill()
    first.wait()
    out, _ = second.communicate(timeout=30)
    assert out.endswith("True\n")


@pytest.mark.skipif(os.name != "posix", reason="the lock is elsewhere")
def test_the_lock_is_not_opened_through_a_link(monkeypatch, tmp_path: Path):
    """/tmp is everyone's, and what holds the lock writes in it."""
    monkeypatch.delenv("CHECK_LOCK", raising=False)
    monkeypatch.setattr(lock, "Path", lambda name: tmp_path / Path(name).name)
    (tmp_path / "theirs").mkdir()
    planted = tmp_path / f"langalpha-check-{os.getuid()}"
    planted.symlink_to(tmp_path / "theirs")
    said = []
    with Turn(tmp_path, said.append, 0) as turn:
        assert turn.take() and "not a folder of this user's alone" in said[0]
    assert not list((tmp_path / "theirs").iterdir())
    planted.unlink()
    with Turn(tmp_path, said.append, 0) as turn:
        assert turn.take() and len(said) == 1


def test_a_suite_does_not_run_on_unwatched(monkeypatch, tmp_path: Path):
    from scripts.check import __main__ as check

    made, popen = [], subprocess.Popen

    def start(cmd, **options):
        if cmd[0] == "sh":
            raise OSError("too many open files")
        made.append(popen(cmd, **options))
        return made[-1]

    monkeypatch.setattr(check.subprocess, "Popen", start)
    with pytest.raises(OSError):
        check.run([sys.executable, "-c", "import time; time.sleep(60)"], tmp_path, tmp_path / "log")
    assert made[0].poll() is not None


@pytest.mark.needs_host("ps")
@pytest.mark.parametrize("killed", [False, True], ids=["left-by-a-test", "check-killed"])
def test_nothing_a_check_started_outlives_it(tmp_path: Path, killed):
    sleeper = "import time; time.sleep(60)"
    suite = f"import subprocess, sys; p = subprocess.Popen([sys.executable, '-c', {sleeper!r}]); print(p.pid, flush=True); {'p.wait()' if killed else ''}"
    script = "import sys\nfrom pathlib import Path\nfrom scripts.check.__main__ import run\nrun([sys.executable, '-c', sys.argv[1]], Path('.'), Path(sys.argv[2]))\n"
    log = tmp_path / "log"
    check = subprocess.Popen([sys.executable, "-c", script, suite, str(log)], cwd=ROOT)

    def until(happened) -> bool:
        ends = time.monotonic() + 30
        while not happened() and time.monotonic() < ends:
            time.sleep(0.1)
        return bool(happened())

    def last_word() -> str:
        return ((log.read_text().split() if log.exists() else []) or [""])[-1]

    assert until(lambda: last_word().isdigit())
    if killed:
        check.kill()
    check.wait(30)

    def gone() -> bool:
        state = subprocess.run(["ps", "-o", "stat=", "-p", last_word()], capture_output=True, text=True).stdout.strip()
        return state[:1] in ("", "Z")

    assert until(gone)


def test_a_web_failure_is_run_again_by_the_name_vitest_matches(monkeypatch, tmp_path: Path):
    """Its -t joins a describe's title and a test's with " > ", its report with a space."""
    from scripts.check import __main__ as check

    result = {"name": str(tmp_path / "web/src/a.test.ts"), "status": "failed", "assertionResults": [
        {"status": "failed", "ancestorTitles": ["outer (1)"], "title": "inner", "failureMessages": ["no"]}]}
    filters = []

    def run(cmd, cwd, log, env=None):
        out = Path(next(a for a in cmd if "json=" in a).split("=", 1)[1])
        again = "-t" in cmd
        filters.extend(cmd[cmd.index("-t") + 1:] if again else [])
        out.write_text(json.dumps({"numFailedTests": int(not again), "numPassedTests": int(again), "testResults": [] if again else [result]}))
        return int(not again)

    (tmp_path / "web/node_modules").mkdir(parents=True)
    monkeypatch.setattr(check, "run", run)
    report = check.web(tmp_path, tmp_path / ".check", Turn(tmp_path, print, 0, tmp_path / "lock"), 1, True)
    assert [name for name, _ in report.grouped] == ["web/src/a.test.ts > outer (1) > inner"]
    assert re.search(filters[0], "outer (1) > inner") and not re.search(filters[0], "outer (1) > inner two")


def test_a_busy_machine_gets_fewer_workers_and_is_named_beside_a_failure(monkeypatch, capsys, tmp_path: Path):
    from scripts.check import __main__ as check

    monkeypatch.delenv("CHECK_WORKERS", raising=False)
    monkeypatch.setattr(os, "cpu_count", lambda: 16)
    for load, workers in ((3.0, 8), (150.0, 4)):
        monkeypatch.setattr(os, "getloadavg", lambda: (load, load, load))
        with Turn(tmp_path, print, 0, tmp_path / "lock") as turn:
            assert check.share(turn, 8) == workers
    assert "load 150 on 16 processors" in capsys.readouterr().out
    many = [(f"test_{n}", "assert 1.2 < 1") for n in range(check.MOST_RETRIED + 1)]
    for failed, told in ((many, True), ([], False)):
        report = check.Report("backend", tmp_path / "log")
        check.run_again(report, failed, tmp_path)
        check.tell(report)
        assert ("may be the machine" in capsys.readouterr().out) == told


def test_a_failure_is_told_without_its_stack():
    from scripts.check.__main__ import reason

    assert reason("\x1b[31mAssertionError: 1 is not 2\x1b[39m\n    at web/a.test.ts:1:1\n    at b") == ["AssertionError: 1 is not 2"]


BASE = {
    "src/a.py": "import os\nfrom src.z import build\nA = 1\nB = A + 1\nC = build(2)\nclass K(Base):\n    x: int = 1\n    def f(self):\n        return 1\n\ndef g():\n    return 1\n",
    "src/z.py": "def build(n):\n    return helper(n)\n\ndef helper(n):\n    return n\n",
    "src/b.py": "from .a import A\n\ndef use():\n    return A\n",
    "src/c.py": "from src import a\n\ndef use():\n    return a.C\n",
    "src/d.py": "from src.a import B as D\nTABLE = {D: 1}\n",
    "src/e.py": "from src.d import TABLE\n",
    "src/late.py": "def use():\n    from a import K\n    return K\n",
    "src/sub.py": "from src.a import K\n\nclass L(K):\n    pass\n",
    "src/k/__init__.py": "from ..sub import *\n",
    "src/end.py": "from src.k import L\n",
    "src/apart.py": "from src.c import use\n",
    "src/two.py": "import src.z\nimport src.q\nP = src.q.Q\n",
    "src/q.py": "Q = 1\ndef mark(fn):\n    return fn\n",
    "src/p.py": "from src.two import P\n",
    "src/route.py": "from src.q import mark, Q\n\n@mark\ndef get(n: Q):\n    return n\n",
    "src/kind.py": "from src.q import mark\n\nclass Kind:\n    @mark\n    def go(self):\n        'Go.'\n        return 1\n",
    "src/app.py": "from src.route import get\nfrom src.kind import Kind\n",
    "src/plain.py": "from src.q import Q\n\ndef take(n: Q):\n    return n\n\nclass Taker:\n    def take(self, n=Q):\n        return n\n",
    "src/took.py": "from src.plain import take\n",
    "src/taker.py": "from src.plain import Taker\n",
    "src/named.py": "from src.w import make\n\nfactory = make\n",
    "src/w.py": "def make():\n    return 1\n",
    "src/value.py": "from src.named import factory\n\nVALUE = factory()\n",
    "src/valued.py": "from src.value import VALUE\n",
}


@pytest.mark.parametrize(
    ("path", "old", "new", "holding"),
    [
        ("src/a.py", "return 1\n", "return 2\n", set()),  # testmon's own
        ("src/a.py", "def f(self)", "def h(self)", {"a", "c", "late", "sub", "k", "end"}),
        ("src/q.py", "Q = 1", "Q = 2", {"q", "two", "p", "route", "app", "plain", "took", "taker"}),
        ("src/kind.py", "Go.", "Went.", {"kind", "app"}),
        ("src/w.py", "return 1", "return 2", {"value", "valued"}),
        ("src/q.py", "return fn", "return fn or 1", {"route", "kind", "app"}),
        ("src/a.py", "import os", "import os, sys", {"late"}),  # new, and may fail
        ("src/a.py", "A = 1", "A = 2  # and B from it", {"a", "b", "c", "d", "e"}),
        ("src/a.py", "B = A + 1", "B = A + 2", {"a", "c", "d", "e"}),
        ("src/a.py", "x: int = 1", "x: int = 2", {"a", "c", "late", "sub", "k", "end"}),
        ("src/a.py", "def g():", "def h():", {"a", "c"}),
        # Run at import, through a function of its own, to make C.
        ("src/z.py", "return n\n", "return n + 1\n", {"a", "c"}),
        ("src/a.py", "C = build(2)", "C = build(2)\nregister(C)", {"a", "b", "c", "d", "late", "sub", "e", "k", "end"}),
    ],
    ids=["body", "renamed-method", "two-modules-of-a-package-and-a-type", "docstring-of-a-decorated-method", "called-by-another-name", "decorator", "new-import", "constant", "derived", "field", "renamed", "called-at-import", "effect"],
)
def test_a_value_is_followed_by_name_to_the_files_that_hold_it(path, old, new, holding):
    was = {p: values.describe(p, text.encode()) for p, text in BASE.items()}
    assert old in BASE[path]
    now = values.describe(path, BASE[path].replace(old, new).encode())
    found = values.Holders(was).of(path, values.changed_names(was[path], now))
    assert {p.removeprefix("src/").removesuffix(".py").removesuffix("/__init__") for p in found} == holding


def test_the_map_reads_the_testmon_store_this_repository_pins():
    """A testmon with another store would make every run a complete one."""
    from testmon import db

    for table, columns in testmap.TESTMON_TABLES.items():
        body = db.SCHEMA.split(f"CREATE TABLE {table} (")[1].split(";")[0]
        assert all(f" {column} " in body for column in columns), table
