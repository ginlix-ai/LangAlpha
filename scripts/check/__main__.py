"""Run the unit tests a change can affect: ``make check``. ``--all`` runs every
one (``make check-all``), ``--only`` one side of them, and a list of files or
folders just those (``make check TESTS="..."``).

A large run waits a few minutes for another suite on the machine, a small one
never does, and a test that hangs is stopped. A test that fails is run again on
its own, so the report says which fail alone and which fail only among others.
The exit code is 0 only when every test passed.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

from scripts.check.testmap import NO_MAP, Choice, TestMap, copy_map, map_lock
from scripts.check.turn import Turn, alone

WORKERS = 8
# A run this small starts beside any other, on this many workers.
FEW_TESTS, FEW_FILES, FEW_WORKERS = 50, 5, 2
# In seconds. A larger one waits this long for its turn, then starts anyway.
WAIT = 120
# The slowest test takes 40 seconds. A suite prints as each test or file ends,
# so one silent for longer is stuck outside a test, or in a web test's loop.
TEST_LIMIT, SILENT_LIMIT = 300, 600
STUCK = 124
ENDED_EARLY = "pytest ended before every test had a result"
# More than this and the change is broken, not the machine busy.
MOST_RETRIED = 10
LISTED = 30
EXPLAINED = 5
UNIT_TESTS = "tests/unit"
# Vitest follows a test's imports. A change to one of these can change any web test.
WEB_EVERYTHING = re.compile(r"web/(package\.json|pnpm-[\w-]+\.yaml|vitest\.config\.ts|tsconfig[^/]*\.json|patches/|scripts/|src/test/)")
WHOLE_FILE = "(the file)"
NESTED = "\0"  # between a describe's title and what is in it
# These mark a file that reads others by path, runs a command or lints, which no
# import shows.
WEB_READS = r"""['"]((node:)?(fs|fs/promises|child_process)|eslint)['"]"""


@dataclass
class Report:
    suite: str
    log: Path
    summary: str = ""
    alone: list[tuple[str, str]] = field(default_factory=list)  # fails on its own
    grouped: list[tuple[str, str]] = field(default_factory=list)  # passed on its own
    unretried: list[tuple[str, str]] = field(default_factory=list)
    busy: str = ""  # how busy the machine was as they failed
    broken: str = ""  # the suite itself did not run

    @property
    def ok(self) -> bool:
        return not (self.alone or self.grouped or self.unretried or self.broken)


def say(text: str) -> None:
    print(f"check: {text}", flush=True)


@contextlib.contextmanager
def started(cmd: list[str], cwd: Path, log: Path, env: dict[str, str] | None = None):
    """``cmd``, running with its output appended to ``log``. It has a process
    group of its own, which ends no later than this block or this process, and
    with it what its tests started and left behind."""
    with log.open("ab") as out:
        out.write(f"\n$ {' '.join(cmd)}\n".encode())
        out.flush()
        child = subprocess.Popen(
            cmd, cwd=cwd, env={**os.environ, **(env or {})}, stdout=out, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True,
        )
    ending = None
    try:
        # Its read ends when the other end closes, which a kill of this process does too.
        ending = subprocess.Popen(
            ["sh", "-c", f"read _; kill -KILL -{child.pid}"], stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
        )
        yield child
    finally:
        if child.poll() is None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(child.pid, signal.SIGTERM)
            with contextlib.suppress(subprocess.TimeoutExpired):
                child.wait(5)
        if ending:
            ending.stdin.close()
            ending.wait()
        else:
            child.kill()
        child.wait()


def run(cmd: list[str], cwd: Path, log: Path, env: dict[str, str] | None = None) -> int:
    with started(cmd, cwd, log, env) as child:
        return ended(child, log)


def ended(child: subprocess.Popen, log: Path) -> int:
    """Its exit code, or STUCK for one that has printed nothing for too long."""
    size, since = -1, time.monotonic()  # which stands still while the machine sleeps
    while True:
        with contextlib.suppress(subprocess.TimeoutExpired):
            return child.wait(min(5, SILENT_LIMIT))
        if (now := log.stat().st_size) != size:
            size, since = now, time.monotonic()
        elif time.monotonic() - since > SILENT_LIMIT:
            with log.open("a") as out:
                out.write(f"\nStopped: it printed nothing for {SILENT_LIMIT}s.\n")
            return STUCK


def git(root: Path, *args: str, must: bool = False) -> str:
    """What it prints, or nothing where it fails, unless it ``must`` not."""
    done = subprocess.run(["git", *args], cwd=root, capture_output=True, text=True)
    if must and done.returncode > (args[0] == "grep"):  # which exits 1 for no match
        done.check_returncode()
    return done.stdout.strip() if done.returncode == 0 else ""


def packs_name() -> str:
    """Another set of packs is another suite, with a map of its own."""
    packs = [os.environ.get(k) for k in ("LANGALPHA_TEST_PACKS", "LANGALPHA_TEST_PACK_ROOTS")]
    return "default" if packs == [None, None] else hashlib.sha1(repr(packs).encode()).hexdigest()[:10]


def shared_map(root: Path) -> Path:
    """The last complete run of this clone, which a new worktree starts from."""
    clone = git(root, "rev-parse", "--path-format=absolute", "--git-common-dir") or str(root)
    cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    return cache / "langalpha-check" / hashlib.sha1(clone.encode()).hexdigest()[:12] / packs_name()


def seed(own: Path, shared: Path, root: Path) -> None:
    lock = root / "uv.lock"
    current = hashlib.sha1(lock.read_bytes()).hexdigest() if lock.exists() else ""
    copied = False
    if map_lock(own) != current:
        with contextlib.suppress(OSError), alone(shared.with_suffix(".lock")):  # another run may be replacing it
            copied = map_lock(shared) == current and copy_map(shared, own)
    if copied:
        say("starting from the test map of this clone's last complete run")
    elif map_lock(own) is None:  # none, one never finished, or another version's
        shutil.rmtree(own, ignore_errors=True)


def failures(*folders: Path) -> tuple[list[tuple[str, str]], bool]:
    """Every failure with what it said, and whether a test file did not load."""
    found: dict[str, str] = {}
    unloaded = False
    for folder in folders:
        file = folder / "failures.jsonl"
        for line in file.read_text().splitlines() if file.exists() else ():
            entry = json.loads(line)
            found.setdefault(entry["id"], entry["said"])
            unloaded |= entry["loading"]
    return list(found.items()), unloaded


def all_finished(folder: Path) -> bool:
    """Whether the run reached its end with a result for every test."""
    file = folder / "unfinished.json"
    return file.exists() and not json.loads(file.read_text())


def last_lines(log: Path, count: int = 15) -> str:
    return "\n".join(log.read_text(errors="replace").splitlines()[-count:])


# Read by pytest: options of a shell's own would make a map of fewer tests.
PYTEST_ENV = {"PYTEST_ADDOPTS": "", "PYTEST_PLUGINS": ""}
PYTEST = [sys.executable, "-m", "pytest", "-o", f"faulthandler_timeout={TEST_LIMIT}", "-o", "faulthandler_exit_on_timeout=true"]


def pytest_summary(log: Path, took: float) -> str:
    counts = re.findall(r"^(?:=+ )?((?:\d+ \w+(?:, )?)+ in [\d.]+s)", log.read_text(errors="replace"), re.M)
    return f"{counts[-1].rsplit(' in ', 1)[0] if counts else 'no tests to run'}, {took:.0f}s"


def overload() -> str:
    """How busy the machine is, when it has more to run than it has processors."""
    load, processors = os.getloadavg()[0] if hasattr(os, "getloadavg") else 0, os.cpu_count() or 1
    return f"load {load:.0f} on {processors} processors" if load > processors else ""


def share(turn: Turn, workers: int) -> int:
    free = turn.take()
    if "CHECK_WORKERS" in os.environ or free and not (busy := overload()):
        return workers
    workers = min(workers, max(workers // 2, FEW_WORKERS))
    say(f"on {workers} workers, as {f'the machine is busy ({busy})' if free else 'another suite is running'}")
    return workers


def announce(names: list[str]) -> None:
    """The failures as soon as they are known; the runs of each alone take a while."""
    if names:
        say(f"{len(names)} failed, now running each on its own: {', '.join(names)}")


def run_again(report: Report, failed: list[tuple[str, str]], root: Path) -> None:
    report.busy = overload()
    if len(failed) > MOST_RETRIED:
        report.unretried = failed
        return
    announce([test for test, _ in failed])
    for test, said in failed:
        if re.match(r"worker '\w+' crashed", said):
            said += f"\nIt ended its process, or was stopped after {TEST_LIMIT}s. The log has the stack."
        again = run([*PYTEST, test, "-q", "--tb=short"], root, report.log, PYTEST_ENV)
        (report.alone if again else report.grouped).append((test, said))


def named_folder(root: Path) -> Path:
    """This run's own: named files do not wait, so two may run in one checkout."""
    folder = root / ".check" / f"named-{os.getpid()}"
    for old in folder.parent.glob("named-*"):
        with contextlib.suppress(FileNotFoundError):  # that run has just ended
            if old == folder or time.time() - old.stat().st_mtime > 86400:
                shutil.rmtree(old, ignore_errors=True)
    folder.mkdir(parents=True)
    return folder


def backend_named(root: Path, folder: Path, workers: int, named: list[str]) -> Report:
    """Run these and nothing else. The map stays as it was, so the next check
    still picks what the change can affect."""
    report = Report("backend", folder / "backend.log")
    since = time.monotonic()
    code = run([*PYTEST, *named, "-n", str(workers), "-q", "--tb=short", "-rfE", "-p", "scripts.check.recorder"],
               root, report.log, {**PYTEST_ENV, "CHECK_RECORD_DIR": str(folder)})
    failed, _ = failures(folder)
    if code == 5:
        report.broken = f"no unit tests in {' '.join(named)}"
    elif code and not failed:
        report.broken = f"pytest stopped with exit code {code}\n{last_lines(report.log)}"
    elif not failed and not all_finished(folder):
        report.broken = f"{ENDED_EARLY}\n{last_lines(report.log)}"
    else:
        report.summary = pytest_summary(report.log, time.monotonic() - since)
        run_again(report, failed, root)
    return report


@dataclass
class Plan:
    reason: str | None  # to run every test
    choice: Choice = field(default_factory=Choice)
    load: bool = False  # whether to load every test file beside the chosen tests
    due: int = 0

    @property
    def few(self) -> bool:
        return not self.reason and self.due <= FEW_TESTS


def plan(tests: TestMap, everything: bool) -> Plan:
    if everything:
        return Plan("asked for")
    choice = tests.choose()
    if choice.everything:
        return Plan(choice.everything, choice)
    return Plan(None, choice, tests.python_changed, tests.due(choice.tests))


def backend(root: Path, turn: Turn, workers: int, everything: bool) -> Report:
    folder = root / ".check"
    folder.mkdir(exist_ok=True)
    report = Report("backend", folder / "backend.log")
    report.log.write_text("")
    own, shared, record = folder / packs_name(), shared_map(root), folder / f"run-{os.getpid()}"
    loaded, listed = record / "loaded", folder / "backend-tests.txt"
    listed.write_text("")
    for old in folder.glob("run-*"):  # of a check that was killed
        shutil.rmtree(old, ignore_errors=True)
    loaded.mkdir(parents=True)
    seed(own, shared, root)

    tests = TestMap(own, root)
    try:
        todo = plan(tests, everything)
        if todo.due and todo.few or todo.load and not todo.due:
            workers = min(workers, FEW_WORKERS)
        elif todo.reason or todo.due:
            workers = share(turn, workers)
            if turn.waited > 1:  # and files may have changed meanwhile
                tests.close()
                tests = TestMap(own, root)
                todo = plan(tests, everything)
        choice, reason, load = todo.choice, todo.reason, todo.load
        if choice.unread:
            shown = ", ".join(choice.unread[:5]) + (" ..." if len(choice.unread) > 5 else "")
            say(f"no unit test runs or reads {len(choice.unread)} of the changed files: {shown}")
        if not reason:
            if not todo.due and not load:
                tests.record(record, complete=False)
                report.summary = "nothing this change can affect"
                return report
            # Each worker loads the app, which takes longer than a few tests do.
            workers = min(workers, 2 if todo.few else 4 if todo.due <= 250 else workers)
        tests.begin()
        if not everything:
            tests.mark(choice.tests)
        say(f"backend: {f'every test ({reason})' if reason else f'the tests this change can affect (about {todo.due:,})'}, progress in {report.log.relative_to(root)}")
        if reason == NO_MAP:
            say("this first run takes about 6 minutes, or 20 and more on a busy machine, and saves its map only when it finishes. "
                "Run it in the background if your tool stops a call sooner. Meanwhile, TESTS= runs the files you name beside it")

        since = time.monotonic()
        with contextlib.ExitStack() as running:
            if load:
                # testmon does not open a test file whose tests all still hold, so
                # one that no longer loads would go unseen.
                loading = running.enter_context(started(
                    [*PYTEST, UNIT_TESTS, "--collect-only", "-qq", "-p", "scripts.check.recorder"], root, folder / "loading.log",
                    {**PYTEST_ENV, "CHECK_RECORD_DIR": str(loaded)},
                ))
            code = run(
                [*PYTEST, UNIT_TESTS, "-n", str(workers), "-q", "--tb=short", "-rfE",
                 "-p", "scripts.check.recorder", "--testmon", "--testmon-noselect" if reason else "--testmon-forceselect"],
                root, report.log, {**PYTEST_ENV, "TESTMON_DATAFILE": str(own / "testmon.db"), "CHECK_RECORD_DIR": str(record)},
            )
            loading_code = ended(loading, folder / "loading.log") if load else 0
        took = time.monotonic() - since
        failed, unloaded = failures(record, loaded)
        ran = ran_tests(record)
        listed.write_text("\n".join(ran) + "\n")
        if not failed and (code not in (0, 5) or loading_code):
            log = report.log if code not in (0, 5) else folder / "loading.log"
            report.broken = f"pytest stopped with exit code {code or loading_code}\n{last_lines(log)}"
            return report
        report.summary = pytest_summary(report.log, took)
        # A run that did not load or finish every test says nothing of the ones it
        # missed, so the map stays as it was and the next check looks at the same changes.
        complete = not unloaded and code in (0, 1, 5) and all_finished(record)
        if not failed and (not complete or reason and not ran):
            report.broken = f"{ENDED_EARLY if not complete else 'pytest found no tests'}\n{last_lines(report.log)}"
            return report
        if complete:
            if load and (missed := tests.without_result(json.loads((loaded / "collected.json").read_text()))):
                report.broken = f"{len(missed)} tests have no result, {missed[0]} first: run `make check-all`"
                return report
            tests.record(record, complete=bool(reason))
    finally:
        tests.close()
        shutil.rmtree(record, ignore_errors=True)
    if reason and complete:
        with contextlib.suppress(OSError), alone(shared.with_suffix(".lock")):
            copy_map(own, shared)

    run_again(report, failed, root)
    return report


def ran_tests(record: Path) -> list[str]:
    return sorted({test for part in record.glob("reads-*.json") for test in json.loads(part.read_text())["ran"]})


def web_changes(root: Path) -> tuple[str, list[str], str | None]:
    """The commit this branch left main at, what changed under web/ since, and why
    that may affect every web test, if it may."""
    base = git(root, "merge-base", "HEAD", "origin/main")
    since = base or git(root, "rev-parse", "HEAD")
    changed = git(root, "diff", "--name-only", "--no-renames", since, "--", "web", must=True).splitlines()
    changed += git(root, "ls-files", "--others", "--exclude-standard", "--", "web", must=True).splitlines()
    if not base and (root / "web/package.json").exists():
        return since, changed, "there is no origin/main to compare with"
    text = set(re.findall(r"([^/'\"]+)\?[a-z]+['\"]", git(root, "grep", "--untracked", "-hE", r"""\?[a-z]+['"]""", "--", "web/src", "web/examples", must=True)))
    for file in changed:
        if WEB_EVERYTHING.match(file):
            return since, changed, f"{file} changed"
        # Vitest reads the imports of the files that are there, and drops a ?raw.
        if not (root / file).exists():
            return since, changed, f"{file} was removed"
        if Path(file).name in text:
            return since, changed, f"{file} is imported as text"
    return since, changed, None


def web_grep(root: Path, pattern: str) -> set[str]:
    found = git(root, "grep", "--untracked", "-lE", pattern, "--", "web/src", "web/examples", must=True)
    return {file.removeprefix("web/") for file in found.splitlines()}


def web_readers(root: Path) -> set[str]:
    """The web tests that read files by path, themselves or through helpers."""
    readers, waiting = set(), web_grep(root, WEB_READS)
    while waiting - readers:
        new = waiting - readers
        readers |= new
        helpers = {file for file in new if not re.search(r"\.test\.tsx?$", file)}
        # ``./fixtures`` may be fixtures/index.ts.
        names = {Path(file).parent.name if Path(file).stem == "index" else Path(file).name.split(".")[0] for file in helpers}
        waiting = web_grep(root, rf"""/({'|'.join(sorted(map(re.escape, names)))})(\.[a-z]+)?['"]""") if names else set()
    return {file for file in readers if re.search(r"\.test\.tsx?$", file)}


def web(root: Path, folder: Path, turn: Turn, workers: int, everything: bool, named: list[str] | None = None) -> Report | None:
    report = Report("web", folder / "web.log")
    try:
        return _web(root, folder, turn, workers, everything, named, report)
    except subprocess.CalledProcessError as e:
        report.broken = f"git could not say what changed under web/: {e.stderr.strip()}"
        return report


def _web(root: Path, folder: Path, turn: Turn, workers: int, everything: bool, named: list[str] | None, report: Report) -> Report | None:
    if not everything and not named:
        _, changed, shared = web_changes(root)
        if not changed and not shared:
            say("web: nothing under web/ changed")
            return None
    folder.mkdir(exist_ok=True)
    report.log.write_text("")
    if not (root / "web/node_modules").exists():
        report.broken = "web/ is not installed: run `cd web && pnpm install`"
        return report
    results = folder / "web.json"

    def vitest(*args: str) -> tuple[int, dict | None]:
        results.unlink(missing_ok=True)
        code = run(
            ["pnpm", "exec", "vitest", "run", "--reporter=default", "--reporter=json", f"--outputFile.json={results}",
             f"--maxWorkers={workers}", *args], root / "web", report.log)
        try:
            return code, json.loads(results.read_text())
        except (OSError, ValueError):
            return code, None

    def affected(base: str) -> list[str] | None:
        listed = folder / "web-tests.json"
        listed.unlink(missing_ok=True)
        code = run(["pnpm", "exec", "vitest", "list", "--filesOnly", f"--json={listed}", "--changed", base], root / "web", report.log)
        if code or not listed.exists():
            report.broken = f"vitest could not list the tests, exit code {code}\n{last_lines(report.log)}"
            return None
        found = {os.path.relpath(test["file"], root / "web") for test in json.loads(listed.read_text())}
        return sorted(found | web_readers(root))

    def choose() -> tuple[str | None, list[str] | None]:
        if everything or named:
            return ("asked for", []) if everything else (None, named)
        base, _, why = web_changes(root)
        return why, [] if why else affected(base)

    why, chosen = choose()
    if not why and chosen and len(chosen) <= FEW_FILES and all((root / "web" / file).is_file() for file in chosen):
        workers = min(workers, FEW_WORKERS)
    elif why or chosen:
        before = turn.waited
        workers = share(turn, workers)
        if turn.waited - before > 1:  # and files may have changed meanwhile
            why, chosen = choose()
    if chosen is None:
        return report
    if not why and not chosen:
        report.summary = "nothing this change can affect"
        return report
    if not named:
        say(f"web: {f'every test ({why})' if why else 'the tests this branch can affect'}, progress in {report.log.relative_to(root)}")
    since = time.monotonic()
    code, found = vitest(*chosen)
    took = time.monotonic() - since
    if found is None:
        report.broken = f"vitest stopped with exit code {code}\n{last_lines(report.log)}"
        return report
    report.summary = f"{found['numFailedTests']} failed, {found['numPassedTests']} passed, {took:.0f}s"
    failed = web_failures(found, root / "web")
    if code and not failed:
        report.broken = f"vitest failed without naming a test\n{last_lines(report.log)}"
    report.busy = overload()
    if len(failed) > MOST_RETRIED:
        report.unretried = [(f"web/{file} > {name.replace(NESTED, ' > ')}", said) for file, name, said in failed]
        return report
    announce([f"web/{file} > {name.replace(NESTED, ' > ')}" for file, name, _ in failed])
    for file, name, said in failed:
        only = [] if name == WHOLE_FILE else ["-t", f"^{re.escape(name).replace(re.escape(NESTED), '( | > )')}$"]
        code, found = vitest(file, *only)
        passed = not code and found and found["numPassedTests"]
        (report.grouped if passed else report.alone).append((f"web/{file} > {name.replace(NESTED, ' > ')}", said))
    return report


def web_failures(found: dict, web_root: Path) -> list[tuple[str, str, str]]:
    failed = []
    for file in found["testResults"]:
        name = os.path.relpath(file["name"], web_root)
        tests = [t for t in file["assertionResults"] if t["status"] == "failed"]
        failed.extend((name, NESTED.join([*t["ancestorTitles"], t["title"]]), "\n".join(t.get("failureMessages") or [])[:600]) for t in tests)
        if not tests and file["status"] == "failed":  # it did not load
            failed.append((name, WHOLE_FILE, (file.get("message") or "")[:600]))
    return failed


def reason(said: str) -> list[str]:
    """What a failure said, short of the stack and the page it printed."""
    lines = []
    for line in re.sub(r"\x1b\[[0-9;]*m", "", said).splitlines():
        if line.startswith("    at ") or line.startswith("Ignored nodes"):
            break
        if line.strip():
            lines.append(line[:200])
    return lines[:4]


def tell(report: Report) -> None:
    say(f"{report.suite}: {report.summary or 'did not run'}")
    if report.broken:
        print(report.broken)
    for title, tests in (
        ("FAILS ON ITS OWN:", report.alone),
        ("FAILS ONLY AMONG OTHER TESTS, and passed on its own. Name it in your report; running the suite again proves nothing:", report.grouped),
        (f"FAILED, and too many to run again one by one (over {MOST_RETRIED}):", report.unretried),
    ):
        if tests:
            print(f"\n{title}")
        for n, (test, said) in enumerate(tests[:LISTED]):
            print(f"  {test}")
            for line in reason(said) if n < EXPLAINED else ():
                print(f"      {line}")
        if len(tests) > LISTED:
            print(f"  and {len(tests) - LISTED} more")
    if report.busy and not report.ok:
        print(f"\nThe machine was overloaded ({report.busy}), so a timeout or a missed time limit may be the machine and not your change.")
    if not report.ok:
        print(f"\nThe whole output: {report.log}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m scripts.check", description=__doc__)
    parser.add_argument("--all", action="store_true", help="run every unit test, not only the affected ones")
    parser.add_argument("--only", choices=("backend", "web"), help="check one side")
    parser.add_argument("tests", nargs="*", help="run just these test files or folders, from the root of the repository")
    args = parser.parse_args()
    from_make = shlex.split(os.environ.get("CHECK_TESTS", ""))  # which a shell would split and expand
    if from_make and (args.all or args.only):
        parser.error("TESTS= works only with `make check`, which takes backend and web tests alike")
    args.tests = args.tests or from_make
    if args.tests and (args.all or args.only):
        parser.error("name the tests to run, or use --all or --only")
    root = Path(git(Path.cwd(), "rev-parse", "--show-toplevel") or ".").resolve()
    named = [os.path.relpath(root / file, root) + colons + test for file, colons, test in (name.partition("::") for name in args.tests)]
    paths = [root / name.split("::")[0] for name in named]
    if missing := [name for name, path in zip(named, paths) if name.startswith("..") or not path.exists()]:
        parser.error(f"not in this repository: {' '.join(missing)}")
    workers = int(os.environ.get("CHECK_WORKERS") or min(WORKERS, os.cpu_count() or WORKERS))
    for ending in ("SIGTERM", "SIGHUP"):  # so the suite it started ends with it
        number = getattr(signal, ending, None)
        if number and signal.getsignal(number) != signal.SIG_IGN:  # nohup's, to outlive a terminal
            signal.signal(number, lambda got, _: sys.exit(128 + got))
    wait = float(os.environ.get("CHECK_WAIT") or WAIT)
    folder = named_folder(root) if args.tests else root / ".check"
    with Turn(root, say, wait) as turn:
        if args.tests:
            in_web = [test.removeprefix("web/") for test in named if test.startswith("web/")]
            others = [test for test in named if test != "web" and not test.startswith("web/")]
            few = len(others) <= FEW_FILES and all((root / test.split("::")[0]).is_file() for test in others)
            found = [others and backend_named(root, folder, min(workers, FEW_WORKERS) if few else share(turn, workers), others)]
            whole = "web" in named
            found.append((whole or in_web) and web(root, folder, turn, workers, whole, in_web))
        else:
            # The map is one run's at a time.
            with alone(folder / "lock", lambda: say("waiting for the check already running in this worktree (one with TESTS= would not)")):
                found = [args.only != "web" and backend(root, turn, workers, args.all), args.only != "backend" and web(root, folder, turn, workers, args.all)]
    reports = [report for report in found if report]
    for report in reports:
        tell(report)
    ok = all(r.ok for r in reports)
    if args.tests and ok:  # else the report names a log in it
        shutil.rmtree(folder, ignore_errors=True)
    # So that a part is not reported as the whole.
    part = " (only the tests you named; `make check` runs all your change can affect)" if args.tests else f" ({args.only} only)" if args.only else ""
    say(("passed" if ok else "FAILED") + part)
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
