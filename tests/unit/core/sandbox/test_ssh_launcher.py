"""The executable Playwright starts and its in-place update on a shared runtime."""

import os
import subprocess
import sys

import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers import _ssh_launcher as launcher_scripts

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")


@pytest.mark.parametrize(
    ("machine", "folder"),
    [("aarch64", "chrome-linux-arm64"), ("x86_64", "chrome-linux64"), ("x86_64", "chrome-linux")],
)
def test_launcher_finds_a_complete_carried_browser(tmp_path, machine, folder):
    home = tmp_path / "login with spaces"
    cache = home / "runtime/ms-playwright"
    user = home / ".cache/ms-playwright"
    tools = tmp_path / "bin"

    def executable(path, body):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/sh\n" + body + "\n")
        path.chmod(0o755)
        return path

    def build(root, revision):
        path = root / f"chromium-{revision}"
        (path / folder).mkdir(parents=True)
        (path / "INSTALLATION_COMPLETE").touch()
        return executable(path / folder / "chrome", 'echo "$0:$1:$2"')

    executable(tools / "uname", f"echo Linux {machine}")
    python = cache.parent / "venv/bin/python"
    python.parent.mkdir(parents=True)
    python.symlink_to(sys.executable)
    launcher = cache / "chromium-1248" / folder / "chrome"
    launcher.parent.mkdir(parents=True)
    # Isolating PATH alone still leaves the Mac's installed apps visible.
    launcher.write_text(launcher_scripts.LAUNCHER.replace("/Applications/", f"{tmp_path}/Applications/"))
    launcher.chmod(0o755)
    (launcher.parents[1] / ".langalpha-launcher").touch()

    def run():
        return subprocess.run(
            [launcher, "two words", "*"],
            env={"HOME": str(home), "PATH": str(tools), "PLAYWRIGHT_BROWSERS_PATH": str(cache)},
            text=True, capture_output=True, timeout=3,
        )

    # A partially copied build or another forwarding script cannot count.
    partial = build(cache, 1290)
    (partial.parents[1] / "INSTALLATION_COMPLETE").unlink()
    other = build(cache, 1280)
    (other.parents[1] / ".langalpha-launcher").touch()
    build(cache, 1270).chmod(0o644)
    result = run()
    assert result.returncode == 127 and launcher_scripts.NO_OWN_BROWSER in result.stderr

    fallback = build(user, 1300)
    assert run().stdout.strip() == f"{fallback}:two words:*"
    older = build(cache, 999)
    carried = build(cache, 1243)
    assert run().stdout.strip() == f"{carried}:two words:*"
    # No timeout binary on PATH. Try older runtime builds in numeric order
    # before falling back to the user cache, even when it has a newer one.
    executable(carried, "exit 127")
    assert run().stdout.strip() == f"{older}:two words:*"
    executable(older, "exit 127")
    assert run().stdout.strip() == f"{fallback}:two words:*"
    executable(fallback, "exit 127")
    result = run()
    assert result.returncode == 127 and launcher_scripts.NO_OWN_BROWSER in result.stderr
    executable(fallback, "echo usable")
    executable(tools / "uname", "echo Darwin arm64")
    assert run().returncode == 127
    executable(tools / "chromium", "echo system")
    assert run().stdout.strip() == "system"


def test_launcher_edits_preserve_catalog_runtime_and_shared_helper_stamps(monkeypatch):
    profiles = (None, bootstrap.MINIMAL_GROUPS | {"browsing"})
    before = [(bootstrap.recipe_hash(g), bootstrap.recipe_hash(g, bundle="a" * 64)) for g in profiles]
    layers = [bootstrap.layer_hashes(g) for g in profiles]
    monkeypatch.setattr(launcher_scripts, "LAUNCHER", "another forwarding script")
    for groups, (catalog, runtime), layer in zip(profiles, before, layers, strict=True):
        assert bootstrap.recipe_hash(groups) == catalog
        assert bootstrap.recipe_hash(groups, bundle="a" * 64) == runtime
        assert bootstrap.layer_hashes(groups) == layer


@pytest.mark.parametrize("joining", [False, True])
def test_refresh_only_managed_scripts_and_retry_failed_writes(tmp_path, joining):
    runtime = tmp_path / bootstrap.RUNTIMES / "abcdefgh"
    computer = tmp_path / bootstrap.COMPUTERS / "mine"
    computer.mkdir(parents=True)
    sibling = computer.with_name("sibling")
    sibling.mkdir()
    (sibling / "runtime").write_text(runtime.name)
    record = computer / "runtime"
    if not joining:
        record.write_text(runtime.name)
    python = runtime / "venv/bin/python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\necho yes\n")
    python.chmod(0o755)
    (runtime / ".bootstrap").write_text(bootstrap.recipe_hash())
    layers = runtime / ".bootstrap.layers"
    layers.write_text(f"packages=keep\nbrowsers={bootstrap.layer_hashes()['browsers']}\n")

    def build(name, executable="chrome"):
        path = runtime / "ms-playwright" / name / "linux" / executable
        path.parent.mkdir(parents=True)
        path.write_text(launcher_scripts.SYSTEM_LAUNCHER)
        path.chmod(0o755)
        (path.parents[1] / ".langalpha-launcher").touch()
        return path

    old = build("chromium-1248")
    headless = build("chromium_headless_shell-1248", "chrome-headless-shell")
    complete = build("chromium-1243")
    (complete.parents[1] / "INSTALLATION_COMPLETE").touch()
    custom = build("chromium-1200")
    custom.write_text("user browser")
    original = launcher_scripts.SYSTEM_LAUNCHER.encode()
    modified = build("chromium-1201")
    modified.write_bytes(original + b"x")
    binary = build("chromium-1202")
    binary.write_bytes(original + b"\0")
    linked = build("chromium-1203")
    outside = tmp_path / "outside"
    linked.rename(outside)
    linked.symlink_to(outside)
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "cmp").write_text("#!/bin/sh\nexit 127\n")
    (tools / "cmp").chmod(0o755)

    def run(script, system="Linux"):
        return subprocess.check_output(
            ["bash", "-c", f'tmutil() {{ :; }}\nuname() {{ echo {system}; }}\n' + script],
            text=True, env={**os.environ, "HOME": str(tmp_path), "PATH": f"{tools}:/usr/bin:/bin"},
        ).strip()

    check = bootstrap.stamp_check_script("mine")
    if not joining:
        assert run(check, "Darwin") == "current"
        assert run(check) == "join"
    install = bootstrap.bootstrap_script(lock_wait_s=1, computer="mine", join_only=True)
    if not joining:
        import fcntl

        with (tmp_path / bootstrap.STATE_DIR / bootstrap.LOCK_FILE).open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            run(install)
            assert old.read_text() == launcher_scripts.SYSTEM_LAUNCHER
            assert run(check) == "join"
            # A real change still needs the lock, even on the old browser layer.
            (runtime / ".bootstrap").write_text("stale")
            with pytest.raises(subprocess.CalledProcessError) as busy:
                run(install)
            assert busy.value.returncode == 75
            (runtime / ".bootstrap").write_text(bootstrap.recipe_hash())
        # A denied glob looks empty. A healthy start must still leave
        # the old layer eligible for refresh once access returns.
        for directory in (runtime / "ms-playwright", old.parents[1]):
            for mode, access in ((0o300, os.R_OK), (0o600, os.X_OK)):
                directory.chmod(mode)
                try:
                    if os.access(directory, access):  # privileged test runner
                        continue
                    run(install)
                finally:
                    directory.chmod(0o700)
                assert old.read_text() == launcher_scripts.SYSTEM_LAUNCHER
                assert run(check) == "join"
        # Enumeration can fail after the permission checks at either level.
        scan = tools / "find"
        for name in ("ms-playwright", "chromium-1248"):
            scan.write_text(
                f'#!/bin/sh\ncase "$1" in */{name}) exit 1;; esac\nexec /usr/bin/find "$@"\n'
            )
            scan.chmod(0o755)
            run(install)
            assert old.read_text() == launcher_scripts.SYSTEM_LAUNCHER
            assert run(check) == "join"
        scan.unlink()
    failure = tools / "mktemp"
    failure.write_text("#!/bin/sh\nexit 1\n")
    failure.chmod(0o755)
    run(install)
    assert old.read_text() == launcher_scripts.SYSTEM_LAUNCHER
    assert run(check) == "join"
    failure.unlink()
    # Even if publication of the layer fails after the scripts have
    # changed, the existing runtime stays usable and the next start retries.
    blocked = runtime / ".bootstrap.layers.new"
    blocked.mkdir()
    run(install)
    assert run(check) == "join"
    blocked.rmdir()
    run(install)
    assert old.read_text() == headless.read_text() == launcher_scripts.LAUNCHER
    assert complete.read_text() == launcher_scripts.SYSTEM_LAUNCHER
    assert custom.read_text() == "user browser"
    assert modified.read_bytes() == original + b"x"
    assert binary.read_bytes() == original + b"\0"
    assert linked.is_symlink() and outside.read_bytes() == original
    assert record.read_text().strip() == runtime.name
    assert "packages=keep" in layers.read_text()
    assert run(check) == "current"


def test_busy_lock_defers_only_the_refresh_and_never_a_repair(tmp_path):
    import fcntl

    from src.config.ssh_release import RuntimeBundle

    plan = RuntimeBundle((), {}, groups=bootstrap.MINIMAL_GROUPS | {"browsing"})
    runtime = tmp_path / bootstrap.RUNTIMES / "abcdefgh"
    computer = tmp_path / bootstrap.COMPUTERS / "mine"
    computer.mkdir(parents=True)
    (computer / "runtime").write_text(runtime.name)
    # Make all health probes succeed so only the repair marker blocks reuse.
    for name in ("venv/bin/python", "bin/uv", "bin/uvx", "bin/rg"):
        tool = runtime / name
        tool.parent.mkdir(parents=True, exist_ok=True)
        tool.symlink_to("/usr/bin/true")
    (runtime / ".bootstrap").write_text(plan.fingerprint)
    (runtime / ".bootstrap.layers").write_text(f"browsers={bootstrap.layer_hashes(plan.groups)['browsers']}\n")
    script = bootstrap.bootstrap_script(lock_wait_s=0, computer="mine", plan=plan, join_only=True)

    def start(*options):
        return subprocess.run(
            ["bash", *options, "-c", "uname() { echo Linux; }\n" + script],
            env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}, timeout=5,
        ).returncode

    # A directory makes open fail even when the test runner is root.
    path = tmp_path / bootstrap.STATE_DIR / bootstrap.LOCK_FILE
    path.mkdir()
    assert start() == 0
    assert start("--posix") == 0
    assert "launcher=" not in (runtime / ".bootstrap.layers").read_text()
    repair = computer / bootstrap.REPAIR_REQUEST
    repair.touch()
    assert start() != 0
    assert start("--posix") != 0
    repair.unlink()
    path.rmdir()
    with path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert start() == 0
        # A sibling refreshed the shared runtime after our initial probe.
        with (runtime / ".bootstrap.layers").open("a") as layers:
            layers.write(f"launcher={bootstrap._hash(launcher_scripts.LAUNCHER)}\n")
        assert start() == 0
        (computer / bootstrap.REPAIR_REQUEST).touch()
        assert start() == 75
