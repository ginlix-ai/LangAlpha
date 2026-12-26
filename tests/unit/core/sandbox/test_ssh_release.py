"""Run the same staging and package source scripts a real SSH login sees."""

import asyncio
import hashlib
import os
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers._ssh_shell import env_file
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.providers._ssh_installer import RuntimeInstaller
from src.config.ssh_release import (
    Artifact,
    RuntimeBundle,
    RuntimeChoice,
    runtime_release,
)


@pytest.mark.asyncio
async def test_copy_verify_and_reuse(tmp_path):
    digest = hashlib.sha256(b"runtime").hexdigest()
    src = tmp_path / f"{digest}.tar.gz"
    artifact = Artifact(digest, src, "")
    cache = tmp_path / ".langalpha/downloads"

    async def run(link, script, *, timeout):
        return subprocess.check_output(
            ["bash", "-c", script], text=True, env={**os.environ, "HOME": str(tmp_path)}
        )

    async def upload(local, remote, *, timeout):
        from shutil import copyfile

        copyfile(local, remote)

    link = SimpleNamespace(upload=AsyncMock(side_effect=upload))
    runtime = SimpleNamespace(_home=lambda link: str(tmp_path), _run_transfer=run)
    with pytest.raises(SSHConnectError) as error:
        await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    assert error.value.code == "runtime_unavailable"
    assert src.name in error.value.for_owner
    assert str(tmp_path) not in error.value.for_owner
    src.write_bytes(b"wrong")
    with pytest.raises(SSHConnectError, match="checksum mismatch"):
        await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    assert not list(cache.iterdir())
    src.write_bytes(b"runtime")
    (cache / src.name).mkdir()
    with pytest.raises(subprocess.CalledProcessError):
        await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    (cache / src.name).rmdir()

    # A sibling can fail after upload but before verification starts.
    async def cancel_after_upload(*args, **kwargs):
        await upload(*args, **kwargs)
        raise asyncio.CancelledError

    link.upload.side_effect = cancel_after_upload
    with pytest.raises(asyncio.CancelledError):
        await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    assert not list(cache.iterdir())
    link.upload.side_effect = upload
    link.upload.reset_mock()
    abandoned = cache / (src.name + "." + "a" * 24)
    active = cache / (src.name + "." + "b" * 24)
    abandoned.touch()
    os.utime(abandoned, (1, 1))
    active.touch()
    await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    assert not abandoned.exists() and active.exists()
    src.unlink()
    await RuntimeInstaller(runtime, link, 10).transfer(artifact)
    assert link.upload.await_count == 1
    assert (cache / src.name).read_bytes() == b"runtime"
    assert bootstrap.recipe_hash(bundle=digest) != bootstrap.recipe_hash()


def test_package_sources_are_data_and_computer_overrides_machine(tmp_path):
    base = tmp_path / ".langalpha"
    computer = base / "computers/test"
    computer.mkdir(parents=True)
    (base / "python-index").write_text("https://one.example/simple")
    (computer / "python-index").write_text("https://two.example/simple\n")
    (base / "npm-registry").write_text("https://npm.example/")
    (computer / "npm-registry").write_text(
        f"https://example/$(touch {tmp_path}/executed)"
    )
    script = env_file({}, str(tmp_path), "/root", "test")
    script += 'echo "$UV_DEFAULT_INDEX $PIP_INDEX_URL $npm_config_registry"'
    result = subprocess.check_output(["bash", "-eu", "-c", script], text=True)
    assert (
        result.strip()
        == "https://two.example/simple https://two.example/simple https://npm.example/"
    )
    assert not (tmp_path / "executed").exists()


def test_profiles_share_packs_and_require_opt_in(tmp_path, monkeypatch):
    import json
    from src.config.ssh_release import profiles_available
    from harness.config.core import SSHConfig

    settings = SSHConfig()
    assert settings.runtime_profile == "full" and not settings.reuse_dependencies
    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    manifest = tmp_path / "linux-aarch64.json"

    assert runtime_release("arm64") is None
    manifest.write_text(
        json.dumps({"recipe": bootstrap.recipe_hash(), "runtime": "a" * 64})
    )
    assert runtime_release("arm64").runtime == "a" * 64
    assert not profiles_available("Linux", "arm64")
    data = dict(
        tools="a" * 64,
        python="b" * 64,
        minimal="c" * 64,
        extra="d" * 64,
        recipe=bootstrap.recipe_hash(),
        minimal_recipe=bootstrap.recipe_hash(bootstrap.MINIMAL_GROUPS),
        full_only_imports=["pandas"],
        wheels={
            "minimal": {"mcp-2-py3-none-any.whl": "e" * 64},
            "extra": {"pandas-3-py3-none-any.whl": "f" * 64},
        },
    )
    data["sizes"] = {k * 64: 10 for k in "abcdef"}
    manifest.write_text(json.dumps({**data, "recipe": "stale"}))
    assert not profiles_available("Linux", "arm64")
    with pytest.raises(ValueError, match="Rebuild"):
        runtime_release("arm64")
    manifest.write_text(json.dumps({**data, "minimal_recipe": "stale"}))
    assert not profiles_available("Linux", "arm64")
    manifest.write_text(json.dumps(data))
    assert profiles_available("Linux", "arm64")
    assert not profiles_available("Darwin", "arm64")
    release = runtime_release("arm64")

    def select(minimal=False, reuse=False, system=False):
        return release.plan(
            RuntimeChoice("minimal" if minimal else "full", reuse), system_python=system
        )

    full, mini = select(), select(minimal=True)
    assert len(full.archives) == 4 and mini.archives == full.archives[:3]
    assert not full.wheels and not mini.wheels
    assert mini.legacy_baseline == ("pandas",)
    assert select(system=True) == full
    host = select(minimal=True, reuse=True, system=True)
    assert host.archives == (full.archives[0], full.archives[2])
    assert (
        len(
            {
                full.digest,
                mini.digest,
                host.digest,
                select(minimal=True, reuse=True).digest,
            }
        )
        == 4
    )
    with pytest.raises(ValueError, match="Unsupported"):
        release.plan(RuntimeChoice("minimal", False, ("images",)), system_python=True)
    data["wheels"]["minimal"]["../bad.whl"] = "e" * 64
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        runtime_release("arm64")


@pytest.mark.asyncio
async def test_stage_only_the_missing_wheels_and_leave_originals_alone(tmp_path):

    def artifact(content, ext):
        digest = hashlib.sha256(content).hexdigest()
        return Artifact(digest, tmp_path / f"{digest}.{ext}", "", len(content))

    pack = artifact(b"archive of both wheels", "tar.gz")
    good = artifact(b"good", "whl")
    bad = artifact(b"expected", "whl")
    folder = tmp_path / ".langalpha/wheels"
    folder.mkdir(parents=True)
    (folder / "good.whl").write_bytes(b"good")
    (folder / "bad.whl").write_bytes(b"invalid")
    plan = RuntimeBundle(
        (pack,), {pack.digest: {"good.whl": good, "bad.whl": bad}}, reuse=True
    )

    async def run(link, script, *, timeout):
        return subprocess.check_output(
            ["bash", "-c", script], text=True, env={**os.environ, "HOME": str(tmp_path)}
        )

    installer = RuntimeInstaller(SimpleNamespace(_run_transfer=run, id="c1"), None, 30)
    installer.transfer = AsyncMock(return_value="ready")
    await installer.stage(plan)
    installer.transfer.assert_awaited_once_with(bad)
    assert (folder / "bad.whl").read_bytes() == b"invalid"
    assert (folder.parent / "downloads" / good.path.name).read_bytes() == b"good"


def test_archive_or_individual_estimate_and_shared_runtime(tmp_path, monkeypatch):
    import json
    from harness.core.sandbox.providers._ssh_preflight import estimate

    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    tools, python, mini, extra, core, big, small = (c * 64 for c in "abcdef0")
    data = dict(
        tools=tools,
        python=python,
        minimal=mini,
        extra=extra,
        recipe=bootstrap.recipe_hash(),
        minimal_recipe=bootstrap.recipe_hash(bootstrap.MINIMAL_GROUPS),
        full_only_imports=["pandas"],
        wheels={
            "minimal": {"mcp-2-py3-none-any.whl": core},
            "extra": {"big-3-py3-none-any.whl": big, "small-1-py3-none-any.whl": small},
        },
        sizes={
            tools: 20,
            python: 37,
            mini: 17,
            extra: 445,
            core: 17,
            big: 440,
            small: 5,
        },
    )
    (tmp_path / "linux-x86_64.json").write_text(json.dumps(data))
    plan = runtime_release("x86_64")
    result = estimate(plan, {tools, big}, True)
    assert result["minimal"] == dict(download_bytes=54, reuse_bytes=17, matches=0)
    assert result["full"] == dict(download_bytes=499, reuse_bytes=22, matches=1)
    reuse = plan.plan(RuntimeChoice("minimal", True), system_python=True)
    stamp = bootstrap.recipe_hash(bootstrap.MINIMAL_GROUPS, bundle=reuse.digest)
    result = estimate(plan, {mini, stamp}, True)
    assert result["minimal"]["reuse_bytes"] == 0
    assert result["full"]["reuse_bytes"] == 465
    assert result["minimal"]["download_bytes"] == 57


@pytest.mark.asyncio
async def test_preflight_timeout_is_optional(tmp_path, monkeypatch):
    import json
    from harness.core.sandbox.providers._ssh_preflight import preflight

    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    manifest = dict(
        tools="a" * 64,
        python="b" * 64,
        minimal="c" * 64,
        extra="d" * 64,
        recipe=bootstrap.recipe_hash(),
        minimal_recipe=bootstrap.recipe_hash(bootstrap.MINIMAL_GROUPS),
        full_only_imports=["pandas"],
        wheels={
            "minimal": {"mcp-2-py3-none-any.whl": "e" * 64},
            "extra": {"pandas-3-py3-none-any.whl": "f" * 64},
        },
        sizes={k * 64: 123 for k in "abcdef"},
    )
    (tmp_path / "linux-x86_64.json").write_text(json.dumps(manifest))
    link = SimpleNamespace(run=AsyncMock(side_effect=TimeoutError))
    assert await preflight(link, "x86_64") is None
    link.run.assert_awaited_once()
    link.run = AsyncMock(
        return_value=SimpleNamespace(exit_code=0, stdout=b"yes\ninventory\n[]\n")
    )
    result = await preflight(link, "x86_64")
    assert result["system_python"]
    assert result["minimal"]["reuse_bytes"] == 246


@pytest.mark.parametrize("kind", ["uv", "venv", "conda", "pip"])
def test_detect_is_read_only_and_corrupt_inputs_are_never_published(
    tmp_path, monkeypatch, kind
):
    import zipfile
    from src.config.ssh_wheels import discover, wheel_identity

    monkeypatch.setenv("HOME", str(tmp_path))
    name = "demo-1-py3-none-any.whl"
    wheel = tmp_path / name
    with zipfile.ZipFile(wheel, "w") as z:
        z.writestr("demo.py", b"ok")
        z.writestr(
            "demo-1.dist-info/RECORD",
            "demo.py,sha256=demo,2\ndemo-1.dist-info/RECORD,,\n",
        )
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    identity = wheel_identity(wheel)
    inputs = {name: (digest, wheel.stat().st_size, identity, "pack")}
    cache = tmp_path / ".langalpha/downloads"
    if kind == "pip":
        source = tmp_path / ".cache/pip/http-v2/a/b/c/d/e/cache.body"
        source.parent.mkdir(parents=True)
        source.write_bytes(wheel.read_bytes())
    else:
        folder = (
            tmp_path
            / {
                "uv": ".cache/uv/wheels-v8/pypi/demo/1-py3-none-any",
                "venv": ".venv/lib/python3.12/site-packages",
                "conda": "miniconda3/lib/python3.12/site-packages",
            }[kind]
        )
        with zipfile.ZipFile(wheel) as z:
            z.extractall(folder)
        source = folder / "demo.py"
    assert discover({}, inputs) == {digest}
    assert not cache.exists()
    original = source.read_bytes()
    source.write_bytes(b"!" * len(original))
    assert discover({}, inputs, stage=True) == set()
    assert not list(cache.iterdir())
    source.write_bytes(original)
    assert discover({}, inputs, stage=True) == {digest}
    assert source.read_bytes() == original
    expected = digest if kind == "pip" else identity[1]
    assert (
        hashlib.sha256((cache / f"{expected}.whl").read_bytes()).hexdigest() == expected
    )


@pytest.mark.asyncio
async def test_runtime_progress_counts_only_verified_reuse(tmp_path):

    cache = tmp_path / ".langalpha/downloads"
    cache.mkdir(parents=True)
    packs = []
    for content, count in [(b"minimal", 50), (b"extra", 125)]:
        digest = hashlib.sha256(content).hexdigest()
        path = tmp_path / f"{digest}.tar.gz"
        path.write_bytes(content)
        (cache / path.name).write_bytes(content if count == 50 else b"wrong")
        packs.append(Artifact(digest, path, "", len(content), packages=count))

    async def run(link, script, *, timeout):
        return subprocess.check_output(
            ["bash", "-c", script], text=True, env={**os.environ, "HOME": str(tmp_path)}
        )

    async def upload(local, remote, *, timeout):
        from shutil import copyfile

        copyfile(local, remote)

    class Runtime:
        id = "c1"
        _run_transfer = staticmethod(run)
        _home = staticmethod(lambda _: str(tmp_path))

    report = AsyncMock()
    installer = RuntimeInstaller(Runtime(), SimpleNamespace(upload=upload), 30, report)
    await installer.stage(RuntimeBundle(tuple(packs), {}))
    frames = [call.args[0] for call in report.await_args_list]
    assert frames[0]["phase"] == "checking"
    assert frames[1] == {
        "phase": "downloading",
        "reused": 50,
        "downloaded": 0,
        "total": 5,
    }
    assert frames[-1] == {
        "phase": "installing",
        "reused": 50,
        "downloaded": 5,
        "total": 5,
    }


def test_catalog_reads_native_and_relocated_imports_without_loading_them(tmp_path):
    import zipfile

    from scripts.linux_release import wheel_imports

    wheel = tmp_path / "different_distribution_name.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        for path in (
            "cv2.abi3.so",
            "PIL/Image.py",
            "pkg.data/purelib/jinja2/__init__.py",
            "pkg.data/platlib/pyarrow/lib.so",
            "pkg.dist-info/metadata.py",
            "tests/test.py",
        ):
            archive.writestr(path, b"")
    assert wheel_imports(wheel) == {"cv2", "PIL", "jinja2", "pyarrow"}


@pytest.mark.parametrize("pending_browser", [False, True])
def test_failed_carry_disqualifies_prepared_runtime(tmp_path, pending_browser):
    plan = RuntimeBundle((Artifact("0" * 64, tmp_path / "missing.tar.gz", ""),), {})
    record = tmp_path / bootstrap.COMPUTERS / "c1" / bootstrap.RUNTIME_RECORD
    record.parent.mkdir(parents=True)
    record.write_text("abcdefgh\n")
    target = tmp_path / bootstrap.RUNTIMES / "prep-12345678"
    record.with_suffix(".full").write_text(target.name + "\n")
    for root in (target, target.parent / "abcdefgh"):
        (root / "venv/bin").mkdir(parents=True)
        (root / "venv/bin/python").symlink_to("/usr/bin/true")
    (target / "bin").mkdir()
    for tool in ("uvx", "rg"):
        (target / "bin" / tool).symlink_to("/usr/bin/true")
    uv = target / "bin/uv"
    uv.write_text('#!/bin/sh\ntest "$1" = --version\n')  # Fail during carry.
    uv.chmod(0o755)
    if pending_browser:
        (target / ".bootstrap.layers").write_text(f"pending_browser={plan.fingerprint}\n")
    else:
        (target / ".bootstrap").write_text(plan.fingerprint + "\n")
    env = {**os.environ, "HOME": str(tmp_path)}
    check = bootstrap.stamp_check_script("c1", bundle=plan.digest, check_shared=True)
    join = bootstrap.bootstrap_script(lock_wait_s=1, computer="c1", plan=plan, join_only=True)
    assert subprocess.check_output(["bash", "-c", check], env=env).strip() == b"join"
    assert subprocess.run(["bash", "-c", join], env=env).returncode == 1
    assert record.read_text() == "abcdefgh\n"
    assert subprocess.check_output(["bash", "-c", check], env=env).strip() == b"stale"
    assert subprocess.run(["bash", "-c", join], env=env).returncode == bootstrap.JOIN_MISSED


def test_failed_install_discards_only_its_new_runtime(tmp_path):
    previous = tmp_path / bootstrap.RUNTIMES / "abcdefgh"
    previous.mkdir(parents=True)
    (previous.parent / "orphan01").mkdir()
    record = tmp_path / bootstrap.COMPUTERS / "c1" / bootstrap.RUNTIME_RECORD
    record.parent.mkdir(parents=True)
    record.write_text("abcdefgh\n")
    plan = RuntimeBundle((Artifact("0" * 64, tmp_path / "missing.tar.gz", ""),), {})
    script = bootstrap.bootstrap_script(lock_wait_s=1, computer="c1", plan=plan)
    result = subprocess.run(
        ["bash"],
        input=script,
        text=True,
        capture_output=True,
        env={**os.environ, "HOME": str(tmp_path)},
    )
    assert result.returncode != 0
    assert "0" * 64 in result.stderr
    assert record.read_text() == "abcdefgh\n"
    assert list(previous.parent.iterdir()) == [previous]


@pytest.mark.asyncio
async def test_transfer_uses_command_slot_and_reports_nonzero_exit():
    from harness.core.sandbox.providers.ssh_runtime import SSHRuntime
    from harness.core.sandbox.providers._script_run import ScriptResult

    runtime = SSHRuntime(
        target=SimpleNamespace(host="fixture"),
        sandbox_id="computer",
        working_dir="/workspace",
        load_key=AsyncMock(),
        bootstrap_timeout=60,
    )
    link = SimpleNamespace(
        run=AsyncMock(return_value=ScriptResult(1, b"", b"failed to copy"))
    )
    with pytest.raises(RuntimeError, match="failed to copy"):
        await runtime._run_transfer(link, "stage", timeout=60)
    link.run.assert_awaited_once_with("stage", timeout=60, root=False, long=True)


@pytest.mark.parametrize("browser", ["", "ready"])
def test_failed_stamp_write_stops_publication(tmp_path, browser):
    (tmp_path / ".bootstrap.new").mkdir()
    result = subprocess.run(
        [
            "bash",
            "-ec",
            f"""R=$1
current() {{ return 0; }}
{bootstrap._stamp("complete", browser)}
touch "$R/published"
""",
            "bash",
            str(tmp_path),
        ],
        capture_output=True,
    )
    assert result.returncode != 0
    assert not (tmp_path / "published").exists()


def test_a_stamp_needs_a_working_environment_and_cannot_override_repair(tmp_path):
    computer = tmp_path / bootstrap.COMPUTERS / "computer"
    computer.mkdir(parents=True)
    root = tmp_path / bootstrap.RUNTIMES / "abcdefgh"
    (root / "bin").mkdir(parents=True)
    for tool in ("uv", "uvx", "rg"):
        (root / "bin" / tool).symlink_to("/usr/bin/true")
    python = root / "venv/bin/python"
    python.parent.mkdir(parents=True)
    groups = bootstrap.MINIMAL_GROUPS
    (computer / bootstrap.RUNTIME_RECORD).write_text(root.name + "\n")
    (root / bootstrap.STAMP_FILE).write_text(bootstrap.recipe_hash(groups) + "\n")
    script = bootstrap.stamp_check_script("computer", groups, check_shared=True)

    def state():
        return subprocess.check_output(
            ["bash", "-c", script], text=True, env={**os.environ, "HOME": str(tmp_path)}
        ).strip()

    assert state() == "stale"
    python.write_text('#!/bin/sh\ncase "$*" in *mcp*) exit 1;; esac\n')
    python.chmod(0o755)
    assert state() == "stale"
    python.write_text("#!/bin/sh\nexit 0\n")
    assert state() == "current"
    (root / "bin/uvx").unlink()
    assert state() == "stale"
    (root / "bin/uvx").symlink_to("/usr/bin/true")
    (computer / bootstrap.REPAIR_REQUEST).touch()
    assert state() == "repair"


def test_check_only_reports_a_complete_verified_publication(tmp_path):
    import json
    from harness.core.sandbox.providers._ssh_health import files_ok
    from harness.core.sandbox._shared import _hash_dict

    internal = tmp_path / "_internal"
    launcher = internal / "src/la/bin/agent-browser"
    launcher.parent.mkdir(parents=True)
    launcher.write_bytes(b"good")
    launcher.chmod(0o755)
    name = "la/bin/agent-browser"
    digest = hashlib.sha256(launcher.read_bytes()).hexdigest()
    version = _hash_dict({name: digest})
    module = {"files": {name: digest}, "version": version}
    (internal / ".sandbox_manifest.json").write_text(json.dumps({"modules": {"internal_packages": module}}))
    stamp = internal / ".package-version"

    def check():
        return files_ok(tmp_path, {"_internal/src/" + name: (digest, 0o755)}, version)

    stamp.write_text(":inprogress")
    assert not check()
    stamp.write_text(version + ":published")
    assert check()
    launcher.chmod(0o600)
    assert not check()
    launcher.chmod(0o755)
    launcher.write_bytes(b"bad")
    assert not check()


def test_one_small_hit_cannot_turn_a_pack_into_many_larger_downloads(tmp_path):
    pack = Artifact("pack", tmp_path / "pack", "", 466_360_855)
    wheels = {str(i): Artifact(str(i), tmp_path / str(i), "", 3_803_048) for i in range(125)}
    plan = RuntimeBundle((pack,), {"pack": wheels}, reuse=True)
    assert plan.transfers({"0"}).download_bytes == pack.size
    assert plan.transfers(set(wheels)).download_bytes == 0
    assert plan.transfers(set(wheels) - {"1"}).download_bytes == wheels["1"].size
    assert plan.transfers({"pack"}).download_bytes == 0


@pytest.mark.asyncio
async def test_browser_stage_requires_matching_platform_pins(tmp_path):
    installer = RuntimeInstaller(SimpleNamespace(), None, 30)
    installer.transfer = AsyncMock()
    release = SimpleNamespace(
        browser={"agent-browser": "a" * 64, "pyav": "b" * 64}, directory=tmp_path, mirror=""
    )
    await installer.stage_browser(release, {"agent-browser": "c" * 64})
    installer.transfer.assert_not_awaited()
    await installer.stage_browser(release, {"pyav": "b" * 64})
    installer.transfer.assert_awaited_once()
    assert installer.transfer.await_args.args[0].path == tmp_path / ("b" * 64 + ".whl")


@pytest.mark.asyncio
async def test_repair_requires_verified_assets_and_cannot_clear_a_newer_request(tmp_path):
    from harness.core.sandbox.providers.ssh_runtime import SSHRuntime

    marker = tmp_path / bootstrap.REPAIR_ASSETS
    marker.write_text("original")
    (tmp_path / bootstrap.STATE_DIR).mkdir()
    runtime = object.__new__(SSHRuntime)
    runtime._link = AsyncMock(return_value=object())
    runtime._dir = lambda link: str(tmp_path)
    report = dict(python=True, tools=True, packages=True, files=False, browser=False)
    runtime.check_installation = AsyncMock(return_value=report)

    async def run(link, command):
        subprocess.run(["bash", "-c", command], check=True, env={**os.environ, "HOME": str(tmp_path)})

    runtime._run = run
    await runtime.finish_asset_repair("original", tmp_path)
    runtime.check_installation.assert_awaited_once_with(tmp_path)
    assert not marker.exists()
    assert marker.with_suffix(".failed").read_text() == "original"
    report["files"] = True
    marker.write_text("new")
    await runtime.finish_asset_repair("original")
    assert marker.read_text() == "new"
    await runtime.finish_asset_repair("new")
    assert not marker.exists()


def test_custom_groups_share_wheels_and_report_the_source_actually_used(tmp_path):
    from src.config.ssh_release import LinuxRelease
    from harness.core.sandbox.providers._ssh_report import transfer_report

    tools, python, minimal, extra, core, shared, images, unused = [c * 64 for c in "abcdef01"]
    common = "numpy-2-py3-none-any.whl"
    photo = "pillow-9-py3-none-any.whl"
    release = LinuxRelease(
        directory=tmp_path, mirror="", tools=tools, python=python, minimal=minimal, extra=extra,
        wheels={"minimal": {"mcp-2-py3-none-any.whl": core},
                "extra": {common: shared, photo: images, "pypdf-7-py3-none-any.whl": unused}},
        sizes={tools: 2, python: 3, minimal: 4, extra: 22, shared: 5, images: 6, unused: 11},
        options={"images": [photo, common], "analysis": [common]},
    )
    choice = RuntimeChoice("minimal", False, ("analysis", "images"))
    plan = release.plan(choice, system_python=True)
    assert not plan.system_python
    assert [a.digest for a in plan.transfers(set()).files] == [tools, python, minimal, shared, images]
    assert plan.fingerprint != release.plan(RuntimeChoice("minimal", False, ("analysis",)), system_python=True).fingerprint
    cached = plan.transfers({minimal, tools, python, shared})
    assert cached.download_bytes == 6
    assert cached.reused == 2
    report = transfer_report(release, choice, plan, {minimal: "/cache/base", shared: "/cache/numpy"},
                             {photo: "/bad/pillow"}, cached.download_bytes)
    assert report["saved"] == 14
    assert [p["source"] for p in report["packages"]] == ["/cache/base", "/cache/numpy", None]
    assert report["packages"][-1]["rejected"] == "/bad/pillow"
    assert plan.transfers({minimal, tools, python, extra}).download_bytes == 0

def test_full_verification_includes_every_optional_group():
    from harness.core.sandbox.providers._ssh_packages import OPTIONS, runtime_probe

    full = runtime_probe(minimal=False)
    assert all(", ".join(group.imports) in full for group in OPTIONS.values())
    assert "cv2" not in runtime_probe(minimal=True)
    assert "cv2" not in runtime_probe(minimal=False, thorough=False)


@pytest.mark.asyncio
async def test_one_snapshot_reads_the_exact_receipt_and_repair_token(tmp_path):
    from harness.core.sandbox.providers.ssh_runtime import SSHRuntime

    runtime = object.__new__(SSHRuntime)
    runtime._link = AsyncMock(return_value=object())
    runtime._dir = lambda link: str(tmp_path)
    runtime._run = AsyncMock(side_effect=lambda link, cmd: subprocess.check_output(["bash", "-c", cmd], text=True))
    receipt = tmp_path / "version"
    receipt.write_bytes(b"a" * 64 + b":~" + b"b" * 32)
    (tmp_path / bootstrap.REPAIR_ASSETS).write_text("token")
    assert await runtime.asset_state(str(receipt), 98) == (receipt.read_bytes(), "token")
    runtime._run.assert_awaited_once()
    assert await runtime.asset_state(str(receipt), 97) == (b"", "token")


@pytest.mark.parametrize("damage", ["interpreter", "baseline"])
@pytest.mark.parametrize("shared", [False, True])
def test_repair_protects_unreadable_packages_from_gc(tmp_path, damage, shared):
    import sys
    from harness.core.sandbox.providers._ssh_carry import carry_script

    old = tmp_path / "runtime/abcdefgh"
    new = tmp_path / "replacement"
    for runtime in (old, new):
        (runtime / "venv/bin").mkdir(parents=True)
        (runtime / "venv/bin/python").symlink_to(sys.executable)
    if shared:
        sibling = tmp_path / "computers/sibling/runtime"
        sibling.parent.mkdir(parents=True)
        sibling.write_text(old.name + "\n")
    (old / "user-package").write_text("recover me")
    if damage == "interpreter":
        (old / "venv/bin/python").unlink()
    else:
        (old / ".baseline.json").write_text("[")
    (new / "bin").mkdir()
    uv = new / "bin/uv"
    uv.write_text("#!/bin/sh\necho '[]'\n")
    uv.chmod(0o755)
    script = (bootstrap.GC_SH + carry_script(SimpleNamespace(legacy_baseline=[]), "stamp") + """
set -eu
L=$1
trash() { :; }
drop() { rm -rf "$1"; }
gone() { :; }
carry "$2" "$3"
test -f "$2".unreadable.*/user-package
la_gc "$L"
if [ -f "$L/computers/sibling/runtime" ]; then
  test -f "$2/user-package"
  rm "$L/computers/sibling/runtime"
  la_gc "$L"
fi
""")
    subprocess.run(["sh", "-c", script, "sh", tmp_path, old, new], check=True)
    assert not old.exists()
    assert [file.read_text() for file in old.parent.glob("abcdefgh.unreadable*/user-package")] == ["recover me"]


@pytest.mark.asyncio
async def test_optional_video_failure_does_not_cancel_engine(tmp_path):
    installer = RuntimeInstaller(SimpleNamespace(), None, 30)
    release = SimpleNamespace(browser={"agent-browser": "a", "pyav": "b"}, directory=tmp_path, mirror="")
    video_failed = asyncio.Event()
    completed = []

    async def transfer(artifact):
        if artifact.path.suffix == ".whl":
            video_failed.set()
            raise OSError("video offline")
        await video_failed.wait()
        await asyncio.sleep(0)
        completed.append(artifact.path.name)

    installer.transfer = transfer
    await installer.stage_browser(release, release.browser)
    assert completed == ["a.bin"]
