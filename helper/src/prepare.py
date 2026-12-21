"""Offline package preparation embedded in the Linux helper, run by the active Python."""

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path.home() / ".langalpha"
DOWNLOADS = ROOT / "downloads"
RUNTIMES = ROOT / "runtime"


def check(condition):
    if not condition:
        raise ValueError("invalid or stale preparation")


def digest(path):
    if not path.is_file():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def wheels(directory, packs):
    """Accept the staged pack or only the selected, individually pinned wheels."""
    for pack, entries in packs.items():
        check(re.fullmatch("[a-f0-9]{64}", pack))
        archive = DOWNLOADS / (pack + ".tar.gz")
        for name, hashes in entries.items():
            check(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl", name))
            check(
                1 <= len(hashes) <= 2
                and all(re.fullmatch("[a-f0-9]{64}", h) for h in hashes)
            )
        if digest(archive) == pack:
            # A Full archive can be hundreds of MB. Read it once, in order.
            with tarfile.open(archive, "r|gz") as source:
                for member in source:
                    name = member.name.removeprefix("wheels/")
                    if name in entries and member.name == "wheels/" + name:
                        check(member.isfile())
                        with (
                            source.extractfile(member) as src,
                            (directory / name).open("xb") as dest,
                        ):
                            shutil.copyfileobj(src, dest)
            for name, hashes in entries.items():
                check(digest(directory / name) == hashes[0])
        else:
            for name, hashes in entries.items():
                path = directory / name
                for h in hashes:
                    wheel = DOWNLOADS / (h + ".whl")
                    if wheel.is_file():
                        shutil.copyfile(wheel, path)
                        if digest(path) == h:
                            break
                else:
                    raise ValueError("missing or damaged wheel")


def verify(plan, target):
    python = target / "venv/bin/python"
    env = dict(
        HOME=str(ROOT.parent), PATH="/usr/bin:/bin", UV_OFFLINE="1", UV_NO_CONFIG="1"
    )
    for binary, args in (
        ("rg", ["--version"]),
        ("uvx", ["--version"]),
        ("uv", ["pip", "check", "--python", python]),
    ):
        subprocess.run(
            [target / "bin" / binary, *args],
            env=env,
            stdout=subprocess.DEVNULL,
            check=True,
        )
    subprocess.run(
        [
            python,
            "-IB",
            "-c",
            """
import importlib, importlib.metadata, json, re, ssl, sys, venv
from pathlib import Path
def key(name):
    return re.sub(r"[-_.]+", "-", name.lower())
if sys.version_info[:2] != (3, 12) or sys.prefix == sys.base_prefix:
    sys.exit(1)
for name in sys.argv[1:]:
    importlib.import_module(name)
baseline = json.loads((Path(sys.prefix).parent / ".baseline.json").read_bytes())
installed = {key(p.name) for p in importlib.metadata.distributions() if p.name}
if any(key(p["name"]) not in installed for p in baseline):
    sys.exit(1)
""",
            *plan["imports"],
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        check=True,
    )


def unpack_tools(directory, expected):
    """Only use the pinned release, even if the active tools still run."""
    check(re.fullmatch("[a-f0-9]{64}", expected))
    archive = DOWNLOADS / (expected + ".tar.gz")
    check(digest(archive) == expected)
    directory.mkdir()
    with tarfile.open(archive, "r:gz") as source:
        for pack, names in (("uv.tgz", {"uv", "uvx"}), ("rg.tgz", {"rg"})):
            member = source.getmember(pack)
            check(member.isfile())
            with (
                source.extractfile(member) as stream,
                tarfile.open(fileobj=stream, mode="r|gz") as tools,
            ):
                for item in tools:
                    name = Path(item.name).name
                    if name in names:
                        check(item.isfile())
                        path = directory / name
                        with tools.extractfile(item) as src, path.open("xb") as dest:
                            shutil.copyfileobj(src, dest)
                        path.chmod(0o700)
                        names.remove(name)
            check(not names)


def install(plan, target):
    tools = target / "bin"
    unpack_tools(tools, plan["tools"])
    python = target / "venv/bin/python"
    with tempfile.TemporaryDirectory(dir=target, prefix=".install.") as work:
        wheels(Path(work), plan["packs"])
        env = dict(
            HOME=str(ROOT.parent),
            PATH="/usr/bin:/bin",
            UV_OFFLINE="1",
            UV_NO_CONFIG="1",
            UV_NO_CACHE="1",
            UV_NO_INDEX="1",
            UV_FIND_LINKS=work,
            UV_PYTHON_DOWNLOADS="never",
            UV_LINK_MODE="copy",
        )

        if plan.get("private_links"):
            # With --no-cache, uv unpacks into a temporary cache. Keep it
            # private on this filesystem so the venv can reuse those inodes.
            env.update(TMPDIR=work, UV_LINK_MODE="hardlink")

        def uv(*args):
            return subprocess.check_output(
                [tools / "uv", *args], env=env, stdin=subprocess.DEVNULL
            )

        uv("venv", "--seed", "--python", sys._base_executable, target / "venv")
        uv(
            "pip",
            "install",
            "--python",
            python,
            "--compile-bytecode",
            *plan["requirements"],
        )
        baseline = uv("pip", "list", "--format", "json", "--python", python)
        (target / ".baseline.json").write_bytes(baseline)

    verify(plan, target)
    receipt = plan["receipt"]
    installed = {key(row["name"]) for row in json.loads(baseline)}
    receipt["packages"] = [
        p for p in receipt["packages"] if key(p["name"]) in installed
    ]
    (target / ".installation.json").write_text(json.dumps(receipt))
    (target / ".bootstrap.layers").write_text(f"packages={plan['layer']}\n")


def key(name):
    return re.sub(r"[-_.]+", "-", name.lower())


def acquire(lock, seconds=1770):
    deadline = time.monotonic() + seconds
    while True:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= deadline:
                sys.exit(75)
            time.sleep(0.2)


def held_runtimes():
    """Match bootstrap's la_held, including the 24-hour lifetime of runtime.full."""
    held = set()
    cutoff = time.time() - 24 * 60 * 60
    for folder in (ROOT / "computers").iterdir():
        if not folder.is_dir():
            continue
        for name in ("runtime", "runtime.full"):
            record = folder / name
            try:
                if name == "runtime.full" and record.stat().st_mtime <= cutoff:
                    continue
                with record.open("rb") as stream:
                    held.add(os.fsdecode(stream.readline().strip()))
            except FileNotFoundError:
                pass
    sources = set()
    prefix = os.fsencode(f"from={RUNTIMES}/")
    for name in held:
        if not re.fullmatch("(prep-)?[a-zA-Z0-9]{8}", name):
            continue
        try:
            layers = (RUNTIMES / name / ".bootstrap.layers").read_bytes()
        except FileNotFoundError:
            continue
        for line in layers.splitlines():
            if line.startswith(prefix):
                sources.add(os.fsdecode(line[len(prefix) :]))
    return held | sources


def collect():
    """A failed cleanup must never prevent publication or undo a successful one."""
    try:
        held = held_runtimes()
    except OSError:
        return  # Cannot establish which directories are safe to remove.
    for candidate in RUNTIMES.glob("prep-????????"):
        if candidate.name in held or not re.fullmatch(
            "prep-[a-zA-Z0-9]{8}", candidate.name
        ):
            continue
        try:
            if candidate.is_symlink():
                continue
            marker = candidate / ".preparing"
            stamp = candidate / ".bootstrap"
            if stamp.exists():
                # A crash between verification and publication leaves a stamped orphan.
                stamp.replace(marker)
            if marker.exists():
                shutil.rmtree(candidate)
            else:
                # Killed between mktemp and the first write. Leave nonempty
                # unmarked directories from older installers alone.
                candidate.rmdir()
        except OSError:
            continue


def reusable(preferred, plan, *, pinned_only=False):
    """Match prepare-only joins, including a sibling that just released the lock."""
    for candidate in sorted(
        RUNTIMES.glob("prep-????????"), key=lambda p: p.name != preferred
    ):
        if pinned_only and candidate.name != preferred:
            continue
        if not re.fullmatch("prep-[a-zA-Z0-9]{8}", candidate.name):
            continue
        try:
            if candidate.is_symlink() or (candidate / ".carry-pending").exists():
                continue
            stamp = (candidate / ".bootstrap").read_text().strip()
            # Another computer can finish launchers between the backend's
            # join probe and this lock. Never write a final stamp ourselves.
            finished = plan.get("private_links") and stamp == plan["ready"]
            # A missed bootstrap join already ruled out ready environments
            # for this computer. Still allow a shared Python-only build.
            if finished and not plan.get("reuse_finished", True):
                continue
            if stamp != plan["target"] and not finished:
                continue
            if plan.get("private_links"):
                # A Python stage without the expected layer can never pass
                # finalization. Do not keep returning it on every retry.
                layers = (candidate / ".bootstrap.layers").read_text().splitlines()
                if f"packages={plan['layer']}" not in layers:
                    continue
                if finished and f"browsers={plan['browsers']}" not in layers:
                    continue
            verify(plan, candidate)
            return candidate
        except (OSError, UnicodeError, subprocess.CalledProcessError):
            continue
    return None


def validate(computer, previous, plan):
    check(plan["revision"] == 2)
    check(
        re.fullmatch("[a-f0-9]{32}", computer)
        and re.fullmatch("(prep-)?[a-zA-Z0-9]{8}", previous)
    )
    check(re.fullmatch("[a-f0-9]{32}", plan["operation"]))
    fields = ["source", "target", "layer"]
    if plan.get("private_links"):
        fields.extend(["ready", "browsers"])
    for field in fields:
        check(re.fullmatch("[a-f0-9]{16}", plan[field]))
    check(plan["source"] != plan["target"] and previous == plan["active"])
    version = r"(?:==|!=|~=|>=?|<=?)[\w.+-]+"
    check(
        plan["requirements"]
        and all(
            re.fullmatch(rf"\w[\w.-]*(\[[\w,-]+\])?({version}(,{version})*)?", p)
            for p in plan["requirements"]
        )
    )
    check(plan["imports"] and all(re.fullmatch(r"[\w.]+", p) for p in plan["imports"]))


def pin_version(record):
    """Match the backend probe. Publication replaces the record atomically."""
    try:
        pin = record.stat()
    except FileNotFoundError:
        return "-"
    return f"{pin.st_ino}:{pin.st_mtime_ns}"


def prepare(computer, previous, plan):
    validate(computer, previous, plan)
    active = RUNTIMES / previous
    folder = ROOT / "computers" / computer
    record = folder / "runtime.full"

    def unchanged():
        check((folder / "runtime").read_text().strip() == previous)
        check((active / ".bootstrap").read_text().strip() == plan["source"])
        check(not (folder / ".repair-runtime").exists())

    def publish(candidate):
        pending = record.with_suffix(".full.new")
        pending.write_text(candidate.name + "\n")
        pending.replace(record)

    with (ROOT / ".bootstrap.lock").open("a") as lock:
        acquire(lock)
        unchanged()
        preferred = record.read_text().strip() if record.is_file() else ""
        # A disconnected request can enter the lock after its successor.
        # Only acknowledge a matching replay. Let the current job reprobe
        # on contention without displacing the winner or collecting its files.
        changed = pin_version(record) != plan["pin"]
        candidate = reusable(preferred, plan, pinned_only=changed)
        if changed and not candidate:
            sys.exit(75)
        if candidate:
            unchanged()
            if changed:
                return preferred
            publish(candidate)
        else:
            # As in bootstrap, release our unusable pin before allocating
            # a replacement. A sibling may still hold the old directory.
            if re.fullmatch("prep-[a-zA-Z0-9]{8}", preferred) and (
                RUNTIMES / preferred / ".carry-pending"
            ).exists():
                record.unlink()
            collect()
            # Use the same ID grammar as the SSH collector. venv scripts contain absolute paths.
            name = subprocess.check_output(
                ["/usr/bin/mktemp", "-d", RUNTIMES / "prep-XXXXXXXX"], text=True
            ).strip()
            candidate = Path(name)
            try:
                marker = candidate / ".preparing"
                marker.write_text(plan["target"] + "\n")
                install(plan, candidate)
                unchanged()
                marker.replace(candidate / ".bootstrap")
                publish(candidate)
            except BaseException:
                shutil.rmtree(candidate, ignore_errors=True)
                raise
        collect()
        return candidate.name


if __name__ == "__main__":
    os.umask(0o077)
    raw = sys.stdin.buffer.read(262145)
    check(len(raw) <= 262144)
    request = json.loads(raw)
    prepared = prepare(*sys.argv[1:], request)
    print(request["operation"], request["target"], prepared)
