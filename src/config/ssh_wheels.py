"""Standalone stdlib code shared by the release builder and isolated Linux probe.

No imports from the target's packages. Only a release-matched inventory may
supply file paths, and only byte-identical normalized wheels enter the cache.
"""

import csv
import hashlib
import io
import itertools
import json
import sys
import os
import re
import shutil
import tempfile
import zipfile
from pathlib import Path


def sha(stream):
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def inventory(data, record):
    # Installers rewrite RECORD with launchers outside site-packages, pyc files
    # and installation metadata. Exclude those when comparing to a wheel.
    rows = []
    for name, digest, size in csv.reader(io.StringIO(data.decode())):
        if name == record or name.endswith(".pyc") or name.startswith("../"):
            continue
        if name.startswith(record[:-6]) and name.split("/")[-1] in {
            "INSTALLER",
            "REQUESTED",
            "direct_url.json",
            "uv_cache.json",
            "uv_build.json",
        }:
            continue
        if not digest or not size or name.startswith("/") or ".." in name.split("/"):
            raise ValueError("Unsupported wheel entry")
        rows.append((name, digest, size))
    out = io.StringIO()
    csv.writer(out).writerows(sorted(rows) + [(record, "", "")])
    return out.getvalue().encode()


def rebuild(out, record, rows, source, executable):
    # ZIP_STORED and fixed headers give the same bytes across zlib versions.
    with zipfile.ZipFile(out, "w") as archive:
        for name, _, size in csv.reader(io.StringIO(rows.decode())):
            if name == record:
                break
            info = zipfile.ZipInfo(name)
            info.external_attr = (0o100755 if executable(name) else 0o100644) << 16
            with source(name) as src, archive.open(info, "w") as dest:
                if isinstance(src, io.BufferedReader) and os.fstat(
                    src.fileno()
                ).st_size != int(size):
                    raise ValueError("Changed size")
                shutil.copyfileobj(src, dest, 1024 * 1024)
        archive.writestr(zipfile.ZipInfo(record), rows)
    out.seek(0)
    return sha(out)


def wheel_identity(path):
    """Pin both the cheap metadata match and the complete rebuilt archive."""
    with zipfile.ZipFile(path) as wheel, tempfile.TemporaryFile() as out:
        records = [n for n in wheel.namelist() if n.endswith(".dist-info/RECORD")]
        if len(records) != 1:
            return None
        record = records[0]
        try:
            rows = inventory(wheel.read(record), record)
        except ValueError:
            return None
        files = {name for name, _, _ in csv.reader(io.StringIO(rows.decode()))}
        if files != {n for n in wheel.namelist() if not n.endswith("/")}:
            return None
        digest = rebuild(
            out,
            record,
            rows,
            wheel.open,
            lambda n: wheel.getinfo(n).external_attr >> 16 & 0o111,
        )
        return [hashlib.sha256(rows).hexdigest(), digest]


def roots(home):
    for prefix in (
        home / ".langalpha/reuse-env",
        home / ".venv",
        home / "miniconda3",
        home / "anaconda3",
    ):
        yield from prefix.glob("lib/python3.*/site-packages")


def candidates(cache, sites, wheel):
    name, version, tags = wheel[:-4].split("-", 2)
    key = re.sub("[-_.]+", "-", name).lower()
    record = name + "-" + version + ".dist-info/RECORD"
    for root in cache.glob("uv/wheels-v*/pypi/" + key + "/" + version + "-" + tags):
        yield root, record
    for root in sites:
        yield root, record


def restore(cache, sites, wheel, identity, dest=None, rejected=None):
    for root, record in candidates(cache, sites, wheel):
        try:
            path = root / record
            if not path.is_file() or path.stat().st_size > 8_000_000:
                continue
            if rejected is not None:
                rejected[wheel] = str(root)
            rows = inventory(path.read_bytes(), record)
            if hashlib.sha256(rows).hexdigest() != identity[0]:
                continue
            if dest is None:
                return root

            def source(name):
                path = root / name
                if not path.is_file() or path.is_symlink():
                    raise ValueError("Missing file")
                return path.open("rb")

            fd, path = tempfile.mkstemp(dir=dest.parent)
            try:
                with os.fdopen(fd, "w+b") as tmp:
                    digest = rebuild(
                        tmp,
                        record,
                        rows,
                        source,
                        lambda n: (root / n).stat().st_mode & 0o111,
                    )
                if digest == identity[1]:
                    os.replace(path, dest)
                    return root
            finally:
                Path(path).unlink(missing_ok=True)
        except (OSError, ValueError, csv.Error):
            continue
    return False


def publish(src, dest, expected):
    fd, path = tempfile.mkstemp(dir=dest.parent)
    try:
        with os.fdopen(fd, "w+b") as out:
            shutil.copyfileobj(src, out, 1024 * 1024)
            out.seek(0)
            if sha(out) != expected:
                return False
        os.replace(path, dest)
        return True
    finally:
        Path(path).unlink(missing_ok=True)


def matches(path, size):
    try:
        return path.is_file() and path.stat().st_size == size
    except OSError:
        return False


def verified(path, digest):
    try:
        with path.open("rb") as stream:
            return sha(stream) == digest
    except OSError:
        return False


def available(path, size, digest, stage):
    return matches(path, size) and (not stage or verified(path, digest))


def discover(archives, wheels, stage=False, *, sources=None, rejected=None, reuse=True):
    """Read only during detection. During staging copy into our private cache."""
    home = Path.home()
    base = home / ".langalpha"
    cache = home / ".cache"
    dest = base / "downloads"
    if stage:
        dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    sources = {} if sources is None else sources
    rejected = {} if rejected is None else rejected
    found = set()
    sites = list(roots(home)) if wheels and reuse else []
    pending = {}
    for digest, size in archives.items():
        if available(dest / (digest + ".tar.gz"), size, digest, stage):
            found.add(digest)
            sources[digest] = str(dest / (digest + ".tar.gz"))
    if not wheels:
        return found
    for name, (digest, size, identity, pack) in wheels.items():
        if pack in found:
            continue
        target = dest / (digest + ".whl")
        if available(target, size, digest, stage):
            found.add(digest)
            sources[digest] = str(target)
            continue
        if not reuse:
            continue
        local = base / "wheels" / name
        if local.is_file():
            rejected[name] = str(local)
        if matches(local, size):
            try:
                with local.open("rb") as src:
                    if not stage or publish(src, target, digest):
                        found.add(digest)
                        sources[digest] = str(local)
                        continue
            except OSError:
                pass
        pending.setdefault(size, {})[digest] = (name, identity)
    # pip cache bodies have opaque names. Hash only exact length candidates.
    for pattern in ("pip/http-v2/*/*/*/*/*/*.body", "pip/wheels/*/*/*/*/*.whl"):
        if not pending:
            break
        for path in itertools.islice(cache.glob(pattern), 5000):
            try:
                size = path.stat().st_size
                if size not in pending or not path.is_file():
                    continue
                with path.open("rb") as src:
                    digest = sha(src)
                    if digest not in pending[size]:
                        continue
                    src.seek(0)
                    if stage and not publish(src, dest / (digest + ".whl"), digest):
                        continue
                found.add(digest)
                sources[digest] = str(path)
                del pending[size][digest]
                if not pending[size]:
                    del pending[size]
                if not pending:
                    break
            except OSError:
                continue
    for group in pending.values():
        for digest, (name, identity) in group.items():
            if not identity:
                continue
            target = dest / (identity[1] + ".whl")
            cached = verified(target, identity[1]) if stage else target.is_file()
            source = target if cached else restore(cache, sites, name, identity, target if stage else None, rejected)
            if source:
                sources[digest] = str(source)
                found.add(digest)
    for name, (digest, *_) in wheels.items():
        if digest in found:
            rejected.pop(name, None)
    return found


if __name__ == "__main__":
    request = json.load(sys.stdin)
    sources, rejected = {}, {}
    found = discover(request["archives"], request["wheels"], stage=request["stage"],
                     sources=sources, rejected=rejected, reuse=request.get("reuse", True))
    print(json.dumps([sources, rejected] if request.get("details") else sorted(found)))
