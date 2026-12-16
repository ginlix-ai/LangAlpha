"""Read-only SSH diagnostics. The remote probe needs only the standard library."""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import stat
import sys
import zlib


def files_ok(root: Path, entries: dict, version: str) -> bool:
    internal = root / "_internal"
    stamp = internal / ".package-version"
    before = stamp.read_bytes()
    manifest = json.loads((internal / ".sandbox_manifest.json").read_bytes())
    module = manifest["modules"]["internal_packages"]
    if (
        not entries
        or version != module["version"]
        or before.partition(b":")[0] != version.encode()
    ):
        return False
    if len(module["files"]) != len(entries):
        return False
    for name, (digest, mode) in entries.items():
        path = root / name
        if module["files"].get(str(path.relative_to(internal / "src"))) != digest:
            return False
        if (
            path.resolve() != path
            or not path.is_file()
            or stat.S_IMODE(path.stat().st_mode) != mode
        ):
            return False
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            return False
    return before == stamp.read_bytes()


def check_files(encoded: str) -> None:
    root = Path.cwd()
    entries, version = json.loads(zlib.decompress(base64.b64decode(encoded)))
    try:
        if not files_ok(root, entries, version):
            return
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError):
        # Missing, unreadable or malformed metadata needs a fresh sync.
        return
    print("files", flush=True)
    # Only import managed code after verification. Browser discovery owns
    # the rules for Chrome launchers and the host record.
    sys.path.insert(0, str(root / "_internal/src"))
    from browser_runtime import install

    if install.installation_status() == "ready":
        print("browser")


def diagnostic_script(config_dir: Path | None = None) -> str:
    from .._shared import _hash_dict, _internal_package_uploads, package_source_root
    from ..asset_batch import package_entries
    from .ssh import SSHProvider

    entries, hashes, _ = package_entries(
        _internal_package_uploads(package_source_root(config_dir), SSHProvider)
    )
    payload = zlib.compress(json.dumps([entries, _hash_dict(hashes)]).encode())
    encoded = base64.b64encode(payload).decode()
    return Path(__file__).read_text(encoding="utf-8") + f"\ncheck_files({encoded!r})"
