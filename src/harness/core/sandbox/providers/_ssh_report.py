"""Owner-only inventory and transfer receipts for the active Linux runtime."""

from __future__ import annotations

import base64
import json
import shlex
import zlib

from src.config.ssh_release import LinuxRelease, RuntimeBundle, RuntimeChoice


def transfer_report(
    release: LinuxRelease,
    choice: RuntimeChoice,
    plan: RuntimeBundle,
    sources: dict,
    rejected: dict,
    downloaded: int,
) -> dict:
    """Count only files chosen for this install, not every possible cache hit."""
    parts = {release.minimal: "minimal", release.extra: "extra"}
    packages = []
    for archive in plan.archives:
        part = parts.get(archive.digest)
        if not part:
            continue
        entries = release.wheels[part]
        wheels = plan.wheels.get(archive.digest, {})
        for wheel, digest in entries.items():
            if archive.digest == plan.partial and wheel not in wheels:
                continue
            name, version, _ = wheel.split("-", 2)
            packages.append(
                {
                    "name": name,
                    "version": version,
                    "source": sources.get(archive.digest) or sources.get(digest),
                    "rejected": rejected.get(wheel),
                }
            )
    cold = release.plan(
        RuntimeChoice(choice.profile, False, choice.options), system_python=False
    )
    return {
        "packages": packages,
        "downloaded": downloaded,
        "saved": max(0, cold.transfers(set()).download_bytes - downloaded),
        "system": plan.system_python,
    }


def receipt_script(report: dict) -> str:
    # Never interpolate a remote file name into a command. Write only inside
    # this fresh runtime, before its stamp and active record are published.
    data = base64.b64encode(zlib.compress(json.dumps(report).encode())).decode()
    return f"""(umask 077
"$R/venv/bin/python" -IB - "$R/.installation.json" <<'REPORT'
import base64, json, sys, zlib
from pathlib import Path
report = json.loads(zlib.decompress(base64.b64decode("{data}")))
baseline = json.loads(Path(sys.argv[1]).with_name(".baseline.json").read_bytes())
def key(name):
    return name.lower().replace("_","-").replace(".","-")
installed = {{key(row["name"]) for row in baseline}}
report["packages"] = [p for p in report["packages"] if key(p["name"]) in installed]
Path(sys.argv[1]).write_text(json.dumps(report))
REPORT
)"""


_INSPECT = r"""
import importlib.metadata as metadata, json, os, platform, sys
from pathlib import Path
def read(path):
    try:
        with path.open("rb") as f:
            data = json.loads(f.read(262144))
            return data if isinstance(data, dict) else {}
    except (ValueError, OSError):
        return {}
root = Path(sys.prefix).parent
host = read(Path(sys.argv[1]) / "_internal/.browser/host")
chrome = host.get("chrome")
print(json.dumps(dict(
    executable=sys.executable, binary=os.path.realpath(sys.executable),
    version=platform.python_version(), managed=Path(sys.executable).resolve().is_relative_to(Path.home()/".langalpha/python"),
    system_available=os.access("/usr/bin/python3.12", os.X_OK),
    chrome=chrome if isinstance(chrome, str) and os.access(chrome, os.X_OK) else None,
    installed={p.name: p.version for p in metadata.distributions() if p.name and p.version},
    receipt=read(root/".installation.json") or None,
)))
"""


def inspect_script(workdir: str) -> str:
    return f"""
"$R/venv/bin/python" -IB - {shlex.quote(workdir)} <<'PYTHON'
{_INSPECT}
PYTHON
"""
