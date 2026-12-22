"""Build a private Ubuntu 22.04 helper kit. See helper/linux.md."""

import argparse
import re
import subprocess
import tarfile
import tempfile
from pathlib import Path

from scripts.linux_release import package_browser, recipe, sha

# Resolve against the clean target image, never the builder's installed packages.
_RESOLVE = """
cat >/tmp/helper.deb
test "$(dpkg-deb -f /tmp/helper.deb Package)" = langalpha-helper
test "$(dpkg-deb -f /tmp/helper.deb Architecture)" = "$(dpkg --print-architecture)"
apt-get -o APT::Update::Error-Mode=any update >&2
apt-get -y --no-install-recommends --download-only install /tmp/helper.deb \
  git unzip make ffmpeg poppler-utils xvfb xauth fonts-liberation \
  libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 libcups2 libdrm2 libxkbcommon0 \
  libxcomposite1 libxdamage1 libxfixes3 libxrandr2 libgbm1 libasound2 \
  libpango-1.0-0 libcairo2 libx11-xcb1 libxshmfence1 libgtk-3-0 libxss1 \
  libglib2.0-0 libdbus-1-3 libxcb1 libxtst6 >&2
cd /var/cache/apt/archives
tar -cf - ./*.deb
"""


def chromium_tree(path: Path, arch: str) -> None:
    # Older Playwright builds use chrome-linux on either architecture.
    platform = "linux64" if arch == "amd64" else "linux-arm64"
    binaries = [
        path / layout / "chrome"
        for layout in ("chrome-linux64", "chrome-linux-arm64", "chrome-linux")
        if (path / layout / "chrome").is_file()
    ]
    binary = binaries[0] if len(binaries) == 1 else None
    if not (
        re.fullmatch(r"chromium-[0-9]+", path.name)
        and (path / "INSTALLATION_COMPLETE").is_file()
        and binary
        and binary.parent.name in {f"chrome-{platform}", "chrome-linux"}
        and binary.stat().st_mode & 0o111
        and not path.is_symlink()
        and not (path / ".langalpha-launcher").exists()
    ):
        raise ValueError(
            f"Expected a complete Playwright Chromium directory for {arch}"
        )
    with binary.open("rb") as chrome:
        header = chrome.read(20)
    machine = 62 if arch == "amd64" else 183
    if (
        header[:6] != b"\x7fELF\x02\x01"
        or int.from_bytes(header[18:20], "little") != machine
    ):
        raise ValueError(f"Expected a Linux {arch} Chromium executable")
    for entry in path.rglob("*"):
        if entry.is_symlink() or not (entry.is_dir() or entry.is_file()):
            raise ValueError(f"Unexpected browser entry {entry}")


def build(arch: str, deb: Path, chromium: Path, out: Path) -> None:
    chromium_tree(chromium, arch)
    machine = {"amd64": "x86_64", "arm64": "aarch64"}[arch]
    spec = recipe(machine)
    if set(spec["browser"]) != {"agent-browser", "pyav"}:
        raise ValueError("Missing browser pins")
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        downloads = work / "downloads"
        downloads.mkdir()
        package_browser(downloads, spec)
        packages = work / "packages.tar"
        with deb.open("rb") as source, packages.open("wb") as target:
            subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "-i",
                    "--platform",
                    f"linux/{arch}",
                    "ubuntu:22.04",
                    "bash",
                    "-ec",
                    _RESOLVE,
                ],
                stdin=source,
                stdout=target,
                check=True,
            )
        path = work / "kit.tar"
        with tarfile.open(path, "w", dereference=True) as tar:
            tar.add(deb, "helper.deb")
            tar.add(packages, "packages.tar")
            tar.add(downloads, "downloads")
            tar.add(chromium, chromium.name)
        digest = sha(path)
        dest = out / f"jammy-{arch}-{digest}.tar"
        path.replace(dest)
        print(dest, digest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arch", choices=["arm64", "amd64"])
    parser.add_argument("deb", type=Path)
    parser.add_argument("chromium", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    build(args.arch, args.deb, args.chromium, args.out)
