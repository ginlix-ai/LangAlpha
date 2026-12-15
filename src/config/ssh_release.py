"""Read an operator-pinned release. Never trust an inventory to name a file."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, PositiveInt

Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
WheelName = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$")]
Profile = Literal["full", "minimal"]


@dataclass(frozen=True)
class Artifact:
    digest: str
    path: Path
    mirror: str
    size: int = 0
    identity: tuple[str, str] | None = None
    packages: int = 0


@dataclass(frozen=True)
class RuntimeChoice:
    profile: Profile = "full"
    reuse: bool = False


@dataclass(frozen=True)
class Transfers:
    files: tuple[Artifact, ...]
    reused: int

    @property
    def download_bytes(self) -> int:
        return sum(a.size for a in self.files)


@dataclass(frozen=True)
class RuntimeBundle:
    archives: tuple[Artifact, ...]
    wheels: dict[str, dict[str, Artifact]]
    system_python: bool = False
    reuse: bool = False
    legacy_baseline: tuple[str, ...] = ()
    groups: frozenset[str] | None = None

    @property
    def fingerprint(self) -> str:
        from harness.core.sandbox.providers._ssh_bootstrap import recipe_hash

        return recipe_hash(self.groups, bundle=self.digest)

    @property
    def digest(self) -> str:
        key = [a.digest for a in self.archives] + [self.system_python, self.reuse]
        return hashlib.sha256(json.dumps(key).encode()).hexdigest()

    def transfers(self, found: set[str]) -> Transfers:
        """Prefer a single pack unless local wheels make a partial install possible."""
        files = []
        reused = 0
        for archive in self.archives:
            if archive.digest in found:
                reused += archive.packages
                continue
            wheels = self.wheels.get(archive.digest, {}).values()
            missing = [w for w in wheels if w.digest not in found]
            if len(missing) < len(wheels):
                reused += len(wheels) - len(missing)
                files.extend(missing)
            else:
                files.append(archive)
        return Transfers(tuple(files), reused)


class LinuxRelease(BaseModel, frozen=True):
    helper: Digest | None = None
    recipe: str = ""
    minimal_recipe: str = ""
    runtime: Digest | None = None
    tools: Digest | None = None
    python: Digest | None = None
    minimal: Digest | None = None
    extra: Digest | None = None
    wheels: dict[str, dict[WheelName, Digest]] = {}
    identities: dict[Digest, tuple[Digest, Digest]] = {}
    sizes: dict[Digest, PositiveInt] = {}
    full_only_imports: frozenset[str] = frozenset()
    directory: Path
    mirror: str

    def artifact(
        self, digest: str, *, wheel: bool = False, packages: int = 0
    ) -> Artifact:
        suffix = ".whl" if wheel else ".tar.gz"
        return Artifact(
            digest,
            self.directory / (digest + suffix),
            self.mirror,
            self.sizes.get(digest, 0),
            self.identities.get(digest),
            packages,
        )

    def plan(self, choice: RuntimeChoice, *, system_python: bool) -> RuntimeBundle:
        assert self.tools and self.python and self.minimal and self.extra
        system = choice.reuse and system_python
        archives = [self.artifact(self.tools)]
        if not system:
            archives.append(self.artifact(self.python))
        wheels = {}
        parts = {"minimal": self.minimal}
        if choice.profile == "full":
            parts["extra"] = self.extra
        for name, digest in parts.items():
            entries = self.wheels[name]
            archives.append(self.artifact(digest, packages=len(entries)))
            if choice.reuse:
                wheels[digest] = {
                    file: self.artifact(key, wheel=True)
                    for file, key in entries.items()
                }
        legacy = (
            tuple(n.split("-")[0] for n in self.wheels["extra"])
            if choice.profile == "minimal"
            else ()
        )
        from harness.core.sandbox.providers._ssh_bootstrap import MINIMAL_GROUPS

        return RuntimeBundle(
            tuple(archives),
            wheels,
            system_python=system,
            reuse=choice.reuse,
            legacy_baseline=legacy,
            groups=MINIMAL_GROUPS if choice.profile == "minimal" else None,
        )


@lru_cache(maxsize=8)
def _read(path: Path, mirror: str, version: tuple[int, int, int]) -> LinuxRelease:
    """Cache immutable release data only for this version of the local file."""
    data = json.loads(path.read_text())
    if not isinstance(data, dict):
        raise ValueError(f"Invalid release manifest {path.name}")
    release = LinuxRelease.model_validate(
        {**data, "directory": path.parent, "mirror": mirror}
    )
    if any(k in data for k in ("tools", "python", "minimal", "extra", "wheels")):
        if not (
            release.tools
            and release.python
            and release.minimal
            and release.extra
            and release.wheels.get("minimal")
            and release.wheels.get("extra")
        ):
            raise ValueError(f"Incomplete runtime in {path.name}")
        if not release.full_only_imports or any(
            not name.isidentifier() for name in release.full_only_imports
        ):
            raise ValueError(f"Rebuild {path.name} with a wheel import catalog")
        digests = {release.tools, release.python, release.minimal, release.extra}
        for part in ("minimal", "extra"):
            digests.update(release.wheels[part].values())
        if not digests.issubset(release.sizes):
            raise ValueError(f"Missing artifact sizes in {path.name}")
    return release


def load_release(arch: str) -> LinuxRelease | None:
    arch = "aarch64" if arch == "arm64" else arch
    root = os.getenv("SSH_RELEASE_DIR")
    if not root or arch not in ("aarch64", "x86_64"):
        return None
    path = Path(root) / f"linux-{arch}.json"
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    mirror = os.getenv("SSH_RELEASE_MIRROR", "").rstrip("/")
    if mirror:
        url = urlsplit(mirror)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
        ):
            raise ValueError("SSH_RELEASE_MIRROR must be a public HTTPS base URL")
    return _read(path, mirror, (stat.st_ino, stat.st_mtime_ns, stat.st_size))


def helper_release(arch: str) -> Artifact | None:
    entry = load_release(arch)
    return entry.artifact(entry.helper) if entry and entry.helper else None


def runtime_release(arch: str) -> LinuxRelease | None:
    entry = load_release(arch)
    if not entry or not (entry.minimal or entry.runtime):
        return None
    from harness.core.sandbox.providers._ssh_bootstrap import MINIMAL_GROUPS, recipe_hash

    if entry.recipe != recipe_hash() or (
        entry.minimal and entry.minimal_recipe != recipe_hash(MINIMAL_GROUPS)
    ):
        raise ValueError(f"Rebuild linux-{arch}.json for this runtime recipe")
    return entry


def profiles_available(os_name: str, arch: str) -> bool:
    if (os_name or "").lower() != "linux":
        return False
    try:
        entry = runtime_release(arch)
        return bool(entry and entry.minimal)
    except (OSError, ValueError):
        return False
