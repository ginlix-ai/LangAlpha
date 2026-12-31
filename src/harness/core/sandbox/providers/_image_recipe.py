"""The sandbox image, stated once for every provider that builds it from steps.

Daytona bakes it into a snapshot or an image and E2B into a template. Each
builder takes the same ordered list of shell commands, environment settings,
file copies and a working directory, so the recipe lives here and each provider
only translates the steps into its own builder. ``Dockerfile.sandbox`` mirrors
the same steps by hand.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import shlex
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from harness.core.mcp_sanitize import is_untrusted_server
from harness.core.sandbox._defaults import (
    DEFAULT_DEPENDENCIES,
    SANDBOX_FALLBACK_CPU,
    SANDBOX_IMAGE_ENV,
    SANDBOX_NODE_VERSION,
    SANDBOX_PLAYWRIGHT_VERSION,
    sandbox_thread_env,
)
from harness.core.sandbox import toolset_table
from harness.core.sandbox._shared import TOOLSET_SOURCE_DIR, package_files
from harness.core.sandbox.providers._ssh_bootstrap import _UV_SHA256, UV_VERSION

if TYPE_CHECKING:
    from harness.config.core import CoreConfig

BASE_IMAGE = "ubuntu:24.04"

# The runtime that installed the image's toolset stays in the image, beside the
# root it installed into (the runtime's default, /opt/langalpha/toolset).
_TOOLSET_RUNTIME_DIR = "/opt/langalpha/toolset_runtime"
# The table with the parts' wheels, beside the runtime's own file.
_PARTS_TABLE = "/opt/langalpha/toolset_parts.json"
#: ``<revision>-<version>``: the table's revision and the start of its version.
_TOOLSET_TAG = re.compile(r"([0-9]+)-[0-9a-f]{8}")


def builtin_mcp_packages(config: CoreConfig) -> list[str]:
    """NPM packages of the enabled built-in stdio MCP servers.

    They are part of the image's identity, so a template prebuilt outside a
    sandbox has to name the same list the create path does.
    """
    # Built-ins only: user-server npx/uvx packages are fetched at call time
    # inside the sandbox, never pre-installed globally on the host path.
    mcp_packages = []
    for server in config.mcp.servers:
        if is_untrusted_server(server) or not server.enabled:
            continue
        if server.transport == "stdio" and server.command == "npx":
            # Extract package name from npx arguments
            # Format: ["npx", "-y", "package-name", ...]
            if len(server.args) >= 2 and server.args[0] == "-y":
                mcp_packages.append(server.args[1])
    return mcp_packages


class Sized(Protocol):
    """A cpu/memory/disk size: a resource tier, or a provider SDK's equivalent."""

    cpu: Any
    memory: Any
    disk: Any


@dataclass(frozen=True, slots=True)
class Run:
    """Shell commands, one image layer each."""

    commands: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Env:
    values: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class Workdir:
    path: str


@dataclass(frozen=True, slots=True)
class Copy:
    """``files`` of the local folder ``source`` into the image's ``dest``.

    Named file by file: a folder copy would carry a host's bytecode.
    """

    source: Path
    files: tuple[str, ...]
    dest: str


Step = Run | Env | Workdir | Copy


@dataclass(frozen=True, slots=True)
class Recipe:
    """The image's steps, split where its name splits.

    ``base`` is hashed into the name. ``toolset`` is not: a computer converges
    to the table on its own, so an image of the same base and an older table
    still serves, and the name carries the table's version as its tag instead.
    """

    base: tuple[Step, ...]
    toolset: tuple[Step, ...]

    @property
    def steps(self) -> tuple[Step, ...]:
        return (*self.base, *self.toolset)


@dataclass(frozen=True, slots=True)
class ImageName:
    """A snapshot's or template's name: ``<family>-t<tag>``.

    The family names the base (prefix, tier and base hash) and the tag the
    toolset table. A create that finds no image of its exact name takes the
    newest usable one of its family, whose computers converge at their first
    acquire, so a tool bump never builds on a person's create.
    """

    family: str
    tag: str

    def __str__(self) -> str:
        return f"{self.family}-t{self.tag}"

    def tagged_as(self, base: str) -> ImageName:
        """This family under the tag of ``base``, the image one is built from,
        whose tools it then carries."""
        return ImageName(self.family, base.rpartition("-t")[2])

    def siblings(self, listed: Iterable[tuple[str, datetime]]) -> list[str]:
        """Same family, another tag, newest first. None of a later revision of
        the table than this one's: its computers would take a table this server
        refuses to replace, as one built by a server ahead of it would be."""
        prefix, exact = f"{self.family}-t", str(self)
        ours = _tag_revision(self.tag)
        created = {
            name: at
            for name, at in listed
            if name != exact
            and name.startswith(prefix)
            and (revision := _tag_revision(name[len(prefix) :])) is not None
            and (ours is None or revision <= ours)
        }
        return sorted(created, key=created.__getitem__, reverse=True)


def _tag_revision(tag: str) -> int | None:
    found = _TOOLSET_TAG.fullmatch(tag)
    return int(found.group(1)) if found else None


def toolset_tag() -> str:
    """The part of an image name that a change to the toolset's table moves:
    its revision, which the sibling fallback compares, and its version."""
    table = toolset_table.table()
    return f"{table.revision}-{table.version[:8]}"


def image_name(family: str) -> ImageName:
    """The name an image of ``family`` built with this table carries."""
    return ImageName(family, toolset_tag())


def toolset_steps() -> tuple[Step, ...]:
    """Install the toolset's table at build with the runtime a running
    computer converges by, so a new computer starts current.

    It copies the runtime's files from the checkout, which are what the
    internal-package upload ships, so the image runs the same code a converge
    later does, and installs the file's own units strictly, so a unit of the
    base that fails fails the build. Where the parts give wheels, the table
    root's package ships is written beside it and converged without
    ``--strict``, at the file's revision, so a part's pin that fails leaves
    the image without that wheel and the computer's own converge retries it.
    """
    from harness.agent.parts import sandbox_wheels

    files = tuple(path.name for path in package_files(TOOLSET_SOURCE_DIR))
    converge = f"python3 -IS {_TOOLSET_RUNTIME_DIR} converge"
    parts: tuple[str, ...] = ()
    if sandbox_wheels():
        table = dict(toolset_table.package())[toolset_table.TABLE_FILE]
        parts = (
            f"echo {base64.b64encode(table).decode('ascii')} | base64 -d > {_PARTS_TABLE}",
            f"{converge} --units {_PARTS_TABLE}",
        )
    return (
        Copy(TOOLSET_SOURCE_DIR, files, _TOOLSET_RUNTIME_DIR),
        Run((f"{converge} --strict", *parts)),
    )


def image_identity(recipe: Recipe, resources: Sized | None) -> dict[str, Any]:
    """Everything that identifies a built image's base, hashed into its name.

    The steps are hashed as data, so any pin, package or environment value
    they carry renames the image when it changes, with nothing kept beside
    them to fall out of step. ``resources`` (cpu/memory/disk) are part of the
    identity because both providers fix a sandbox's size when the image is
    built, so retuning a tier must yield a new name instead of silently
    reusing the stale-sized image.
    """
    return {
        "base_image": BASE_IMAGE,
        "steps": [_step_data(step) for step in recipe.base],
        "resources": (
            {
                "cpu": resources.cpu,
                "memory": resources.memory,
                "disk": resources.disk,
            }
            if resources is not None
            else None
        ),
    }


def _step_data(step: Step) -> list[Any]:
    if isinstance(step, Run):
        return ["run", list(step.commands)]
    if isinstance(step, Env):
        return ["env", dict(step.values)]
    if isinstance(step, Copy):
        # By content, never by the host path the files are read from.
        digests = {
            name: hashlib.sha256((step.source / name).read_bytes()).hexdigest()
            for name in step.files
        }
        return ["copy", digests, step.dest]
    return ["workdir", step.path]


def config_hash(config: Mapping[str, Any]) -> str:
    """The 8-char name suffix for an ``image_identity``."""
    config_str = json.dumps(config, sort_keys=True)
    return hashlib.sha256(config_str.encode()).hexdigest()[:8]


# Each Debian architecture the image is built for, by its name in release file
# names: Node's, and the Rust target's (uv, polymarket-cli).
_NODE_ARCH = {"amd64": "x64", "arm64": "arm64"}
_RUST_ARCH = {"amd64": "x86_64", "arm64": "aarch64"}

# sha256 of each release file the image downloads, by Debian architecture, from
# the checksums each project publishes with the release (Node's SHASUMS256.txt,
# gh's gh_<version>_checksums.txt, polymarket-cli's checksums.txt). A download
# that does not match fails the build, so a version bump changes its sums with
# it. uv's come from _ssh_bootstrap, which pins the same release. Dockerfile.sandbox
# holds the same values.
# For SANDBOX_NODE_VERSION: change these with it.
_NODE_SHA256 = {
    "amd64": "cc2f601cee82d9a5a233302fe307abc600727035fd7d2c3a3571755989e95008",
    "arm64": "fef00bb4d36e1c50104a9775a10359beee98f162b4104dd12472c75065c6a143",
}
_GH_VERSION = "2.87.3"
_GH_SHA256 = {
    "amd64": "c6e5537631fca45f277ef405ce8751d139b491e9402cc20891a003525a8773b2",
    "arm64": "5f5d89563bf26751e2173b37e594065504e85b6b781c1f1832d24bf2c2b4554f",
}
_POLYMARKET_VERSION = "0.1.4"
_POLYMARKET_SHA256 = {
    "amd64": "b9f70ad1e3553de8a6546025ea1c7d14d69d51949c7609cac4cf8d9c686baa72",
    "arm64": "4c94f152404483cdfe6fa3fed60b633a36f2fc813f3ee78091e6046423144292",
}
# Docker's apt signing key (fingerprint 9DC8 5822 9FC7 DD38 854A E2D8 8D81 803C
# 0EBF CD88). Everything installed from its apt repo is trusted through it.
_DOCKER_GPG_SHA256 = "1500c1f56fa9e26b9b8f42452a553675796ade0807cdce11975eb98170b3a570"


def _arch_case(values: Mapping[str, Mapping[str, str]]) -> str:
    """A POSIX ``case`` setting each variable for the machine's architecture.

    Any other architecture fails the command.
    """
    arms = " ".join(
        f"{arch}) "
        + " ".join(f"{name}={value}" for name, value in names.items())
        + ";;"
        for arch, names in values.items()
    )
    return (
        f'case "$(dpkg --print-architecture)" in {arms}'
        ' *) echo "unsupported architecture: $(dpkg --print-architecture)" >&2;'
        " exit 1;; esac"
    )


def _sha256_check(path: str, sha256: str = "${SHA256}") -> str:
    """Fails the command unless ``path`` hashes to ``sha256``."""
    return f'echo "{sha256}  {path}" | sha256sum -c -'


def _verified_download(
    values: Mapping[str, Mapping[str, str]], url: str, path: str
) -> str:
    """Sets ``values`` for the machine's architecture, fetches ``url`` to
    ``path``, and fails unless it hashes to that architecture's ``SHA256``."""
    return (
        _arch_case(values)
        + f" && curl -fsSL {url} -o {path} && {_sha256_check(path)}"
    )


def image_recipe(
    *,
    working_dir: str,
    mcp_packages: Sequence[str] | None,
    cpu: int | float | None,
    dependencies: Sequence[str] = DEFAULT_DEPENDENCIES,
) -> Recipe:
    """The build steps, in order, for an image born at ``cpu`` vCPUs.

    ``cpu`` sizes the baked-in BLAS/OpenMP thread caps. An image is already per
    tier, so the tier's cpu count is fixed for every sandbox born from it and
    the image is the right place to carry it. The MCP packages are sorted, so
    the order servers are configured in does not rename the image.

    Every cache is emptied in the same command that filled it: each command is
    its own layer, so a trailing cleanup command only adds a whiteout and leaves
    the bytes in the earlier layer.
    """
    pkgs = sorted(mcp_packages or [])
    cpu = cpu if cpu is not None else SANDBOX_FALLBACK_CPU
    browsers_path = SANDBOX_IMAGE_ENV["PLAYWRIGHT_BROWSERS_PATH"]

    base = (
        Run(
            (
                "echo 'debconf debconf/frontend select Noninteractive'"
                " | debconf-set-selections",
                "apt-get update && apt-get install -y"
                " python3 python3-pip python3-venv"
                " gcc gfortran build-essential"
                " && apt-get clean && rm -rf /var/lib/apt/lists/*",
                "ln -sf /usr/bin/python3 /usr/bin/python",
                "ln -sf /usr/bin/pip3 /usr/bin/pip",
                "rm -f /usr/lib/python*/EXTERNALLY-MANAGED",
            )
        ),
        Run(
            (
                # --no-install-recommends, then name what conversion actually
                # needs. The `libreoffice` metapackage's recommends were most of
                # the office stack's footprint: a JRE the headless converter never
                # calls, Mesa/LLVM Vulkan drivers, and the full Noto font set.
                "apt-get update"
                " && apt-get install -y --no-install-recommends"
                " ca-certificates curl ripgrep jq git unzip gcc"
                " poppler-utils pandoc qpdf fuse3"
                " libreoffice-writer libreoffice-calc libreoffice-impress"
                " libreoffice-draw"
                " fonts-noto-cjk fonts-dejavu-core fonts-opensymbol"
                " && apt-get clean && rm -rf /var/lib/apt/lists/*",
                # uv, the release's static musl build. Install BOTH uv and uvx:
                # the MCP command allowlist permits `uvx`, so it must be on PATH
                # too (mirrors Dockerfile.sandbox).
                _verified_download(
                    {
                        arch: {
                            "RUST_ARCH": rust,
                            "SHA256": _UV_SHA256[f"{rust}-unknown-linux-musl"],
                        }
                        for arch, rust in _RUST_ARCH.items()
                    },
                    "https://github.com/astral-sh/uv/releases/download/"
                    f"{UV_VERSION}/uv-${{RUST_ARCH}}-unknown-linux-musl.tar.gz",
                    "/tmp/uv.tar.gz",
                )
                + " && tar -xzf /tmp/uv.tar.gz -C /tmp"
                " && mv /tmp/uv-${RUST_ARCH}-unknown-linux-musl/uv"
                " /tmp/uv-${RUST_ARCH}-unknown-linux-musl/uvx /usr/local/bin/"
                " && rm -rf /tmp/uv.tar.gz /tmp/uv-${RUST_ARCH}-unknown-linux-musl",
                # Node.js: pinned direct binary (matches Dockerfile.sandbox;
                # avoids apt-mirror flakiness and unpinned-version drift).
                _verified_download(
                    {
                        arch: {"NODE_ARCH": _NODE_ARCH[arch], "SHA256": sha256}
                        for arch, sha256 in _NODE_SHA256.items()
                    },
                    f"https://nodejs.org/dist/v{SANDBOX_NODE_VERSION}/"
                    f"node-v{SANDBOX_NODE_VERSION}-linux-${{NODE_ARCH}}.tar.xz",
                    "/tmp/node.tar.xz",
                )
                + " && tar -xJf /tmp/node.tar.xz -C /usr/local --strip-components=1"
                " && rm /tmp/node.tar.xz",
                *[f"npm install -g {shlex.quote(pkg)}" for pkg in pkgs],
                # Same pins as Dockerfile.sandbox: the pptx skill and its checks
                # target 4.0.1, and playwright rides the shared version so the npm
                # side resolves the same browser revision as the Python side.
                "npm install -g docx pptxgenjs@4.0.1"
                f" playwright@{SANDBOX_PLAYWRIGHT_VERSION}"
                " && npm cache clean --force",
                _verified_download(
                    {
                        arch: {"GH_ARCH": arch, "SHA256": sha256}
                        for arch, sha256 in _GH_SHA256.items()
                    },
                    "https://github.com/cli/cli/releases/download/"
                    f"v{_GH_VERSION}/gh_{_GH_VERSION}_linux_${{GH_ARCH}}.tar.gz",
                    "/tmp/gh.tar.gz",
                )
                + " && tar -xzf /tmp/gh.tar.gz -C /tmp"
                f" && mv /tmp/gh_{_GH_VERSION}_linux_${{GH_ARCH}}/bin/gh"
                " /usr/local/bin/gh"
                f" && rm -rf /tmp/gh.tar.gz /tmp/gh_{_GH_VERSION}_linux_${{GH_ARCH}}",
                _verified_download(
                    {
                        arch: {"POLY_ARCH": _RUST_ARCH[arch], "SHA256": sha256}
                        for arch, sha256 in _POLYMARKET_SHA256.items()
                    },
                    "https://github.com/Polymarket/polymarket-cli/"
                    f"releases/download/v{_POLYMARKET_VERSION}/"
                    f"polymarket-v{_POLYMARKET_VERSION}-${{POLY_ARCH}}-unknown-linux-gnu.tar.gz",
                    "/tmp/polymarket.tar.gz",
                )
                + " && tar -xzf /tmp/polymarket.tar.gz -C /tmp"
                " && mv /tmp/polymarket /usr/local/bin/polymarket"
                " && rm -rf /tmp/polymarket.tar.gz",
                # --with-deps runs its own apt-get update, so the emptied lists
                # above are not a problem; clean again on the way out.
                f"PLAYWRIGHT_BROWSERS_PATH={browsers_path}"
                " npx playwright install --with-deps chromium"
                " && apt-get clean && rm -rf /var/lib/apt/lists/*"
                " && npm cache clean --force && rm -rf /root/.npm/_npx",
                # -- Docker Engine (for interactive-dashboard complex tier) --
                "install -m 0755 -d /etc/apt/keyrings"
                " && curl -fsSL https://download.docker.com/linux/ubuntu/gpg"
                " -o /etc/apt/keyrings/docker.asc"
                f" && {_sha256_check('/etc/apt/keyrings/docker.asc', _DOCKER_GPG_SHA256)}"
                " && chmod a+r /etc/apt/keyrings/docker.asc",
                'echo "deb [arch=$(dpkg --print-architecture)'
                " signed-by=/etc/apt/keyrings/docker.asc]"
                " https://download.docker.com/linux/ubuntu"
                ' $(. /etc/os-release && echo $VERSION_CODENAME) stable"'
                " > /etc/apt/sources.list.d/docker.list",
                # docker-ce keeps its recommends: the compose plugin is one of
                # them and the interactive-dashboard tier uses it.
                "apt-get update"
                " && apt-get install -y docker-ce docker-ce-cli containerd.io"
                " && apt-get clean && rm -rf /var/lib/apt/lists/*",
            )
        ),
        # Same values Dockerfile.sandbox sets with ENV, and the same ones
        # Sandbox injects per sandbox at create time. Both layers are
        # load-bearing; see SANDBOX_IMAGE_ENV.
        Env(SANDBOX_IMAGE_ENV),
        Env(sandbox_thread_env(cpu)),
        Run(
            (
                # uv writes no bytecode by default, so every new sandbox would
                # compile pandas, yfinance and the rest on its first import.
                "uv pip install --system --compile-bytecode "
                + " ".join(shlex.quote(d) for d in dependencies)
                + " && uv cache clean && rm -rf /root/.cache/pip",
                # Scrapling browser setup (Camoufox for StealthyFetcher). Its
                # Chromium is the one npx already placed in the shared
                # PLAYWRIGHT_BROWSERS_PATH, because both pins are the same version.
                "scrapling install || true",
                # A version drift between the two Playwright pins is invisible at
                # build time and doubles the browser payload, so fail here instead.
                'n=$(ls -d "'
                + browsers_path
                + '"/chromium-*/ 2>/dev/null | wc -l); [ "$n" -eq 1 ]',
            )
        ),
        Run(
            (
                'python -c "'
                "import matplotlib as mpl; "
                "mpl_dir = mpl.get_configdir(); "
                "import os; os.makedirs(mpl_dir, exist_ok=True); "
                "open(os.path.join(mpl_dir, 'matplotlibrc'), 'w').write("
                "'font.sans-serif: Noto Sans CJK SC, DejaVu Sans\\n'); "
                "import matplotlib.font_manager; "
                "matplotlib.font_manager._load_fontmanager(try_read_cache=False)"
                '"',
            )
        ),
        Workdir(working_dir),
    )
    # After the base, so a new table rebuilds only its own layers. The browser
    # units need the Chrome Playwright installs above.
    return Recipe(base=base, toolset=toolset_steps())
