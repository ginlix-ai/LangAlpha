"""Guards the hand-mirrored sandbox dependency list.

``DEFAULT_DEPENDENCIES`` drives the Daytona snapshot, the E2B template and the no-snapshot
install; ``Dockerfile.sandbox`` re-spells the same list because a Docker build
cannot import Python. Nothing enforced the mirror, so the two images could
drift into different toolchains for the same workspace — the failure surfaces
as a mysterious ``ModuleNotFoundError`` in one provider only.
"""

from __future__ import annotations

import re
import shlex
import tomllib
from pathlib import Path

import pytest

from harness.core.sandbox._defaults import (
    DEFAULT_DEPENDENCIES,
    SANDBOX_PLAYWRIGHT_VERSION,
)

_ROOT = Path(__file__).resolve().parents[4]
_DOCKERFILE = _ROOT / "Dockerfile.sandbox"
_UV_LOCK = _ROOT / "uv.lock"
_MCP_SETUP = _ROOT / "src" / "harness" / "core" / "sandbox" / "mcp_setup.py"
_IMAGE_RECIPE = (
    _ROOT / "src" / "harness" / "core" / "sandbox" / "providers" / "_image_recipe.py"
)
_SSH_BOOTSTRAP = (
    _ROOT / "src" / "harness" / "core" / "sandbox" / "providers" / "_ssh_bootstrap.py"
)

_ARG_RE = re.compile(r"^ARG\s+(\w+)=(\S+)", re.MULTILINE)
_SUBST_RE = re.compile(r"\$\{(\w+)\}")


def _dockerfile_args() -> dict[str, str]:
    """``ARG NAME=default`` declarations, which the install lines interpolate."""
    return dict(_ARG_RE.findall(_DOCKERFILE.read_text()))


def _expand(text: str, args: dict[str, str]) -> str:
    return _SUBST_RE.sub(lambda m: args.get(m.group(1), m.group(0)), text)


def _logical_lines(text: str) -> list[str]:
    """Shell lines with backslash continuations folded into one string."""
    lines: list[str] = []
    buffer = ""
    for raw in text.splitlines():
        line = raw.rstrip()
        if line.endswith("\\"):
            buffer += line[:-1] + " "
            continue
        lines.append(buffer + line)
        buffer = ""
    if buffer:
        lines.append(buffer)
    return lines


def _dockerfile_install_packages() -> list[str]:
    """Package arguments of ``Dockerfile.sandbox``'s ``uv pip install``."""
    command = next(
        line for line in _logical_lines(_DOCKERFILE.read_text()) if "uv pip install" in line
    )
    tokens = shlex.split(_expand(command, _dockerfile_args()))
    start = tokens.index("install") + 1
    end = tokens.index("&&", start)
    return [token for token in tokens[start:end] if not token.startswith("-")]


def test_dockerfile_mirrors_default_dependencies():
    packages = _dockerfile_install_packages()
    assert set(packages) == set(DEFAULT_DEPENDENCIES)
    assert len(packages) == len(set(packages)), "duplicate package in Dockerfile.sandbox"


def test_both_playwright_ports_ride_one_version():
    """Each language port resolves its browser revision from its own version
    number, so a drift between the npm and Python pins bakes a second Chromium
    (plus a second headless shell) into the image instead of sharing one."""
    args = _dockerfile_args()
    assert args["PLAYWRIGHT_VERSION"] == SANDBOX_PLAYWRIGHT_VERSION
    assert f"playwright=={SANDBOX_PLAYWRIGHT_VERSION}" in DEFAULT_DEPENDENCIES

    npm_line = next(
        line
        for line in _logical_lines(_DOCKERFILE.read_text())
        if "npm install -g" in line
    )
    assert f"playwright@{SANDBOX_PLAYWRIGHT_VERSION}" in _expand(npm_line, args)


def test_sandbox_yfinance_is_the_version_the_server_locks():
    """A rebuilt image must not move the sandbox's Yahoo client ahead of (or
    behind) the one uv.lock gives the server."""
    locked = next(
        package["version"]
        for package in tomllib.loads(_UV_LOCK.read_text())["package"]
        if package["name"] == "yfinance"
    )
    assert f"yfinance=={locked}" in DEFAULT_DEPENDENCIES


def test_sandbox_edgartools_is_the_version_the_server_locks():
    """edgar_engine ships into the sandbox as source and runs over the sandbox's
    edgartools, so the two builds read EDGAR with one parser version."""
    locked = next(
        package["version"]
        for package in tomllib.loads(_UV_LOCK.read_text())["package"]
        if package["name"] == "edgartools"
    )
    assert f"edgartools=={locked}" in DEFAULT_DEPENDENCIES


@pytest.mark.parametrize("path", [_DOCKERFILE, _MCP_SETUP, _IMAGE_RECIPE, _SSH_BOOTSTRAP])
def test_no_install_path_overrides_curl_cffi(path: Path):
    """yfinance requires curl_cffi>=0.17 and scrapling needs less, so nothing
    conflicts. An --override would replace yfinance's own floor and let an
    older curl_cffi through."""
    assert "--override" not in path.read_text()


def _install_args(command: str) -> list[str]:
    """The installer's arguments as the shell splits them, operators apart."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    tokens = list(lexer)
    start = tokens.index("install") + 1
    end = tokens.index("&&", start) if "&&" in tokens[start:] else len(tokens)
    return [token for token in tokens[start:end] if not token.startswith("-")]


@pytest.mark.asyncio
async def test_every_install_command_quotes_the_list():
    """Each path joins the list into a shell command, where an unquoted
    ``html-to-markdown>=3.5`` is a redirect to a file named ``=3.5`` and the
    floor never reaches the installer."""
    from unittest.mock import AsyncMock, MagicMock

    from harness.core.sandbox import mcp_setup
    from harness.core.sandbox.providers._image_recipe import Run, image_recipe

    assert any(">" in d for d in DEFAULT_DEPENDENCIES)
    recipe = next(
        command
        for step in image_recipe(working_dir="/home/workspace", mcp_packages=None, cpu=2).steps
        if isinstance(step, Run)
        for command in step.commands
        if "uv pip install --system" in command
    )
    assert _install_args(recipe) == DEFAULT_DEPENDENCIES

    sandbox = MagicMock()
    sandbox._exec_call = AsyncMock(return_value=MagicMock(exit_code=0, stdout=""))
    await mcp_setup._install_dependencies(sandbox)
    no_snapshot = sandbox._exec_call.await_args_list[0].args[0]
    assert _install_args(no_snapshot) == list(DEFAULT_DEPENDENCIES)


# Debian's architecture names, as the recipe keys its sums, against the
# suffix Dockerfile.sandbox's ARGs carry, and uv's release file names.
_ARCHES = {"amd64": ("AMD64", "x86_64"), "arm64": ("ARM64", "aarch64")}


def _download_version(text: str, url_part: str) -> str:
    """The one version a release download in ``Dockerfile.sandbox`` names: in
    the release tag and the file name alike, so a half-done bump fails here."""
    found = set(re.findall(re.escape(url_part) + r"v(\d+(?:\.\d+)+)/[\w-]*?v?(\d+(?:\.\d+)+)", text))
    versions = {v for pair in found for v in pair}
    assert len(versions) == 1, f"{url_part}: {sorted(versions) or 'no version found'}"
    return versions.pop()


def _image_pins() -> list[tuple[str, str, str]]:
    """(name, Dockerfile.sandbox's value, the recipe's value) for every pin."""
    from harness.core.sandbox import _defaults
    from harness.core.sandbox.providers import _image_recipe as recipe
    from harness.core.sandbox.providers import _ssh_bootstrap

    args = {name: value.strip("\"'") for name, value in _dockerfile_args().items()}
    text = " ".join(_logical_lines(_DOCKERFILE.read_text()))
    base = re.search(r"^FROM\s+(\S+)", _DOCKERFILE.read_text(), re.MULTILINE).group(1)
    pins = [
        # The recipe names no digest; while it does not, the tag must agree.
        ("base image", base if "@" in recipe.BASE_IMAGE else base.split("@")[0], recipe.BASE_IMAGE),
        ("UV_VERSION", args["UV_VERSION"], _ssh_bootstrap.UV_VERSION),
        ("NODE_VERSION", args["NODE_VERSION"], _defaults.SANDBOX_NODE_VERSION),
        ("gh version", _download_version(text, "cli/cli/releases/download/"), recipe._GH_VERSION),
        (
            "polymarket version",
            _download_version(text, "polymarket-cli/releases/download/"),
            recipe._POLYMARKET_VERSION,
        ),
        ("DOCKER_GPG_SHA256", args["DOCKER_GPG_SHA256"], recipe._DOCKER_GPG_SHA256),
    ]
    for arch, (suffix, rust) in _ARCHES.items():
        pins += [
            (f"UV_SHA256_{suffix}", args[f"UV_SHA256_{suffix}"], recipe._UV_SHA256[f"{rust}-unknown-linux-musl"]),
            (f"NODE_SHA256_{suffix}", args[f"NODE_SHA256_{suffix}"], recipe._NODE_SHA256[arch]),
            (f"GH_SHA256_{suffix}", args[f"GH_SHA256_{suffix}"], recipe._GH_SHA256[arch]),
            (f"POLYMARKET_SHA256_{suffix}", args[f"POLYMARKET_SHA256_{suffix}"], recipe._POLYMARKET_SHA256[arch]),
        ]
    return pins


def test_dockerfile_and_recipe_pin_the_same_downloads():
    """Dockerfile.sandbox builds the Docker image and _image_recipe.py the
    Daytona and E2B ones from the same release files, each spelled out twice;
    a version or checksum bumped in one alone gives the providers different
    tools, or fails one build only."""
    differ = [f"{name}: {docker!r} != {ours!r}" for name, docker, ours in _image_pins() if docker != ours]
    assert not differ, "Dockerfile.sandbox and _image_recipe.py disagree:\n" + "\n".join(differ)


def test_every_dockerfile_checksum_has_a_counterpart():
    """A sum added to Dockerfile.sandbox alone would be compared with nothing."""
    compared = {name for name, _, _ in _image_pins()}
    checksums = {name for name in _dockerfile_args() if "SHA256" in name}
    assert checksums <= compared, sorted(checksums - compared)
