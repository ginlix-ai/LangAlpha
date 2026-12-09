"""The render pages' image stages copy every file their Vite configs import.

The stages copy a named handful of files under ``web/`` so an unrelated edit
leaves the layer cached. That list is kept by hand, so a config that gains an
import outside it builds on a developer's machine and fails only in the image.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
WEB = REPO / "web"
DOCKERFILES = ("deploy/Dockerfile.backend", "deploy/Dockerfile.dev")
CONFIGS = ("vite.chart-render.config.js", "vite.widget-render.config.js")
STAGES = ("chart-render", "widget-render")

_RELATIVE_IMPORT = re.compile(r"""(?:from|import)\s*\(?\s*['"](\.{1,2}/[^'"]+)['"]""")


def _imported_files(config: str) -> set[Path]:
    """Every file under ``web/`` the config reaches through relative imports."""
    seen: set[Path] = set()
    queue = [WEB / config]
    while queue:
        file = queue.pop()
        if file in seen or not file.is_file():
            continue
        seen.add(file)
        for target in _RELATIVE_IMPORT.findall(file.read_text()):
            queue.append((file.parent / target).resolve())
    return seen


def _copied(dockerfile: str) -> list[Path]:
    """What the render stages copy out of ``web/``: files, globs and folders."""
    sources: list[Path] = []
    stage = None
    for line in (REPO / dockerfile).read_text().splitlines():
        if line.startswith("FROM "):
            stage = line.split(" AS ")[-1].strip() if " AS " in line else None
        elif stage in STAGES and line.startswith("COPY ") and "--from" not in line:
            sources += [REPO / source for source in line.split()[1:-1]]
    return sources


def _covers(source: Path, file: Path) -> bool:
    if source.is_dir():
        return file.is_relative_to(source)
    return file.match(str(source))


@pytest.mark.parametrize("dockerfile", DOCKERFILES)
@pytest.mark.parametrize("config", CONFIGS)
def test_the_stage_copies_what_the_config_imports(dockerfile: str, config: str) -> None:
    copied = _copied(dockerfile)
    assert copied, f"{dockerfile} has no {STAGES} stage to read"
    imported = _imported_files(config)
    assert WEB / config in imported
    missing = sorted(
        str(file.relative_to(REPO))
        for file in imported
        if not any(_covers(source, file) for source in copied)
    )
    assert not missing, f"{dockerfile} does not copy {missing}, which {config} imports"
