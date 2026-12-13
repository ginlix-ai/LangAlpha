"""deploy/Dockerfile.dev.dockerignore replaces the root .dockerignore for the dev
image, rather than adding to it, so a pattern added to one and not the other
puts a file into the dev image that no other image carries, or the reverse.
The dev file is the root file less exactly the local config overlays."""

from pathlib import Path

_ROOT = Path(__file__).resolve().parents[3]

# What the dev image keeps and every other image leaves out.
_OVERLAYS = ["agent_config.*.yaml", "config.*.yaml"]


def _patterns(path: Path) -> list[str]:
    lines = (line.strip() for line in path.read_text().splitlines())
    return [line for line in lines if line and not line.startswith("#")]


def test_the_dev_ignore_file_is_the_root_one_less_the_config_overlays():
    root = _patterns(_ROOT / ".dockerignore")
    for overlay in _OVERLAYS:
        assert overlay in root, f"the root .dockerignore no longer leaves out {overlay}"
    dev = _patterns(_ROOT / "deploy" / "Dockerfile.dev.dockerignore")
    assert dev == [p for p in root if p not in _OVERLAYS], (
        "deploy/Dockerfile.dev.dockerignore must hold the root .dockerignore's "
        f"patterns, in order, except {_OVERLAYS}"
    )
