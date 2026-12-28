"""The Daytona tier's path filter is shared by PRs and pushes to main. A drift
would quietly stop Daytona running for a change that can reach it, so the two
lists are held equal here."""

from pathlib import Path

import yaml

_WORKFLOWS = Path(__file__).resolve().parents[3] / ".github" / "workflows"


def _paths(workflow: str, event: str) -> set[str]:
    doc = yaml.safe_load((_WORKFLOWS / workflow).read_text())
    # PyYAML reads the bare key `on` as True.
    triggers = doc.get("on", doc.get(True))
    return set(triggers[event]["paths"])


def test_pushes_to_main_run_daytona_for_the_same_paths_as_prs():
    pr = _paths("sandbox-integration.yml", "pull_request")
    assert _paths("sandbox-integration.yml", "push") == pr
