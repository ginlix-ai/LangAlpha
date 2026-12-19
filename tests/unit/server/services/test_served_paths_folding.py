"""The gates on a file leaving a workspace compare names as a Mac's disk does.

A case-insensitive, normalization-insensitive disk opens ``.AGENTS/`` or
``.Git/config`` as the folder the gates name, so a share, a page's loads and a
publish refuse every spelling that folds to one. The listing rules keep their
spelling, and a folder that only resembles a tidy-only name stays served.
"""

from __future__ import annotations

import pytest

from src.server.services.served_paths import (
    ShareScope,
    is_agent_machinery_path,
    is_always_hidden_path,
    may_be_artifact,
    page_may_load,
    shared_path_visible,
)
from src.server.services.thread_folders import thread_folder_name

WHOLE = ShareScope("ws-fold-1", "")

# U+017F LATIN SMALL LETTER LONG S case-folds to "s".
_LONG_S = "ſ"

FOLDED_MACHINERY = [
    ".AGENTS/user/profile/portfolio.json",
    ".Agents/threads/abcdef12/messages.md",
    f".agent{_LONG_S}/user/profile/portfolio.json",
    ".SYSTEM/tools/x.py",
    "MCP_Servers/server.py",
    "_INTERNAL/src/x.py",
    "_Internal",
    ".WSFILES-upload.part",
]

FOLDED_SECRETS = [
    ".GIT/config",
    "repo/.Git/config",
    ".VENV/pyvenv.cfg",
    ".Config/gh/hosts.yml",
    ".BASHRC",
    "pkg/__PYCACHE__/m.cpython-313.pyc",
    "m.PYC",
]


@pytest.mark.parametrize("path", FOLDED_MACHINERY)
def test_machinery_is_refused_in_every_spelling_that_folds_to_it(path: str) -> None:
    assert is_agent_machinery_path(path)
    assert not page_may_load(path)
    assert not shared_path_visible(WHOLE, path)
    assert not may_be_artifact(path)


@pytest.mark.parametrize("path", FOLDED_SECRETS)
def test_secret_bearing_folders_are_refused_in_every_spelling(path: str) -> None:
    assert not page_may_load(path)
    assert not shared_path_visible(WHOLE, path)
    assert not may_be_artifact(path)


@pytest.mark.parametrize("notes", ["AGENT.MD", "Agent.md", "/agent.MD"])
def test_the_notes_file_is_refused_in_every_spelling(notes: str) -> None:
    assert not shared_path_visible(WHOLE, notes)
    assert not may_be_artifact(notes)


@pytest.mark.parametrize(
    "path",
    [
        "Vendor/contract.pdf",
        "Node_Modules/notes.md",
        "docs/Agent.md",
        "Reports/Agents/summary.html",
        "work/.agentsx/report.html",
    ],
)
def test_names_that_only_resemble_a_gated_one_stay_served(path: str) -> None:
    assert page_may_load(path)
    assert shared_path_visible(WHOLE, path)
    assert may_be_artifact(path)


def test_the_listing_rules_keep_their_spelling() -> None:
    """Hiding a folder in the panel is tidiness, not a gate."""
    assert is_always_hidden_path("vendor/x.js")
    assert not is_always_hidden_path("Vendor/x.js")


@pytest.mark.parametrize(
    "path",
    [
        ".agents/threads/abcdef12/x.md",
        ".Agents/Threads/ABCDEF12/x.md",
        f".agent{_LONG_S}/thread{_LONG_S}/abcdef12/x.md",
        f".agents/{_LONG_S}cratchpad/abcdef12",
        ".agents/tool_results/abcdef12/monid/x.json",
    ],
)
def test_a_thread_folder_is_found_in_every_spelling(path: str) -> None:
    assert thread_folder_name(path) == "abcdef12"
