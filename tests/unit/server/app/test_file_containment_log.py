"""A read or a path refused for leaving the served folders says so in the log
(``[guard:files.containment]``), keyed on the workspace folder; a file that is
simply missing does not."""

from __future__ import annotations

import pytest

from src.server.services.workspace_file_containment import (
    contained_sandbox_path,
    read_contained_sandbox_file,
)
from tests.unit.server.app.test_file_serving_containment import tree  # noqa: F401

_GUARD = "[guard:files.containment]"


def _lines(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith(_GUARD)]


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.mark.asyncio
async def test_a_read_through_a_symlink_out_of_the_root_is_said(tree, caplog) -> None:  # noqa: F811
    with caplog.at_level("WARNING"):
        read = await read_contained_sandbox_file(
            tree.sandbox, f"{tree.root}/work/escape/secret.txt", work_dir=tree.root
        )
    assert read is None
    lines = _lines(caplog)
    assert len(lines) == 1 and "escape/secret.txt" in lines[0]


@pytest.mark.asyncio
async def test_a_missing_file_is_not_a_refusal(tree, caplog) -> None:  # noqa: F811
    with caplog.at_level("WARNING"):
        read = await read_contained_sandbox_file(
            tree.sandbox, f"{tree.root}/work/nothing.txt", work_dir=tree.root
        )
    assert read is None
    assert _lines(caplog) == []


@pytest.mark.asyncio
async def test_a_path_into_the_denied_folder_is_said(tree, caplog) -> None:  # noqa: F811
    with caplog.at_level("WARNING"):
        found = await contained_sandbox_path(
            tree.sandbox, f"{tree.root}/work/reserved/secret.txt", work_dir=tree.root
        )
    assert found is None
    assert len(_lines(caplog)) == 1
