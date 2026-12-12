"""A takedown job takes down every entry its change named, whatever the
source's state when it runs: owed from the change, it is not cancelled by
the thread shared again or the rule opened again before it ran."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from src.server.services.drive import knowledge, knowledge_takedown
from src.server.services.drive.service import Space
from tests.unit.server.services.drive.conftest import NOW

KB = Space(
    "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "org", None, NOW,
    org_id="o1", name="Acme", folder="kb-org", purpose="knowledge",
)


@pytest.mark.asyncio
async def test_a_job_takes_down_what_it_names_and_skips_what_is_down_already(monkeypatch):
    monkeypatch.setattr(knowledge_takedown.space_rows, "get_space", AsyncMock(return_value=KB))
    done: list[tuple[str, str, dict]] = []

    async def take_down(space, root, actor, detail):
        if root == "r2":
            return False  # Nothing of it left.
        done.append((root, actor.user_id, detail))
        return True

    monkeypatch.setattr(knowledge, "take_down_owed", take_down)
    roots = [{"space_id": KB.space_id, "root_entry_id": r} for r in ("r1", "r2", "r3")]
    await knowledge_takedown.run_job(
        {"payload": {"roots": roots, "by": "nate", "reason": "kept_in"}}
    )
    detail = {"by_system": True, "reason": "kept_in"}
    assert done == [("r1", "nate", detail), ("r3", "nate", detail)]
