"""The Drive section names the team and organization spaces only for a user
in an organization: ``teams`` is on exactly then."""

from unittest.mock import MagicMock

import pytest

from tests.unit.harness.agent.test_subagent_switch_wiring import _build

SHARED = "- Beside `personal/`, `.agents/drive/` may hold `org/` and `team-<name>/`"


@pytest.mark.parametrize(
    ("features", "drive", "shared"),
    [
        ({"drive": True, "teams": True}, True, True),
        ({"drive": True, "teams": False}, True, False),
        ({"drive": False, "teams": True}, False, False),
    ],
)
def test_the_shared_spaces_follow_the_drive_and_the_organization(features, drive, shared):
    built = _build(
        features=features, sandbox=MagicMock(), mcp_registry=MagicMock(), owner_id="user-1"
    )
    prompt = built["system_prompt"]
    text = prompt if isinstance(prompt, str) else str(prompt.content)
    assert ("<drive_system>" in text) is drive
    assert (SHARED in text) is shared
