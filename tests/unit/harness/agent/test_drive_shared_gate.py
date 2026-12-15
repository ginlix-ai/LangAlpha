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


KNOWLEDGE = "- `.agents/drive/kb-org/` and `.agents/drive/kb-team-<name>/` are the knowledge bases"


@pytest.mark.parametrize(
    ("features", "knowledge"),
    [
        ({"drive": True, "teams": True, "org_library": True}, True),
        ({"drive": True, "teams": True, "org_library": False}, False),
        ({"drive": True, "teams": False, "org_library": True}, False),
        ({"drive": False, "teams": True, "org_library": True}, False),
    ],
)
def test_the_knowledge_bases_follow_the_shared_spaces_and_their_feature(features, knowledge):
    built = _build(
        features=features, sandbox=MagicMock(), mcp_registry=MagicMock(), owner_id="user-1"
    )
    prompt = built["system_prompt"]
    text = prompt if isinstance(prompt, str) else str(prompt.content)
    assert (KNOWLEDGE in text) is knowledge


PERSONAL = "`.agents/drive/personal/`"


ALL_ON = {"drive": True, "teams": True, "org_library": True}


@pytest.mark.parametrize(
    ("features", "holder", "knowledge"),
    [
        (ALL_ON, ALL_ON, True),
        (ALL_ON, {"drive": True, "teams": False, "org_library": True}, True),
        (ALL_ON, {"drive": True, "teams": True, "org_library": False}, False),
        (ALL_ON, {"drive": False, "teams": True, "org_library": True}, False),
        # The holder's, as its organization grants them, not the sender's:
        # a sender who turned their own Drive off still reaches them here.
        ({"drive": False, "teams": True, "org_library": True}, ALL_ON, True),
        # No account could be read for the holder.
        (ALL_ON, None, False),
    ],
)
def test_a_shared_workspace_names_its_knowledge_bases_and_nothing_else_of_the_drive(
    features, holder, knowledge
):
    """Its holder reaches the organization's knowledge base and its team's,
    and has no Drive of its own, so the section holds the one line."""
    built = _build(
        features=features,
        holder_features=holder,
        sandbox=MagicMock(),
        mcp_registry=MagicMock(),
        owner_id="holder-1",
        own_data=False,
    )
    prompt = built["system_prompt"]
    text = prompt if isinstance(prompt, str) else str(prompt.content)
    assert ("<drive_system>" in text) is knowledge
    assert (KNOWLEDGE in text) is knowledge
    assert SHARED not in text
    assert PERSONAL not in text
    if knowledge:
        section = text.split("<drive_system>\n", 1)[1].split("</drive_system>", 1)[0]
        assert section.startswith(KNOWLEDGE)
        assert section.count("\n- ") == 0


def test_a_subagent_in_a_shared_workspace_names_its_knowledge_bases_alone():
    from types import SimpleNamespace

    from harness.agent.filesystem_routes import DriveView
    from harness.agent.subagents.compiler import SubagentCompiler
    from harness.agent.subagents.definition import SubagentDefinition

    defn = SubagentDefinition(
        name="helper", description="d", role_prompt="Do the task.", tools=["filesystem", "bash"]
    )
    tool_sets = {name: [SimpleNamespace(name=name)] for name in ("filesystem", "bash")}

    def compiled(**drive):
        return SubagentCompiler(tool_sets=tool_sets, drive=DriveView(**drive)).compile(defn)[
            "system_prompt"
        ]

    holder = compiled(knowledge=True)
    assert "<drive_system>" in holder and KNOWLEDGE in holder
    assert SHARED not in holder and PERSONAL not in holder
    member = compiled(personal=True, shared=True, knowledge=True)
    assert KNOWLEDGE in member and SHARED in member and PERSONAL in member
    assert "<drive_system>" not in compiled()


def test_a_connected_space_does_not_need_the_knowledge_base_or_personal_drive():
    built = _build(
        features={"drive": False},
        holder_features={"drive": True, "org_library": False},
        holder_drive=True,
        sandbox=MagicMock(),
        mcp_registry=MagicMock(),
        owner_id="shared-1",
        own_data=False,
    )
    prompt = built["system_prompt"]
    text = prompt if isinstance(prompt, str) else str(prompt.content)
    assert "la drive spaces" in text and "even in a private chat" in text
    assert PERSONAL not in text and KNOWLEDGE not in text
