"""Which roles get a subagent is the definition's to say, and the roster applies it.

The Chief of Staff hands new analysis to a workspace's analyst, so the
analyst-only equity-analyst is in neither its compiled roster nor the summary
its prompt advertises, which both come from the same lookup.
"""

import pytest

from harness.agent.subagents import SubagentDefinition, builtin_subagents
from harness.agent.subagents.merge import deployment_roster
from harness.config.agent import SubagentConfig, SubagentsConfig

#: Every built-in an agent can hand work to, which a check's own is not.
ALL = [name for name, defn in builtin_subagents().items() if defn.roles]


def _roster(role: str, **definitions: SubagentConfig) -> dict[str, SubagentDefinition]:
    enabled = list(dict.fromkeys([*ALL, *definitions]))
    roster = deployment_roster(
        SubagentsConfig(enabled=enabled, definitions=definitions)
    )
    return {defn.name: defn for defn in roster.for_role(role)}


def test_the_chief_of_staff_roster_leaves_out_the_equity_analyst():
    assert list(_roster("chief_of_staff")) == [
        name for name in ALL if name != "equity-analyst"
    ]


def test_the_analyst_roster_keeps_it():
    assert list(_roster("analyst")) == ALL


@pytest.mark.pack("finance")
def test_a_yaml_override_keeps_the_builtins_roles():
    """The YAML cannot say which roles get a subagent, so reshaping the
    equity-analyst must not hand it to the Chief of Staff."""
    patched = {"equity-analyst": SubagentConfig(description="mine")}
    assert _roster("analyst", **patched)["equity-analyst"].description == "mine"
    assert "equity-analyst" not in _roster("chief_of_staff", **patched)


def test_a_new_yaml_subagent_serves_every_role():
    macro = {"macro": SubagentConfig(description="macro desk")}
    for role in ("analyst", "chief_of_staff"):
        assert "macro" in _roster(role, **macro)
