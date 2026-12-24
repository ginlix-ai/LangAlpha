"""A bot whose stored profile no longer runs (its pack was taken out of the
config) runs with ``general``: no pack's parts, never the parts of packs its
owner did not choose. A bot with no stored profile still runs the default."""

from __future__ import annotations

import src.packs as packs
from harness.agent.parts import AgentPart
from src.packs import Pack
from src.server.agent_runtime.part import RUNTIME
from src.server.services import agent_profiles
from src.server.services.agent_profiles import TurnScope
from src.server.services.bots.profile import BotTurn


def _bot(profile: str | None) -> BotTurn:
    return BotTurn(
        name="Ada",
        handle="ada",
        description="",
        keeps_description=False,
        work_style="auto",
        reply_style="one_answer",
        hands_to=None,
        profile_name=profile,
    )


def test_a_profile_whose_pack_left_runs_general_not_the_pack_that_remains(deploy):
    # The owner chose finance; the deployment now runs only another pack.
    notes = Pack(name="notes", agent=AgentPart(name="notes"))
    deploy("notes", on_disk=(*packs.available_packs().values(), notes))

    assert agent_profiles.default_profile() == "notes"
    assert agent_profiles.scope_parts("finance") == (RUNTIME,)
    assert TurnScope.of(_bot("finance")).parts == (RUNTIME,)
    assert agent_profiles.running_name("finance") == "general"
    assert agent_profiles.tool_words("finance") == agent_profiles.tool_words("general")
    assert agent_profiles.switches("finance") == agent_profiles.switches("general")
    # No stored profile: the default, every installed part, as before.
    assert agent_profiles.running_name(None) is None
    assert TurnScope.of(_bot(None)).parts is None
    assert agent_profiles.running_name("notes") == "notes"


def test_a_profile_gone_from_several_runs_general_not_all(deploy):
    notes = Pack(name="notes", agent=AgentPart(name="notes"))
    deploy("finance", "notes", on_disk=(*packs.available_packs().values(), notes))

    assert agent_profiles.scope_parts("crypto") == (RUNTIME,)
    assert agent_profiles.running_name("crypto") == "general"
    assert agent_profiles.scope_parts(None) is None
