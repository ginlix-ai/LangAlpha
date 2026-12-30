"""The finalize marks a completed run with what its suggestion is predicted
from and who paid for its reply, and those marks alone make the run row owe
the ``prompt_suggestion`` job."""

from types import SimpleNamespace

import pytest

from src.server.contracts.turn_kinds import RUN_ORIGIN_META
from src.server.database.runs.hook_jobs import PROMPT_SUGGESTION_HOOK, build_finalize_jobs_from_run_row

from tests.unit.server.services.runs.test_finalize_idle_compaction_stamp import _KEY, _finalized_metadata


def _config(*, on: bool = True, payer: str = "credits"):
    return SimpleNamespace(
        feature_enabled=lambda key: on and key == "prompt_suggestions",
        credential_payer=SimpleNamespace(payer=payer),
        prompt_suggestions=SimpleNamespace(context=None),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("agent_config", "owed"),
    [
        (_config(), ("digest", "credits")),
        (_config(payer="own_key"), ("auto_thread", "own_key")),
        (_config(on=False), None),
    ],
)
async def test_a_turn_owes_the_suggestion_its_settings_ask_for(agent_config, owed):
    metadata = await _finalized_metadata(agent_config)
    run = {
        "conversation_response_id": _KEY[1],
        "conversation_thread_id": _KEY[0],
        "run_seq": 1,
        "metadata": {"user_id": "u-1", RUN_ORIGIN_META: "turn", **metadata},
    }
    jobs = [j for j in build_finalize_jobs_from_run_row(run)("completed") if j.hook_type == PROMPT_SUGGESTION_HOOK]
    assert [(j.payload["context"], j.payload["reply_payer"]) for j in jobs] == ([owed] if owed else [])
