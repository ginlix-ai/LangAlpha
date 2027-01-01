"""Per-model tuning profiles beat the account-wide value, keyed on the model that runs.

This is the behaviour the ``model_preference`` column exists for. Before it, the
three tuning call sites in ``resolve_llm_config`` read the account-wide value
directly, so one compaction threshold was applied to a 200k-context model and a
1M-context one alike. The fix threads ``effective_model`` through ``_tuning``;
these tests pin that thread, because nothing else does.
"""

from unittest.mock import AsyncMock, patch

import pytest

from harness.config.agent import COMPACTION_PROFILES
from tests.unit.server.handlers.test_resolve_llm_config import (
    _make_config,
    _mock_model_config,
)

HANDLER = "src.server.services.llm.config"
USER_MODELS = "src.server.services.llm.user_models"
CLIENTS = "src.server.services.llm.clients"

BIG = "big-context-model"
SMALL = "small-context-model"


async def _resolve(model_pref, request_model=None, slot="primary"):
    from src.server.services.llm.config import resolve_llm_config

    with (
        patch(
            f"{USER_MODELS}.get_model_preference",
            new_callable=AsyncMock,
            return_value=model_pref,
        ),
        patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
        patch(
            "src.llms.llm.LLM.get_model_config",
            return_value=_mock_model_config(
                {"system-default-model", "system-background-model", BIG, SMALL}
            ),
        ),
    ):
        return await resolve_llm_config(
            _make_config(), "user-1", request_model, False, slot=slot
        )


@pytest.fixture
def two_profiles():
    """One account-wide setting, one model overriding it."""
    return {
        "compaction_profile": "relaxed",
        "profiles": {BIG: {"compaction_profile": "aggressive"}},
    }


class TestCompactionProfileIsPerModel:
    @pytest.mark.asyncio
    async def test_profiled_model_uses_its_own_threshold(self, two_profiles):
        config = await _resolve(two_profiles, request_model=BIG)
        assert config.compaction.token_threshold == COMPACTION_PROFILES["aggressive"]["token_threshold"]

    @pytest.mark.asyncio
    async def test_unprofiled_model_falls_through_to_the_account_value(self, two_profiles):
        config = await _resolve(two_profiles, request_model=SMALL)
        assert config.compaction.token_threshold == COMPACTION_PROFILES["relaxed"]["token_threshold"]


class TestProfileIsKeyedOnTheModelThatRuns:
    @pytest.mark.asyncio
    async def test_preferred_model_selects_the_profile(self):
        """No per-request model: the profile must key on the stored preference."""
        config = await _resolve(
            {
                "preferred_model": BIG,
                "compaction_profile": "relaxed",
                "profiles": {BIG: {"compaction_profile": "aggressive"}},
            }
        )
        assert config.compaction.token_threshold == COMPACTION_PROFILES["aggressive"]["token_threshold"]

    @pytest.mark.asyncio
    async def test_background_slot_keys_on_the_background_model(self):
        """A profile on the primary model must not tune a background turn."""
        config = await _resolve(
            {
                "preferred_model": BIG,
                "preferred_background_model": SMALL,
                "compaction_profile": "relaxed",
                "profiles": {BIG: {"compaction_profile": "aggressive"}},
            },
            slot="background",
        )
        assert config.compaction.token_threshold == COMPACTION_PROFILES["relaxed"]["token_threshold"]

    @pytest.mark.asyncio
    async def test_background_profile_applies_on_a_background_turn(self):
        config = await _resolve(
            {
                "preferred_model": BIG,
                "preferred_background_model": SMALL,
                "compaction_profile": "relaxed",
                "profiles": {SMALL: {"compaction_profile": "aggressive"}},
            },
            slot="background",
        )
        assert config.compaction.token_threshold == COMPACTION_PROFILES["aggressive"]["token_threshold"]


class TestProfileShapesThatMustNotCrash:
    @pytest.mark.asyncio
    async def test_unknown_profile_name_falls_through_to_yaml_defaults(self):
        untouched = _make_config().compaction.token_threshold
        config = await _resolve(
            {"profiles": {BIG: {"compaction_profile": "not-a-preset"}}}, request_model=BIG
        )
        assert config.compaction.token_threshold == untouched

    @pytest.mark.asyncio
    @pytest.mark.parametrize("profiles", [None, {}, "not-a-dict", {BIG: "not-a-dict"}])
    async def test_malformed_profiles_do_not_break_resolution(self, profiles):
        config = await _resolve({"compaction_profile": "aggressive", "profiles": profiles})
        assert config.compaction.token_threshold == COMPACTION_PROFILES["aggressive"]["token_threshold"]
