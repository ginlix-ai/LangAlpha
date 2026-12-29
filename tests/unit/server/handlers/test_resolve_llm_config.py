"""
Tests for resolve_llm_config() and related model resolution in chat/llm_config.py.

Covers:
- Model priority: per-request > user preference > system default
- Primary vs background slot model field selection
- User preference application (compaction, fetch, fallback overrides)
- BYOK client resolution path
- OAuth client resolution path
- Reasoning effort priority: per-request > user pref > None
- the speed each client runs
- Custom model with BYOK disabled falls back to system default
"""

from collections import Counter
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.agent import AgentConfig, LLMConfig, SubagentConfig
from harness.config.core import SandboxConfig
from harness.config.core import (
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SecurityConfig,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


HANDLER = "src.server.services.llm.config"
CLIENTS = "src.server.services.llm.clients"
USER_MODELS = "src.server.services.llm.user_models"


def _make_config(**llm_overrides) -> AgentConfig:
    """Create a minimal AgentConfig for testing model resolution."""
    llm_defaults = {"name": "system-default-model", "background": "system-background-model"}
    llm_defaults.update(llm_overrides)
    return AgentConfig(
        llm=LLMConfig(**llm_defaults),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )


def _mock_model_config(system_models=None):
    """Create a mock ModelConfig that knows about system models."""
    if system_models is None:
        system_models = {"system-default-model", "system-background-model", "gpt-4o"}
    mc = MagicMock()
    mc.get_model_config.side_effect = lambda name: {"provider": "openai"} if name in system_models else None
    mc.get_provider_info.return_value = {}
    mc.get_parent_provider.return_value = "openai"
    return mc


@pytest.fixture
def base_config():
    return _make_config()


# ---------------------------------------------------------------------------
# Model priority: per-request > user preference > system default
# ---------------------------------------------------------------------------


class TestModelPriority:
    @pytest.mark.asyncio
    async def test_turn_uses_committed_feature_choices(self, base_config):
        from src.server.services.llm.config import resolve_llm_config

        async def preferences(user_id, *, cached=True):
            # The cache predates both opt-outs. Even a fresh row may contain
            # an old model setting that conflicts with the server's Browser flag.
            return {
                "other_preference": {"feature_overrides": {"browser": cached, "bots": cached}},
                "model_preference": {"feature_overrides": {"browser": True, "org_connectors": True}},
            }

        with (
            patch("src.server.database.user.get_user_preferences", preferences),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=_mock_model_config()),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.feature_enabled("browser") is False
        assert config.feature_enabled("bots") is False
        assert config.feature_enabled("org_connectors") is False

    @pytest.mark.asyncio
    async def test_system_default_used(self, base_config):
        """No per-request or preference → system default."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.name == "system-default-model"

    @pytest.mark.asyncio
    async def test_user_preference_overrides_default(self, base_config):
        """User preferred_model overrides system default."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "gpt-4o"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.name == "gpt-4o"

    @pytest.mark.asyncio
    async def test_per_request_overrides_preference(self, base_config):
        """Per-request llm_model overrides both preference and default."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "gpt-4o"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", "gpt-4o", False
            )
        assert config.llm.name == "gpt-4o"

    @pytest.mark.asyncio
    async def test_does_not_mutate_base_config(self, base_config):
        """resolve_llm_config should deep-copy, not mutate the base config."""
        from src.server.services.llm.config import resolve_llm_config

        original_name = base_config.llm.name
        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "gpt-4o"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        # Returned config changed, but base_config unchanged
        assert config.llm.name == "gpt-4o"
        assert base_config.llm.name == original_name


# ---------------------------------------------------------------------------
# Primary vs Background slot
# ---------------------------------------------------------------------------


class TestModeModelField:
    @pytest.mark.asyncio
    async def test_background_slot_uses_background_field(self, base_config):
        """The Background slot reads/writes the 'background' field, not 'name'."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, False, slot="background"
            )
        # Should use background field default
        assert config.llm.background == "system-background-model"

    @pytest.mark.asyncio
    async def test_background_slot_per_request_override(self, base_config):
        """Per-request model in the background slot sets the background field."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", "gpt-4o", False, slot="background"
            )
        assert config.llm.background == "gpt-4o"

    @pytest.mark.asyncio
    async def test_background_slot_user_preference(self, base_config):
        """The Background slot uses the preferred_background_model preference key."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_background_model": "gpt-4o"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, False, slot="background"
            )
        assert config.llm.background == "gpt-4o"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "pref, expected",
        [
            # No background default saved: background runs the saved primary.
            ({"preferred_model": "gpt-4o"}, "gpt-4o"),
            ({"preferred_model": "gpt-4o", "background_follows": "primary"}, "gpt-4o"),
            # Auto for background: the deployment's background model, primary or not.
            ({"preferred_model": "gpt-4o", "background_follows": "deployment"}, "system-background-model"),
        ],
    )
    async def test_background_slot_unset_default(self, base_config, pref, expected):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value=pref),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, False, slot="background"
            )
        assert config.llm.background == expected


# ---------------------------------------------------------------------------
# User preference overrides for other model fields
# ---------------------------------------------------------------------------


class TestOtherModelPreferences:
    # Every name saved below is a live model: a retired one is dropped before
    # it reaches the config (see ``TestStaleModelPreference``).
    CATALOG = {
        "system-default-model", "system-background-model",
        "gpt-4o-mini", "legacy-model", "model-a", "model-b",
    }

    @pytest.mark.asyncio
    async def test_compaction_model_preference(self, base_config):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"compaction_model": "gpt-4o-mini"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.compaction == "gpt-4o-mini"

    @pytest.mark.asyncio
    async def test_legacy_summarization_model_preference(self, base_config):
        """Platform DB may still carry the legacy ``summarization_model`` key."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"summarization_model": "gpt-4o-mini"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.compaction == "gpt-4o-mini"

    @pytest.mark.asyncio
    async def test_compaction_model_wins_when_both_keys_present(self, base_config):
        """New ``compaction_model`` must override legacy ``summarization_model``."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={
                    "compaction_model": "gpt-4o-mini",
                    "summarization_model": "legacy-model",
                },
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.compaction == "gpt-4o-mini"

    @pytest.mark.asyncio
    async def test_fetch_model_preference(self, base_config):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fetch_model": "gpt-4o-mini"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.fetch == "gpt-4o-mini"

    @pytest.mark.asyncio
    async def test_fallback_models_preference(self, base_config):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["model-a", "model-b"]},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock()),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        assert config.llm.fallback == ["model-a", "model-b"]

    @pytest.mark.asyncio
    async def test_the_fallback_chain_drops_repeats_but_keeps_the_turns_model(self, base_config):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(self.CATALOG)
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={
                    "fallback_models": ["system-default-model", "model-a", "model-a", "model-b"]
                },
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock()),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        # A subagent on another model may still fall back to the turn's; the
        # resilience middleware drops it for the turn's own requests.
        assert config.llm.fallback == ["system-default-model", "model-a", "model-b"]
        assert config.fallback_llm_names == ["system-default-model", "model-a", "model-b"]

    @pytest.mark.asyncio
    async def test_compaction_profile_aggressive_applies_preset(self, base_config):
        from src.server.services.llm.config import resolve_llm_config
        from harness.config.agent import COMPACTION_PROFILES

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"compaction_profile": "aggressive"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        preset = COMPACTION_PROFILES["aggressive"]
        assert config.compaction.token_threshold == preset["token_threshold"]

    @pytest.mark.asyncio
    async def test_compaction_profile_extended_applies_preset(self, base_config):
        from src.server.services.llm.config import resolve_llm_config
        from harness.config.agent import COMPACTION_PROFILES

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"compaction_profile": "extended"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        preset = COMPACTION_PROFILES["extended"]
        assert config.compaction.token_threshold == preset["token_threshold"]

    @pytest.mark.asyncio
    async def test_compaction_profile_relaxed_applies_preset(self, base_config):
        """Relaxed profile targets 1M-context models with a 300k threshold."""
        from src.server.services.llm.config import resolve_llm_config
        from harness.config.agent import COMPACTION_PROFILES

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"compaction_profile": "relaxed"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)
        preset = COMPACTION_PROFILES["relaxed"]
        assert config.compaction.token_threshold == preset["token_threshold"]

    @pytest.mark.asyncio
    async def test_compaction_profile_invalid_falls_through_to_yaml(self, base_config):
        """Unknown strings and non-string values leave compaction config unchanged."""
        from src.server.services.llm.config import resolve_llm_config

        baseline = base_config.compaction.model_copy(deep=True)
        mock_mc = _mock_model_config()
        for bad in ("nonsense", "", 123, None, {"aggressive": True}):
            with (
                patch(
                    f"{USER_MODELS}.get_model_preference",
                    new_callable=AsyncMock,
                    return_value={"compaction_profile": bad},
                ),
                patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
                patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            ):
                config = await resolve_llm_config(base_config, "user-1", None, False)
            assert config.compaction.token_threshold == baseline.token_threshold
            assert config.compaction.keep_tokens == baseline.keep_tokens


# ---------------------------------------------------------------------------
# Reasoning effort priority
# ---------------------------------------------------------------------------


class TestReasoningEffort:
    @pytest.mark.asyncio
    async def test_per_request_reasoning(self, base_config):
        """Per-request reasoning_effort takes precedence."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        mock_llm = MagicMock()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"reasoning_effort": "low"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=mock_llm) as mock_create,
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, reasoning_effort="high"
            )
        # Should use per-request "high", not pref "low"
        # The fetch role builds its own client for the background model; only the
        # main model's call carries the turn's level.
        main_calls = [c for c in mock_create.call_args_list if c.args[0] == "system-default-model"]
        assert len(main_calls) == 1
        assert main_calls[0].kwargs.get("reasoning_effort") == "high"

    @pytest.mark.asyncio
    async def test_user_pref_reasoning(self, base_config):
        """User pref reasoning_effort used when no per-request value."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        mock_llm = MagicMock()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"reasoning_effort": "low"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=mock_llm) as mock_create,
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, reasoning_effort=None
            )
        # The fetch role builds its own client for the background model; only the
        # main model's call carries the turn's level.
        main_calls = [c for c in mock_create.call_args_list if c.args[0] == "system-default-model"]
        assert len(main_calls) == 1
        assert main_calls[0].kwargs.get("reasoning_effort") == "low"


# ---------------------------------------------------------------------------
# BYOK path
# ---------------------------------------------------------------------------


class TestBYOKResolution:
    @pytest.mark.asyncio
    async def test_byok_client_injected(self, base_config):
        """When BYOK is active, a fresh LLM client should be created and injected."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        mock_byok_llm = MagicMock(name="byok-llm-client")
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                return_value=mock_byok_llm,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, True  # is_byok=True
            )
        assert config.llm_client is mock_byok_llm

    @pytest.mark.asyncio
    async def test_byok_not_active_no_client(self, base_config):
        """When is_byok=False, BYOK resolution is skipped."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
            ) as mock_resolve,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False
            )
        mock_resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_default_platform_path_stashes_cache_key(self, base_config):
        """Regression: the default platform path (no OAuth, no BYOK, no
        reasoning) must stash ``thread_id`` on ``config.cache_key`` so the
        lazy ``AgentConfig.get_llm_client()`` can pass it through to
        ``create_llm(cache_key=...)``. Without this, the most common chat
        path silently drops ``prompt_cache_key``."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(f"{CLIENTS}.resolve_byok_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config,
                "user-1",
                None,
                False,
                thread_id="thread-platform-path",
            )
        assert config.llm_client is None  # lazy build via get_llm_client()
        assert config.cache_key == "thread-platform-path"


# ---------------------------------------------------------------------------
# OAuth path
# ---------------------------------------------------------------------------


class TestOAuthResolution:
    @pytest.mark.asyncio
    async def test_oauth_takes_precedence_over_byok(self, base_config):
        """OAuth client is tried first; if found, BYOK is skipped."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        mock_oauth_llm = MagicMock(name="oauth-llm-client")
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=mock_oauth_llm,
            ),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
            ) as mock_byok,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, True  # is_byok=True
            )
        assert config.llm_client is mock_oauth_llm
        mock_byok.assert_not_awaited()


# ---------------------------------------------------------------------------
# Custom model + BYOK disabled → fallback
# ---------------------------------------------------------------------------


class TestCustomModelFallback:
    @pytest.mark.asyncio
    async def test_custom_model_without_byok_raises_byok_required(self, base_config):
        """Custom model selected but BYOK disabled → raise byok_key_required with a
        CTA link, so the user sees a clear 'enable BYOK and add a key' banner
        instead of a silent downgrade to the platform default."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        # Model not in system models → treated as custom
        mock_mc = _mock_model_config(system_models={"system-default-model", "system-background-model"})
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "my-custom-model"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value={"name": "my-custom-model", "model_id": "gpt-4o", "provider": "openai"},
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            with pytest.raises(HTTPException) as excinfo:
                await resolve_llm_config(
                    base_config, "user-1", None, False  # is_byok=False
                )
        detail = excinfo.value.detail
        assert isinstance(detail, dict)
        assert detail.get("type") == "byok_key_required"
        assert "my-custom-model" in detail.get("message", "")
        assert detail.get("link", {}).get("url")

    @pytest.mark.asyncio
    async def test_custom_model_byok_on_no_key_raises_byok_required(self, base_config):
        """Custom model selected, BYOK on, but no key stored → raise byok_key_required.
        This is the K2.6 regression: previously crashed downstream with
        'Model K2.6 not found in models.json'."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(system_models={"system-default-model", "system-background-model"})
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "K2.6"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value={"name": "K2.6", "model_id": "moonshot-v1-8k", "provider": "moonshot"},
            ),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                return_value=None,  # no key stored
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            with pytest.raises(HTTPException) as excinfo:
                await resolve_llm_config(
                    base_config, "user-1", None, True  # is_byok=True
                )
        assert excinfo.value.detail.get("type") == "byok_key_required"

    @pytest.mark.asyncio
    async def test_custom_model_byok_on_with_key_returns_custom_client(self, base_config):
        """Custom model + BYOK on + key present → BYOK client is injected (no error)."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(system_models={"system-default-model", "system-background-model"})
        mock_client = MagicMock(name="custom-byok-client")
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "my-custom"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value={"name": "my-custom", "model_id": "gpt-4o", "provider": "openai"},
            ),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                return_value=mock_client,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, True)
        assert config.llm_client is mock_client
        assert config.llm.name == "my-custom"

    @pytest.mark.asyncio
    async def test_collision_classified_as_custom_shadows_system(self, base_config):
        """Shadow semantics: when a user's ``custom_models`` entry and a
        built-in share the same ``name``, the custom entry wins. The custom
        entry's ``input_modalities`` (and routing) must take precedence over
        the built-in's metadata."""
        from src.server.services.llm.config import resolve_llm_config

        # gpt-4o exists as a system model AND the user has a custom entry
        # with the same name — the variant-routing use case.
        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "gpt-4o"}
        )
        mock_client = MagicMock(name="custom-byok-client")
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"preferred_model": "gpt-4o"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value={
                    "name": "gpt-4o",
                    "model_id": "gpt-4o",
                    "provider": "my-openai",
                    "input_modalities": ["text", "image"],
                },
            ),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                return_value=mock_client,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, True)
        # Custom path wins; BYOK client built through the custom provider.
        assert config.llm_client is mock_client
        # Custom modalities ARE threaded onto the resolved config.
        assert getattr(config, "input_modalities", None) == ["text", "image"]

    @pytest.mark.asyncio
    async def test_custom_model_on_builtin_variant_prefers_variant_key(self):
        """Custom model routed through a built-in variant (e.g. ``moonshot-coding``)
        should resolve the BYOK key against the variant's own slug before walking
        up to the parent. The wizard stores the key under ``moonshot-coding`` —
        looking it up under ``moonshot`` would falsely raise ``byok_key_required``.
        """
        from src.server.services.llm.clients import _resolve_custom_model_byok

        mc = MagicMock()
        mc.get_parent_provider.return_value = "moonshot"
        mc.get_child_variants.return_value = ["moonshot-coding"]
        mc.get_provider_info.return_value = {"base_url": "https://api.kimi.com/coding"}

        async def _batch_lookup(user_id, providers):
            # Key is stored under the variant, not the parent.
            return {
                p: {"api_key": "user-kimi-key", "base_url": None}
                for p in providers
                if p == "moonshot-coding"
            }

        with (
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,  # no custom provider, this is a built-in variant
            ),
            patch(
                "src.server.database.api_keys.get_byok_configs_for_providers",
                new_callable=AsyncMock,
                side_effect=_batch_lookup,
            ),
        ):
            byok_config, base_url, _, _ = await _resolve_custom_model_byok(
                "user-1",
                "kimi-k2.6",
                {"name": "kimi-k2.6", "model_id": "kimi-k2.6", "provider": "moonshot-coding"},
                mc,
            )

        assert byok_config == {"api_key": "user-kimi-key", "base_url": None}
        # Variant's declared base_url is honored when key row has none.
        assert base_url == "https://api.kimi.com/coding"

    @pytest.mark.asyncio
    async def test_custom_model_on_parent_descends_to_variant_key(self):
        """Mirror of the variant→parent walk: custom model tagged with the
        parent slug (``moonshot``) should fall through to any configured
        sibling variant (``moonshot-coding``) when the parent has no key.
        This covers the flow where the user added a custom model under the
        parent in Settings but their only key is on the coding-plan variant.
        """
        from src.server.services.llm.clients import _resolve_custom_model_byok

        mc = MagicMock()
        # Parent has no further parent — get_parent_provider returns self.
        mc.get_parent_provider.return_value = "moonshot"
        mc.get_child_variants.return_value = ["moonshot-coding"]
        # Each its own connection, as two providers without routes are.
        mc.connection_of.side_effect = lambda provider: provider

        def _provider_info(name):
            if name == "moonshot-coding":
                return {"base_url": "https://api.kimi.com/coding"}
            return {"base_url": "https://api.moonshot.cn/v1"}

        mc.get_provider_info.side_effect = _provider_info

        async def _batch_lookup(user_id, providers):
            return {
                p: {"api_key": "user-kimi-coding-key", "base_url": None}
                for p in providers
                if p == "moonshot-coding"
            }

        with (
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "src.server.database.api_keys.get_byok_configs_for_providers",
                new_callable=AsyncMock,
                side_effect=_batch_lookup,
            ),
        ):
            byok_config, base_url, _, _ = await _resolve_custom_model_byok(
                "user-1",
                "kimi-custom",
                {"name": "kimi-custom", "model_id": "kimi-custom", "provider": "moonshot"},
                mc,
            )

        assert byok_config == {"api_key": "user-kimi-coding-key", "base_url": None}
        # Must use the variant's base_url, not the parent's — the key only
        # works against the variant's endpoint.
        assert base_url == "https://api.kimi.com/coding"

    @pytest.mark.asyncio
    async def test_custom_fallback_without_key_skipped_without_crash(self, base_config):
        """A custom fallback model without a BYOK key is silently skipped with a
        warning instead of crashing the whole request via create_llm()."""
        from src.server.services.llm.config import resolve_llm_config

        # Only the main model is in models.json; "my-fallback" is custom.
        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model"}
        )

        async def _byok_side_effect(user_id, model_name, is_byok, *args, **kwargs):
            # Main model has a key; fallback custom does not.
            if model_name == "system-default-model":
                return MagicMock(name="main-client")
            return None

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={
                    "fallback_models": ["my-fallback"],
                    "custom_models": [
                        {"name": "my-fallback", "model_id": "my-fallback", "provider": "openai"}
                    ],
                },
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                side_effect=_byok_side_effect,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, True)

        # Custom fallback dropped silently; no crash from create_llm().
        assert config.fallback_llm_clients == []
        assert config.fallback_llm_names == []
        from harness.agent.middleware.model_resilience import build_fallback_pairs

        with patch("src.llms.get_llm_by_type") as factory:
            assert build_fallback_pairs(config) == []
            factory.assert_not_called()


# ---------------------------------------------------------------------------
# speed
# ---------------------------------------------------------------------------


class TestSpeed:
    @pytest.mark.asyncio
    async def test_the_turns_own_speed(self, base_config):
        """What the turn asks for reaches the OAuth resolver."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock(metadata={})),
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, speed="fast"
            )
        # Roles resolve after the main model and never run fast,
        # so it is asserted on the main model's own call.
        main_call = next(c for c in mock_oauth.call_args_list if c.args[1] == "system-default-model")
        assert main_call.kwargs.get("speed") == "fast"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("run", "speed"),
        [
            ({}, "fast"),
            ({"use": "wakeup"}, "fast"),
            ({"use": "automation"}, "standard"),
            ({"user_facing": False}, "flex"),
            ({"user_facing": False, "speed": "standard"}, "standard"),
        ],
    )
    async def test_the_saved_speed_goes_by_what_the_run_is_for(self, base_config, run, speed):
        """The chat's own speed never reaches a call nobody is waiting on."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"speed": "fast", "background_speed": "flex"},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock(metadata={})),
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, **run
            )
        # Roles resolve after the main model and never run fast,
        # so it is asserted on the main model's own call.
        main_call = next(c for c in mock_oauth.call_args_list if c.args[1] == "system-default-model")
        assert main_call.kwargs.get("speed") == speed


class TestTuningReachesEveryClient:
    """Each client is tuned against the model it will actually run.

    Resolving once for the composer's pick and reusing the answer is what let a
    fallback be charged the primary's speed, and what left a subagent running a
    manifest default while the matrix said otherwise.
    """

    @staticmethod
    def _offers_by_model(mock_oauth):
        """Every tuning each model was offered, in call order, keyed by name.

        The main client resolves first, before the roles. A model can be
        offered twice: the compaction role runs the turn's model, and
        ``compaction_fallback`` the turn's first fallback, at the summary level.
        """
        offers: dict = {}
        for call in mock_oauth.call_args_list:
            offers.setdefault(call.args[1], []).append({
                "reasoning_effort": call.args[2],
                "speed": call.kwargs.get("speed"),
            })
        return offers

    @pytest.mark.asyncio
    async def test_a_fallback_is_tuned_for_itself_not_for_the_model_it_replaces(
        self, base_config
    ):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "spare"}
        )
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={
                    "fallback_models": ["spare"],
                    "profiles": {
                        "system-default-model": {"speed": "fast", "reasoning_effort": "high"},
                        "spare": {"speed": "standard", "reasoning_effort": "low"},
                    },
                },
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            # An effort opens the platform-fallback path; what is under test is
            # what each model was offered, not what the factory builds from it.
            patch("src.llms.llm.create_llm", return_value=MagicMock()),
        ):
            await resolve_llm_config(base_config, "user-1", None, False)

        offers = self._offers_by_model(mock_oauth)
        assert offers["system-default-model"][0] == {
            "reasoning_effort": "high", "speed": "fast",
        }
        # The spare said it is not fast. Standing in for a fast model does not
        # change that, and it must not be billed as though it did, as the turn's
        # fallback or as the summary's.
        assert {"reasoning_effort": "low", "speed": "standard"} in offers["spare"]
        assert all(offer["speed"] == "standard" for offer in offers["spare"])

    @pytest.mark.asyncio
    async def test_a_fallback_still_takes_the_turns_own_override(self, base_config):
        """It stands in for the model the request named, so "harder this turn"
        follows it across the failover."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "spare"}
        )
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={
                    "fallback_models": ["spare"],
                    "profiles": {"spare": {"reasoning_effort": "low"}},
                },
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            # An effort opens the platform-fallback path; what is under test is
            # what each model was offered, not what the factory builds from it.
            patch("src.llms.llm.create_llm", return_value=MagicMock()),
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, reasoning_effort="high"
            )

        # The summary's fallback runs the spare at the summary level, which
        # this ladder-less mock leaves unset; the override is not the summary's.
        efforts = [offer["reasoning_effort"] for offer in self._offers_by_model(mock_oauth)["spare"]]
        assert Counter(efforts) == Counter(["high", None])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("turn", "saved", "runs_fast"),
        [
            ("fast", None, False), ("fast", "fast", True), (None, "fast", False),
            ("standard", "fast", False),
        ],
    )
    async def test_a_fallback_runs_fast_only_by_its_own_settings(
        self, base_config, turn, saved, runs_fast
    ):
        """Fast is picked at the named model's price, and the composer sends the
        speed it shows on every turn, so it says nothing of a fallback."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "spare"}
        )
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["spare"], "profiles": {"spare": {"speed": saved}}},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock(metadata={})),
        ):
            await resolve_llm_config(base_config, "user-1", None, False, speed=turn)

        offers = self._offers_by_model(mock_oauth)["spare"]
        assert any(offer["speed"] == "fast" for offer in offers) is runs_fast

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("turn", "helpers"), [("flex", "flex"), ("fast", "standard")])
    async def test_every_helper_takes_the_turns_flex_and_never_its_fast(self, base_config, turn, helpers):
        """Fast is bought per call, so one Fast turn must not become N, even
        where the helper's own model saves Fast. Flex was picked for its price,
        which helpers at full price would undo."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "sub-model", "spare"}
        )
        base_config.subagents.definitions = {"desk": SubagentConfig(description="Desk", model="sub-model")}
        base_config.subagents.enabled = ["desk"]
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["spare"], "profiles": {"sub-model": {"speed": "fast"}}},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.llms.llm.create_llm", return_value=MagicMock(metadata={})),
        ):
            await resolve_llm_config(base_config, "user-1", None, False, speed=turn)

        offers = self._offers_by_model(mock_oauth)
        assert offers.pop("system-default-model")[0]["speed"] == turn
        assert "sub-model" in offers and "spare" in offers
        assert {offer["speed"] for each in offers.values() for offer in each} == {helpers}

    @pytest.mark.asyncio
    async def test_a_subagent_runs_its_own_models_level_not_the_requests(
        self, base_config
    ):
        """The override names the composer's pick. A subagent pinned elsewhere
        is a different model, and takes that model's own setting."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "sub-model"}
        )
        # Pinned to its own model, with no level of its own.
        base_config.subagents.definitions = {
            "desk": SubagentConfig(description="Desk", model="sub-model"),
        }
        base_config.subagents.enabled = ["desk"]

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"profiles": {"sub-model": {"reasoning_effort": "medium"}}},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ) as mock_oauth,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            # An effort opens the platform-fallback path; what is under test is
            # what each model was offered, not what the factory builds from it.
            patch("src.llms.llm.create_llm", return_value=MagicMock()),
        ):
            await resolve_llm_config(
                base_config, "user-1", None, False, reasoning_effort="high"
            )

        offers = self._offers_by_model(mock_oauth)
        assert offers["system-default-model"][0]["reasoning_effort"] == "high"
        # Priority is bought per call; one fast turn must not become N.
        assert offers["sub-model"] == [{"reasoning_effort": "medium", "speed": "standard"}]


# ---------------------------------------------------------------------------
# _resolve_one error handling (fallback model resolution)
# ---------------------------------------------------------------------------


class TestResolveOneFallbackGuard:
    @pytest.mark.asyncio
    async def test_resolve_one_catches_exception_from_oauth(self, base_config):
        """If resolve_oauth_llm_client raises for a fallback model, it should be skipped (not crash)."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(system_models={"system-default-model", "system-background-model", "oauth-model"})

        async def _oauth_side_effect(user_id, model_name, *args, **kwargs):
            if model_name == "oauth-model":
                raise Exception("OAuth token expired")
            return None

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["oauth-model"]},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                side_effect=_oauth_side_effect,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        # The fallback should be skipped, not crash the whole request
        assert config.llm.name == "system-default-model"
        # No fallback clients resolved (the one model failed)
        assert config.fallback_llm_clients == []
        assert config.fallback_llm_names == []
        from harness.agent.middleware.model_resilience import build_fallback_pairs

        with patch("src.llms.get_llm_by_type") as factory:
            assert build_fallback_pairs(config) == []
            factory.assert_not_called()

    @pytest.mark.asyncio
    async def test_mixed_fallback_valid_and_invalid(self, base_config):
        """Mixed fallback list: valid API-key model resolves, invalid OAuth model is skipped."""
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "valid-model", "oauth-model"}
        )
        mock_valid_client = MagicMock(name="valid-fallback-client")

        async def _oauth_side_effect(user_id, model_name, *args, **kwargs):
            if model_name == "oauth-model":
                raise Exception("OAuth provider not configured")
            return None

        async def _byok_side_effect(user_id, model_name, is_byok, *args, **kwargs):
            if model_name == "valid-model":
                return mock_valid_client
            return None

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["valid-model", "oauth-model"]},
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                side_effect=_oauth_side_effect,
            ),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                side_effect=_byok_side_effect,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, True)

        # Valid model resolved, invalid skipped
        assert len(config.fallback_llm_clients) == 1
        assert config.fallback_llm_clients[0] is mock_valid_client
        # Names stay aligned index-for-index with clients (skips drop from both)
        assert config.fallback_llm_names == ["valid-model"]


# ---------------------------------------------------------------------------
# Classification call-site accounting — guards against accidental extra
# classifications in resolve_llm_config / _resolve_one. Inner helpers
# (resolve_byok_llm_client) are mocked here, so this test only covers the
# outer orchestration layer; their own cheap self-classification is fine.
# ---------------------------------------------------------------------------


class TestClassifyModelDirect:
    """Direct unit tests for ``classify_model`` — the central entry point that
    answers 'is this name system, custom, or unknown?'. Shadow semantics: a
    user's custom entry wins when its name collides with a built-in, so a
    user can route ``gpt-5`` through their own endpoint."""

    @pytest.mark.asyncio
    async def test_returns_custom_when_user_has_entry(self):
        from src.server.services.llm.user_models import ModelSource, classify_model

        custom_entry = {"name": "my-model", "model_id": "m1", "provider": "my-provider"}
        with patch(
            f"{USER_MODELS}.get_custom_model_config",
            new_callable=AsyncMock,
            return_value=custom_entry,
        ):
            source, cfg = await classify_model("user-1", "my-model")

        assert source == ModelSource.CUSTOM
        assert cfg is custom_entry

    @pytest.mark.asyncio
    async def test_returns_system_when_only_in_manifest(self):
        from src.server.services.llm.user_models import ModelSource, classify_model

        system_info = {"provider": "openai", "model_id": "gpt-5.6-sol"}
        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = system_info
        with (
            patch(f"{USER_MODELS}.get_custom_model_config", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            source, cfg = await classify_model("user-1", "gpt-5.6-sol")

        assert source == ModelSource.SYSTEM
        assert cfg is system_info

    @pytest.mark.asyncio
    async def test_returns_unknown_when_neither(self):
        from src.server.services.llm.user_models import ModelSource, classify_model

        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = None
        with (
            patch(f"{USER_MODELS}.get_custom_model_config", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            source, cfg = await classify_model("user-1", "no-such-model")

        assert source == ModelSource.UNKNOWN
        assert cfg == {}

    @pytest.mark.asyncio
    async def test_custom_shadows_system_on_name_collision(self):
        """When a name appears in BOTH custom and manifest, custom wins.
        Regression guard for the shadow-semantics flip — without it, a user's
        ``gpt-5`` custom entry would be invisible at routing time."""
        from src.server.services.llm.user_models import ModelSource, classify_model

        custom_entry = {"name": "gpt-5", "model_id": "gpt-5", "provider": "my-openai"}
        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = {"provider": "openai", "model_id": "gpt-5"}
        with (
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=custom_entry,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            source, cfg = await classify_model("user-1", "gpt-5")

        assert source == ModelSource.CUSTOM
        assert cfg is custom_entry
        # System lookup never even consulted — short-circuit on custom hit.
        mock_mc.get_model_config.assert_not_called()


class TestClassifyModelDedup:
    @pytest.mark.asyncio
    async def test_classify_only_distinct_models(self, base_config):
        """resolve_llm_config only classifies the distinct models in play: the
        main model, each fallback, and the background model a blank fetch role
        resolves to. The pref cache keeps every classify O(1)
        and free of extra DB reads, so the set of names is the invariant we care
        about (the per-name count is an implementation detail of the STEP-0
        prefetch + per-model primitive resolution).
        """
        from src.server.services.llm.config import resolve_llm_config
        from src.server.services.llm.user_models import ModelSource

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "fb-a", "fb-b"}
        )

        async def _classify_side_effect(user_id, model_name, _pref_cache=None):
            return ModelSource.SYSTEM, {"provider": "openai"}

        classify_mock = AsyncMock(side_effect=_classify_side_effect)

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"fallback_models": ["fb-a", "fb-b"]},
            ),
            patch(f"{USER_MODELS}.classify_model", classify_mock),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(f"{CLIENTS}.resolve_byok_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                "src.server.database.api_keys.get_byok_configs_for_providers",
                new_callable=AsyncMock,
                return_value={},
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            await resolve_llm_config(base_config, "user-1", None, True)

        # No model outside {main, fetch role, fallbacks} is ever classified.
        called_names = {call.args[1] for call in classify_mock.await_args_list}
        assert called_names == {"system-default-model", "system-background-model", "fb-a", "fb-b"}


# ---------------------------------------------------------------------------
# Blank fetch follows the user's background model, on the user's own credential
# ---------------------------------------------------------------------------


class TestBlankFetchFollowsBackground:
    """A blank fetch means the background model, and it has to run on the user's own
    credential. OAuth only resolves ``-oauth`` manifest entries, so these fakes
    return a client for those names alone, as the real resolver does.
    """

    @staticmethod
    async def _resolve(pref, slot="primary", config=None):
        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={
                "system-default-model", "system-background-model",
                "main-oauth", "background-oauth",
            }
        )

        async def _oauth(user_id, model_name, *args, **kwargs):
            if not model_name.endswith("-oauth"):
                return None
            client = MagicMock(name=f"oauth:{model_name}")
            client.model_copy.return_value = MagicMock(name=f"copy-of-oauth:{model_name}")
            return client

        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value=pref),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", side_effect=_oauth),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            return await resolve_llm_config(
                config or _make_config(), "user-1", None, False, slot=slot
            )

    @pytest.mark.asyncio
    async def test_primary_turn_takes_the_users_background(self):
        config = await self._resolve(
            {"preferred_model": "main-oauth", "preferred_background_model": "background-oauth"}
        )

        assert config.llm.name == "main-oauth"
        assert config.llm.background == "background-oauth"
        assert config.subsidiary_llm_clients["fetch"]._extract_mock_name() == "oauth:background-oauth"

    @pytest.mark.asyncio
    async def test_primary_turn_with_only_a_primary_runs_its_roles_on_it(self):
        """An unset background default is the saved primary on a primary turn too, as on a
        background turn and as Settings says, so compaction and fetch follow it."""
        config = await self._resolve({"preferred_model": "main-oauth"})

        assert config.llm.background == "main-oauth"
        assert config.llm.compaction_name == "main-oauth"
        assert config.llm.fetch_name == "main-oauth"

    @pytest.mark.asyncio
    async def test_background_without_oauth_falls_back_to_main_client(self):
        """With Auto for background the roles keep the deployment's background, a bare name
        no OAuth account can serve, so the fetch role takes a copy of the user's
        main client instead of leaving web_fetch on a server key.
        """
        config = await self._resolve({"preferred_model": "main-oauth", "background_follows": "deployment"})

        assert config.llm.background == "system-background-model"
        assert config.subsidiary_llm_clients["fetch"] is config.llm_client.model_copy.return_value

    @pytest.mark.asyncio
    async def test_blank_yaml_fetch_follows_the_users_background(self):
        """Through the real loader: ``fetch: ""`` in agent_config.yaml must not
        pin the deployment's background, or the user's background never reaches the role.
        ``compaction: ""`` follows the model the turn runs.
        """
        from harness.config.loaders import load_from_dict

        base = load_from_dict({
            "llm": {
                "name": "system-default-model", "background": "system-background-model",
                "compaction": "", "fetch": "",
            },
            "daytona": {
                "base_url": "https://test.daytona.io/api",
                "auto_stop_interval": 3600,
                "auto_archive_interval": 86400,
                "auto_delete_interval": 604800,
                "python_version": "3.12",
            },
            "mcp": {"servers": [], "tool_discovery_enabled": True},
            "logging": {"level": "INFO", "file": "logs/test.log"},
            "filesystem": {"allowed_directories": ["/home/workspace"]},
        })
        config = await self._resolve(
            {"preferred_model": "main-oauth", "preferred_background_model": "background-oauth"},
            config=base,
        )

        assert config.llm.fetch_name == "background-oauth"
        assert config.llm.compaction_name == "main-oauth"
        assert config.subsidiary_llm_clients["fetch"]._extract_mock_name() == "oauth:background-oauth"
        assert config.subsidiary_llm_clients["compaction"]._extract_mock_name() == "oauth:main-oauth"

    @pytest.mark.asyncio
    async def test_platform_user_keeps_the_name_path(self):
        config = await self._resolve({"preferred_background_model": "system-background-model"})

        assert "fetch" not in config.subsidiary_llm_clients


# ---------------------------------------------------------------------------
# Stale-preference recovery: saved model vanished from the manifest
# ---------------------------------------------------------------------------


class TestStaleModelPreference:
    @pytest.mark.asyncio
    async def test_stale_preferred_model_scrubs_pref_and_raises(self, base_config):
        """Saved preferred_model no longer in manifest → scrub pref + raise
        model_removed CTA. Next request won't re-hit the same wall."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model"}
        )
        pref = {"preferred_model": "qwen3.5-flash"}

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value=pref,
            ),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch(
                "src.server.database.user.upsert_user_preferences",
                new_callable=AsyncMock,
            ) as mock_upsert,
            patch(
                "src.server.database.user.invalidate_user_prefs_cache",
                new_callable=AsyncMock,
            ) as mock_invalidate,
        ):
            with pytest.raises(HTTPException) as excinfo:
                await resolve_llm_config(base_config, "user-1", None, False)

        detail = excinfo.value.detail
        assert isinstance(detail, dict)
        assert detail.get("type") == "model_removed"
        assert "qwen3.5-flash" in detail.get("message", "")
        assert detail.get("link", {}).get("url")

        # Pref was scrubbed: preferred_model deleted via None value
        mock_upsert.assert_awaited_once()
        kwargs = mock_upsert.await_args.kwargs
        assert kwargs["user_id"] == "user-1"
        assert kwargs["model_preference"] == {"preferred_model": None}
        # Cache is invalidated twice: once to bust stale cache before the
        # race-safe re-read, once after the write lands.
        assert mock_invalidate.await_count == 2
        for call in mock_invalidate.await_args_list:
            assert call.args == ("user-1",)

    @pytest.mark.asyncio
    async def test_stale_pref_bulk_scrubs_fallback_list(self, base_config):
        """When the main model is stale, scrub every stale entry in one DB
        write — fallback_models included — so the user doesn't hit cascading
        errors on subsequent requests."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "good-model"}
        )
        pref = {
            "preferred_model": "qwen3.5-flash",
            "fetch_model": "gone-too",
            "fallback_models": ["good-model", "also-gone", "qwen3.5-flash"],
        }

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value=pref,
            ),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch(
                "src.server.database.user.upsert_user_preferences",
                new_callable=AsyncMock,
            ) as mock_upsert,
            patch(
                "src.server.database.user.invalidate_user_prefs_cache",
                new_callable=AsyncMock,
            ),
        ):
            with pytest.raises(HTTPException):
                await resolve_llm_config(base_config, "user-1", None, False)

        written = mock_upsert.await_args.kwargs["model_preference"]
        # Stale scalars deleted, fallback list filtered down to only "good-model"
        assert written["preferred_model"] is None
        assert written["fetch_model"] is None
        assert written["fallback_models"] == ["good-model"]

    @pytest.mark.asyncio
    async def test_a_scrub_that_empties_the_fallback_list_saves_it_empty(self, base_config):
        """A saved list is the user's choice even when every entry is gone:
        deleted, the next turn would run the deployment's list instead."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(system_models={"system-default-model"})
        pref = {"preferred_model": "qwen3.5-flash", "fallback_models": ["also-gone"]}

        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value=pref),
            patch(f"{USER_MODELS}.get_custom_model_config", new_callable=AsyncMock, return_value=None),
            patch(f"{USER_MODELS}.get_custom_provider_config", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch("src.server.database.user.upsert_user_preferences", new_callable=AsyncMock) as mock_upsert,
            patch("src.server.database.user.invalidate_user_prefs_cache", new_callable=AsyncMock),
        ):
            with pytest.raises(HTTPException):
                await resolve_llm_config(base_config, "user-1", None, False)

        assert mock_upsert.await_args.kwargs["model_preference"]["fallback_models"] == []

    @pytest.mark.asyncio
    async def test_stale_request_model_raises_without_scrub(self, base_config):
        """Frontend sent a stale model name as request_model (e.g. its
        React Query cache still held the pre-scrub value). Raise
        model_removed so the UI shows the CTA banner, but don't scrub the
        saved prefs — there's nothing in them to clean."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model"}
        )
        # Prefs already clean from a prior scrub pass
        pref = {}

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value=pref,
            ),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch(
                "src.server.database.user.upsert_user_preferences",
                new_callable=AsyncMock,
            ) as mock_upsert,
        ):
            with pytest.raises(HTTPException) as excinfo:
                await resolve_llm_config(
                    base_config, "user-1", "qwen3.5-flash", False
                )

        detail = excinfo.value.detail
        assert detail.get("type") == "model_removed"
        assert "qwen3.5-flash" in detail.get("message", "")
        # No DB write — prefs are already clean, request_model has no pref to scrub
        mock_upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_yaml_default_stale_does_not_raise_model_removed(
        self, base_config
    ):
        """If effective_model came from agent_config.yaml (not user pref),
        fall through so the downstream error path surfaces the server bug —
        raising model_removed would mislead every user on the instance."""
        from src.server.services.llm.config import resolve_llm_config

        # YAML default is a model the mock_mc doesn't know about → UNKNOWN,
        # but no user pref references it, so cleanup shouldn't flag it as
        # "from pref" and shouldn't raise model_removed.
        stale_yaml_config = _make_config(name="stale-yaml-default")
        mock_mc = _mock_model_config(system_models={"system-background-model"})

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={},
            ),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{CLIENTS}.resolve_oauth_llm_client",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch(
                "src.server.database.user.upsert_user_preferences",
                new_callable=AsyncMock,
            ) as mock_upsert,
            patch(
                "src.server.database.user.invalidate_user_prefs_cache",
                new_callable=AsyncMock,
            ),
        ):
            # Should NOT raise model_removed — falls through to normal resolution
            result = await resolve_llm_config(
                stale_yaml_config, "user-1", None, False
            )

        # No pref changes were written because no stale pref values existed
        mock_upsert.assert_not_awaited()
        # Config returned without an injected client — downstream will raise
        # the original ValueError so the admin can fix agent_config.yaml
        assert result is not None

    @pytest.mark.asyncio
    async def test_concurrent_save_is_not_clobbered(self, base_config):
        """Race guard: the caller's pref snapshot says preferred_model is
        stale, but between the snapshot read and the scrub write, the user
        clicked Save in Settings and wrote a fresh valid value. The scrub
        must NOT overwrite the fresh save — it re-reads the DB after busting
        the cache and skips keys whose current value differs from the stale
        name it originally detected."""
        from fastapi import HTTPException

        from src.server.services.llm.config import resolve_llm_config

        mock_mc = _mock_model_config(
            system_models={"system-default-model", "system-background-model", "freshly-saved"}
        )
        # Caller's snapshot: stale preferred_model
        snapshot_pref = {"preferred_model": "qwen3.5-flash"}
        # DB after the user's concurrent Save landed: new valid value
        fresh_pref = {"preferred_model": "freshly-saved"}

        call_count = {"n": 0}

        async def prefs_sequence(_user_id, *, cached=True):
            """First call returns the stale snapshot (seen by resolve_llm_config).
            Second call (inside the scrub after cache-bust) returns the
            post-save fresh state."""
            call_count["n"] += 1
            return snapshot_pref if call_count["n"] == 1 else fresh_pref

        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new=prefs_sequence,
            ),
            patch(
                f"{USER_MODELS}.get_custom_model_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                f"{USER_MODELS}.get_custom_provider_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
            patch(
                "src.server.database.user.upsert_user_preferences",
                new_callable=AsyncMock,
            ) as mock_upsert,
            patch(
                "src.server.database.user.invalidate_user_prefs_cache",
                new_callable=AsyncMock,
            ) as mock_invalidate,
        ):
            with pytest.raises(HTTPException) as excinfo:
                await resolve_llm_config(base_config, "user-1", None, False)

        # Still raises model_removed for THIS request (its model is unusable)
        detail = excinfo.value.detail
        assert detail.get("type") == "model_removed"

        # The cache gets busted so the re-read hits Postgres, but since the
        # fresh DB value no longer matches the stale snapshot name, NO
        # delete is queued and NO write happens. The user's just-saved
        # "freshly-saved" pref survives.
        mock_upsert.assert_not_awaited()
        # Cache was invalidated once (pre-read), never a second time because
        # no write happened.
        assert mock_invalidate.await_count == 1

    @staticmethod
    async def _resolve_with_stale_roles(base_config, pref, slot, **kwargs):
        from src.server.services.llm.config import resolve_llm_config

        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value=pref),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=_mock_model_config()),
            patch(
                "src.server.database.user.upsert_user_preferences", new_callable=AsyncMock
            ) as mock_upsert,
            patch("src.server.database.user.invalidate_user_prefs_cache", new_callable=AsyncMock),
        ):
            config = await resolve_llm_config(
                base_config, "user-1", None, False, slot=slot, **kwargs
            )
        return config, mock_upsert

    @pytest.mark.asyncio
    async def test_stale_role_model_takes_its_default_and_is_kept(self, base_config):
        """Regression: the turn's own model is fine but a role names a model the
        manifest lacks. A platform user has no client for the role, so the name
        reached ``get_llm_by_type`` at graph build and failed every primary turn.
        The role resolves as if never set, and the saved value is left alone:
        a worker that knows fewer models (a rollback, an older build still
        serving) must not delete a pick a newer one can serve."""
        config, mock_upsert = await self._resolve_with_stale_roles(
            base_config,
            {
                "preferred_model": "gpt-4o",
                "preferred_background_model": "retired-background",
                "compaction_model": "retired-compaction",
            },
            "primary",
        )

        # Never set, an unset background default is the saved primary.
        assert config.llm.name == "gpt-4o"
        assert config.llm.background == "gpt-4o"
        assert config.llm.compaction_name == "gpt-4o"
        assert config.llm.fetch_name == "gpt-4o"
        mock_upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_role_filter_spares_custom_models_and_other_slots_model(self, base_config):
        """A custom model is never stale. The primary model is not a role of a background
        turn, so its dead name is left for the primary turn to refuse with the
        model_removed CTA. A fallback list whose every entry is gone means no
        fallback, not the deployment's list on a key the user never chose."""
        config, mock_upsert = await self._resolve_with_stale_roles(
            base_config,
            {
                "preferred_model": "retired-main",
                "preferred_background_model": "gpt-4o",
                "fetch_model": "my-fetch",
                "custom_models": [{"name": "my-fetch", "model_id": "x", "provider": "openai"}],
                "fallback_models": ["retired-fallback"],
            },
            "background",
        )

        assert config.llm.background == "gpt-4o"
        assert config.llm.fetch == "my-fetch"
        assert config.llm.fallback == []
        mock_upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_malformed_saved_model_reads_as_dead_instead_of_raising(self, base_config):
        """Nothing validates these slots on write, and the filter runs on every
        turn: an unhashable value there would fail each one with a 500."""
        config, _ = await self._resolve_with_stale_roles(
            base_config,
            {
                "preferred_model": "gpt-4o",
                "fetch_model": ["not", "a", "name"],
                "fallback_models": [{"name": "x"}, "system-background-model"],
                "custom_providers": ["not-a-dict"],
            },
            "primary",
        )

        assert config.llm.fetch_name == "gpt-4o"
        assert config.llm.fallback == ["system-background-model"]

    @pytest.mark.asyncio
    async def test_a_background_turns_own_dead_model_is_refused_not_dropped(self, base_config):
        """The background key is a role on a primary turn and the model itself on a background
        turn. Filtered there, a background turn would silently run the deployment's
        background model instead of telling the user their pick is gone."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as excinfo:
            await self._resolve_with_stale_roles(
                base_config,
                {"preferred_model": "gpt-4o", "preferred_background_model": "retired-background"},
                "background",
            )

        assert excinfo.value.detail["type"] == "model_removed"
        assert "retired-background" in excinfo.value.detail["message"]


    @pytest.mark.asyncio
    async def test_a_call_nobody_waits_on_reads_its_own_dead_model_as_unset(self, base_config):
        """Regression: a thread's first turn titles it with a background call. A dead
        background pick counted as that call's own model, so the scrub ran and cleared
        every dead name, fetch and fallbacks included, behind a CTA only a log
        line ever saw."""
        config, mock_upsert = await self._resolve_with_stale_roles(
            base_config,
            {
                "preferred_model": "gpt-4o",
                "preferred_background_model": "retired-background",
                "fetch_model": "retired-fetch",
            },
            "background",
            user_facing=False,
        )

        # Read as unset, so background runs the saved primary.
        assert config.llm.background == "gpt-4o"
        mock_upsert.assert_not_awaited()

# ---------------------------------------------------------------------------
# Per-user search provider selection + platform-tier gating
# ---------------------------------------------------------------------------


class TestSearchProviderPreference:
    """The ``search_provider`` model preference selects the web-search engine.

    OSS mode honours any valid engine; platform mode gates it behind
    ``access_tier(user_id) >= SEARCH_PROVIDER_MIN_TIER``. An unknown
    engine string is ignored (validity check runs before the tier gate, so the
    membership fetch is skipped). When honoured, the returned config is a
    copy-on-write copy with ``search_api`` set; when ignored, ``search_api``
    stays the AgentConfig default ("tavily").
    """

    @pytest.mark.asyncio
    async def test_oss_mode_honors_valid_provider(self, base_config, monkeypatch):
        """OSS mode: a valid search_provider is honored without any tier check."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
        tier_mock = AsyncMock(return_value=0)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "serper"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "serper"
        # OSS short-circuits before consulting membership.
        tier_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_platform_mode_tier_at_min_honors_provider(self, base_config, monkeypatch):
        """Platform mode: tier == min tier (1) → provider honored."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=1)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "serper"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "serper"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_platform_mode_tier_below_min_ignores_provider(self, base_config, monkeypatch):
        """Platform mode: tier 0 (< min) → provider ignored, search_api stays default.

        Asserts the gate consulted membership (``membership.access_tier`` called)."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=0)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "serper"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        # Default AgentConfig.search_api is "tavily"; the pref was rejected.
        assert config.search_api == "tavily"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_platform_mode_unknown_tier_ignores_provider(self, base_config, monkeypatch):
        """No tier could be read (platform down, nothing on record): the turn
        runs on the default provider rather than failing on the comparison."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=None)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "serper"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_unknown_provider_ignored_without_tier_check(self, base_config, monkeypatch):
        """An unknown engine string is rejected at the validity check, BEFORE the
        search tier gate — no tier fetch happens, and nothing raises."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "duckduckgo"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        # Validity check fails first → search_api untouched, tier never fetched.
        assert config.search_api == "tavily"
        tier_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_platform_byok_user_honors_provider_via_tier(self, base_config, monkeypatch):
        """Platform mode + is_byok=True: the tier still comes from
        ``membership.access_tier`` (not ChatAuthResult, which is -1 for BYOK
        users), so a paid BYOK user (tier 1) still gets their provider."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=1)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        mock_byok_llm = MagicMock(name="byok-llm-client")
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "bocha"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch(
                f"{CLIENTS}.resolve_byok_llm_client",
                new_callable=AsyncMock,
                return_value=mock_byok_llm,
            ),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, True)  # is_byok=True

        assert config.search_api == "bocha"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_platform_mode_tier_negative_one_ignores_provider(self, base_config, monkeypatch):
        """Platform mode: tier -1 (membership fetch failed / no access) → ignored,
        no raise. The fallback path returns -1 < min tier, so the pref is dropped."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=-1)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": "serper"},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_no_search_provider_pref_leaves_config_untouched(self, base_config, monkeypatch):
        """No ``search_provider`` pref at all → search_api unchanged; the search
        block is skipped entirely and nothing resolves the tier."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value={}),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        tier_mock.assert_not_awaited()  # no search tier check; crawl not opted in

    @pytest.mark.asyncio
    async def test_non_string_provider_ignored_without_tier_check(self, base_config, monkeypatch):
        """A non-string pref value (reachable via the untyped JSONB field) is
        treated as invalid — ignored with no TypeError and no search-gate
        tier fetch."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        mock_mc = _mock_model_config()
        with (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value={"search_provider": {"engine": "serper"}},
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        tier_mock.assert_not_awaited()  # no search tier check; crawl not opted in


class TestSearchDepthPreference:
    """The ``search_depth`` model preference selects a depth level of the
    *effective* provider (post-provider-resolution). Levels and their tiers
    come from the search manifest; entries without an explicit min_tier
    resolve to the SEARCH_PROVIDER_MIN_TIER floor. Unknown / wrong-provider
    levels are ignored before any tier fetch; the tier is fetched at most
    once for the provider + depth pair.
    """

    def _patches(self, prefs):
        mock_mc = _mock_model_config()
        return (
            patch(
                f"{USER_MODELS}.get_model_preference",
                new_callable=AsyncMock,
                return_value=prefs,
            ),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        )

    @pytest.mark.asyncio
    async def test_oss_mode_honors_depth_without_tier_check(self, base_config, monkeypatch):
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
        tier_mock = AsyncMock(return_value=0)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_depth == "deep"
        tier_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_platform_tier_at_min_honors_depth(self, base_config, monkeypatch):
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=1)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_depth == "deep"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_platform_tier_below_min_ignores_depth(self, base_config, monkeypatch):
        """Below-tier depth pref is dropped; config keeps the deployment
        default ("standard")."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=0)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_depth == "standard"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_depth_not_on_effective_provider_ignored_without_tier_check(
        self, base_config, monkeypatch
    ):
        """A level name the effective provider doesn't declare is rejected at
        the membership check, BEFORE the search-gate tier fetch (the crawl
        gate's shared resolve is the only one)."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_depth": "warp9"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_depth == "standard"
        tier_mock.assert_not_awaited()  # no search tier check; crawl not opted in

    @pytest.mark.asyncio
    async def test_depth_validated_against_resolved_provider(self, base_config, monkeypatch):
        """Provider + depth combined: the provider pref is honored first, then
        the depth is checked against THAT provider. 'deep' isn't a serper
        level, so it degrades to the default while the provider sticks."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
        tier_mock = AsyncMock(return_value=5)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_provider": "serper", "search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "serper"
        assert config.search_depth == "standard"
        tier_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_inherited_depth_the_provider_lacks_reads_as_its_default(
        self, base_config, monkeypatch
    ):
        """The deployment's depth, inherited onto a provider without it, is
        stored as the depth the search tool will run, since the main agent's
        shown settings read the config."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
        base_config.search_depth = "deep"

        p1, p2, p3 = self._patches({"search_provider": "serper"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "serper"
        assert config.search_depth == "standard"

    @pytest.mark.asyncio
    async def test_provider_and_depth_share_a_single_tier_fetch(self, base_config, monkeypatch):
        """Platform mode with both prefs set fetches the platform tier once."""
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_provider": "tavily", "search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        assert config.search_depth == "deep"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_provider_honored_while_depth_tier_gated(self, base_config, monkeypatch):
        """Provider passes the tier gate but the depth requires a higher tier:
        the provider sticks, the depth degrades to the provider default, and
        the tier is still fetched only once."""
        from src.server.services.llm.config import resolve_llm_config

        from src.tools.web.manifest import LevelSpec

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        # Raise the bar for depth levels only; provider/crawl capabilities stay open.
        monkeypatch.setattr(
            "src.tools.web.manifest.resolve_min_tier",
            lambda spec: 2 if isinstance(spec, LevelSpec) else 0,
        )
        tier_mock = AsyncMock(return_value=1)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_provider": "tavily", "search_depth": "deep"})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_api == "tavily"
        assert config.search_depth == "standard"
        tier_mock.assert_awaited_once_with("user-1")

    @pytest.mark.asyncio
    async def test_non_string_depth_ignored_without_tier_check(self, base_config, monkeypatch):
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
        monkeypatch.setattr("src.config.settings.SEARCH_PROVIDER_MIN_TIER", 1)
        tier_mock = AsyncMock(return_value=2)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )

        p1, p2, p3 = self._patches({"search_depth": {"level": "deep"}})
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)

        assert config.search_depth == "standard"
        tier_mock.assert_not_awaited()  # no search tier check; crawl not opted in


# ---------------------------------------------------------------------------
# Crawl tool tier gate
# ---------------------------------------------------------------------------


def _crawl_min_tier() -> int:
    from src.config.tool_settings import get_crawl_provider
    from src.tools.web.manifest import CAPABILITY_CRAWL, get_capability, resolve_min_tier

    return resolve_min_tier(get_capability(get_crawl_provider(), CAPABILITY_CRAWL))


class TestCrawlFeatureGate:
    """WebCrawl/WebMap require the site_crawl opt-in; opted-in platform users
    must additionally meet the crawl capability's min_tier."""

    def _patches(self, prefs):
        mock_mc = _mock_model_config()
        return (
            patch(f"{USER_MODELS}.get_model_preference", new_callable=AsyncMock, return_value=prefs),
            patch(f"{CLIENTS}.resolve_oauth_llm_client", new_callable=AsyncMock, return_value=None),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        )

    async def _resolve(self, base_config, monkeypatch, host_mode, tier, opted_in):
        from src.server.services.llm.config import resolve_llm_config

        monkeypatch.setattr("src.config.settings.HOST_MODE", host_mode)
        monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: host_mode == "platform")
        tier_mock = AsyncMock(return_value=tier)
        monkeypatch.setattr(
            "src.server.services.membership.access_tier", tier_mock
        )
        prefs = {"feature_overrides": {"site_crawl": True}} if opted_in else {}
        p1, p2, p3 = self._patches(prefs)
        with p1, p2, p3:
            config = await resolve_llm_config(base_config, "user-1", None, False)
        return config, tier_mock

    @pytest.mark.asyncio
    async def test_off_without_opt_in_and_skips_tier_fetch(self, base_config, monkeypatch):
        config, tier_mock = await self._resolve(
            base_config, monkeypatch, "platform", _crawl_min_tier(), opted_in=False
        )
        assert config.feature_enabled("site_crawl") is False
        tier_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_opted_in_platform_below_tier_disables_crawl(self, base_config, monkeypatch):
        config, _ = await self._resolve(
            base_config, monkeypatch, "platform", _crawl_min_tier() - 1, opted_in=True
        )
        assert config.feature_enabled("site_crawl") is False

    @pytest.mark.asyncio
    async def test_opted_in_platform_at_tier_keeps_crawl(self, base_config, monkeypatch):
        config, _ = await self._resolve(
            base_config, monkeypatch, "platform", _crawl_min_tier(), opted_in=True
        )
        assert config.feature_enabled("site_crawl") is True

    @pytest.mark.asyncio
    async def test_opted_in_oss_mode_never_tier_gated(self, base_config, monkeypatch):
        config, _ = await self._resolve(
            base_config, monkeypatch, "oss", _crawl_min_tier() - 1, opted_in=True
        )
        assert config.feature_enabled("site_crawl") is True
