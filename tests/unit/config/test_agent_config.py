"""
Tests for harness.config.agent — AgentConfig, LLMConfig, and related models.

Covers:
- AgentConfig.create() with various arguments
- AgentConfig.validate_api_keys()
- AgentConfig.to_core_config()
- AgentConfig.get_llm_client() dispatch (direct client vs factory)
- LLMConfig fields and defaults
- SubagentConfig / SubagentsConfig
- SkillsConfig path resolution
"""

import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from harness.config import agent as agent_module
from harness.config.agent import (
    DEFAULT_USER_SKILLS_DIR,
    PREVIOUS_USER_SKILLS_DIR,
    AgentConfig,
    LLMConfig,
    LLMDefinition,
    SkillsConfig,
    SubagentConfig,
    SubagentsConfig,
    CompactionConfig,
    host_skill_dirs,
)
from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    MCPServerConfig,
    SandboxConfig,
    SecurityConfig,
)


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


def _minimal_config(**overrides) -> AgentConfig:
    """Create a minimal AgentConfig for testing."""
    defaults = dict(
        llm=LLMConfig(name="test-model"),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )
    defaults.update(overrides)
    return AgentConfig(**defaults)


# ---------------------------------------------------------------------------
# LLMConfig
# ---------------------------------------------------------------------------


class TestLLMConfig:
    def test_defaults(self):
        cfg = LLMConfig(name="gpt-4o")
        assert cfg.name == "gpt-4o"
        assert cfg.background is None
        assert cfg.compaction is None
        assert cfg.fetch is None
        assert cfg.fallback is None

    def test_all_fields(self):
        cfg = LLMConfig(
            name="claude-sonnet-4-5",
            background="claude-haiku-4-5",
            compaction="claude-haiku-4-5",
            fetch="claude-haiku-4-5",
            fallback=["gpt-4o", "gpt-4o-mini"],
        )
        assert cfg.background == "claude-haiku-4-5"
        assert cfg.fallback == ["gpt-4o", "gpt-4o-mini"]


# ---------------------------------------------------------------------------
# AgentConfig.create()
# ---------------------------------------------------------------------------


class TestAgentConfigCreate:
    def test_minimal_create(self):
        """Minimal create() with just an LLM client."""
        mock_llm = MagicMock()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(
                llm=mock_llm,
                daytona_api_key="test-key-123",
            )
        assert config.llm.name == "custom"
        assert config.llm_client is mock_llm
        assert config.sandbox.daytona.api_key == "test-key-123"

    def test_create_uses_env_var(self):
        """create() should fall back to DAYTONA_API_KEY env var."""
        mock_llm = MagicMock()
        with patch.dict(os.environ, {"DAYTONA_API_KEY": "env-key-456"}, clear=False):
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(llm=mock_llm)
        assert config.sandbox.daytona.api_key == "env-key-456"

    def test_create_auto_detects_docker_without_api_key(self):
        """create() should auto-detect docker provider when no DAYTONA_API_KEY."""
        mock_llm = MagicMock()
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("DAYTONA_API_KEY", None)
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(llm=mock_llm)
        assert config.sandbox.provider == "docker"

    def test_create_raises_when_daytona_explicit_without_key(self):
        """create() should raise if daytona provider is explicit but no API key."""
        mock_llm = MagicMock()
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("DAYTONA_API_KEY", None)
            with pytest.raises(ValueError, match="DAYTONA_API_KEY"):
                AgentConfig.create(llm=mock_llm, provider="daytona")

    def test_create_with_mcp_servers(self):
        mock_llm = MagicMock()
        servers = [
            MCPServerConfig(name="test-server", command="node", args=["server.js"]),
        ]
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(
                llm=mock_llm,
                daytona_api_key="key",
                mcp_servers=servers,
            )
        assert len(config.mcp.servers) == 1
        assert config.mcp.servers[0].name == "test-server"

    def test_create_with_custom_kwargs(self):
        """create() should accept and apply optional kwargs."""
        mock_llm = MagicMock()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(
                llm=mock_llm,
                daytona_api_key="key",
                python_version="3.11",
                log_level="DEBUG",
                background_auto_wait=True,
                subagents_enabled=["general-purpose", "research"],
            )
        assert config.sandbox.daytona.python_version == "3.11"
        assert config.logging.level == "DEBUG"
        assert config.background_auto_wait is True
        assert config.subagents.enabled == ["general-purpose", "research"]

    def test_create_with_allowed_directories(self):
        mock_llm = MagicMock()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SANDBOX_PROVIDER", None)
            config = AgentConfig.create(
                llm=mock_llm,
                daytona_api_key="key",
                allowed_directories=["/workspace", "/data"],
            )
        assert config.filesystem.allowed_directories == ["/workspace", "/data"]


# ---------------------------------------------------------------------------
# AgentConfig.validate_api_keys()
# ---------------------------------------------------------------------------


class TestAgentConfigValidateApiKeys:
    def test_valid_key(self):
        config = _minimal_config()
        config.validate_api_keys()  # Should not raise

    def test_missing_daytona_key(self):
        config = _minimal_config(
            sandbox=SandboxConfig(daytona=DaytonaConfig(api_key=""))
        )
        with pytest.raises(ValueError, match="DAYTONA_API_KEY"):
            config.validate_api_keys()

    def test_docker_provider_skips_daytona_key(self):
        """Docker provider should not require DAYTONA_API_KEY."""
        config = _minimal_config(
            sandbox=SandboxConfig(provider="docker", daytona=DaytonaConfig(api_key=""))
        )
        config.validate_api_keys()  # Should not raise


# ---------------------------------------------------------------------------
# AgentConfig.to_core_config()
# ---------------------------------------------------------------------------


class TestAgentConfigToCoreConfig:
    def test_converts_correctly(self):
        config = _minimal_config()
        config.config_file_dir = Path("/test/dir")
        core = config.to_core_config()

        assert isinstance(core, CoreConfig)
        assert core.sandbox.daytona.api_key == "test-key"
        assert core.config_file_dir == Path("/test/dir")

    def test_preserves_all_sections(self):
        config = _minimal_config()
        core = config.to_core_config()
        assert core.sandbox == config.sandbox
        assert core.security == config.security
        assert core.logging == config.logging
        assert core.filesystem == config.filesystem

    def test_every_section_is_a_deep_copy_not_shared(self):
        """Each CoreConfig owns its sections so per-workspace edits can't bleed."""
        config = _minimal_config()
        core = config.to_core_config()
        assert core.sandbox is not config.sandbox
        assert core.sandbox.daytona is not config.sandbox.daytona
        assert core.mcp is not config.mcp
        assert core.security is not config.security
        assert core.logging is not config.logging
        assert core.filesystem is not config.filesystem
        # Mutating the per-workspace copy leaves the source AgentConfig untouched.
        core.mcp.servers.append(
            MCPServerConfig(name="injected", source="user")
        )
        assert config.mcp.servers == []

    def test_sandbox_edits_do_not_leak_between_workspaces(self):
        """The shared-reference bug: two workspaces, one SandboxConfig object."""
        config = _minimal_config()
        first = config.to_core_config()
        second = config.to_core_config()

        first.sandbox.daytona.default_tier = "max"
        first.sandbox.daytona.auto_stop_interval = 0
        first.filesystem.working_directory = "/home/workspace/projects/one"

        assert second.sandbox.daytona.default_tier == "standard"
        assert second.sandbox.daytona.auto_stop_interval == DaytonaConfig().auto_stop_interval
        assert second.filesystem.working_directory == "/home/workspace"
        assert config.sandbox.daytona.default_tier == "standard"


# ---------------------------------------------------------------------------
# AgentConfig.get_llm_client()
# ---------------------------------------------------------------------------


class TestAgentConfigGetLlmClient:
    def test_returns_direct_client(self):
        """When llm_client is set (via create()), return it directly."""
        mock_llm = MagicMock()
        config = _minimal_config()
        config.llm_client = mock_llm
        assert config.get_llm_client() is mock_llm

    def test_falls_back_to_factory(self):
        """When no llm_client, use src/llms factory."""
        config = _minimal_config()
        mock_created = MagicMock()
        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = {"provider": "openai"}
        with (
            patch("src.llms.create_llm", return_value=mock_created),
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            result = config.get_llm_client()
        assert result is mock_created

    def test_falls_back_raises_clear_error_for_unknown_model(self):
        """When llm.name isn't in models.json and no llm_client is preset,
        raise a neutral setup error — the name could be either a custom
        model without a resolvable key or a typo."""
        config = _minimal_config()
        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = None  # not a system model
        with patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc):
            with pytest.raises(ValueError, match="not defined in models.json"):
                config.get_llm_client()

    def test_falls_back_forwards_cache_key(self):
        """Regression: on the lazy factory path, ``cache_key`` stashed on the
        config (by ``resolve_llm_config``) must reach ``create_llm`` so the
        OpenAI/Codex factory can pin the prompt cache shard."""
        config = _minimal_config()
        config.cache_key = "thread-cache-xyz"
        mock_created = MagicMock()
        mock_mc = MagicMock()
        mock_mc.get_model_config.return_value = {"provider": "openai"}
        with (
            patch("src.llms.create_llm", return_value=mock_created) as mock_create,
            patch("src.llms.llm.LLM.get_model_config", return_value=mock_mc),
        ):
            result = config.get_llm_client()
        assert result is mock_created
        mock_create.assert_called_once()
        _args, kwargs = mock_create.call_args
        assert kwargs.get("cache_key") == "thread-cache-xyz"


# ---------------------------------------------------------------------------
# SubagentConfig / SubagentsConfig
# ---------------------------------------------------------------------------


class TestSubagentConfig:
    def test_defaults(self):
        cfg = SubagentConfig(description="Test agent")
        assert cfg.model is None
        assert cfg.tools == ["execute_code", "filesystem"]

    def test_custom_fields(self):
        cfg = SubagentConfig(
            description="Research",
            model="claude-haiku-4-5",
            tools=["web_search"],
        )
        assert cfg.model == "claude-haiku-4-5"
        assert cfg.tools == ["web_search"]

    def test_effort_is_a_level_of_the_vocabulary(self):
        # An unknown word would reach no model while the pane showed it.
        assert SubagentConfig(description="Deep", reasoning_effort="max").reasoning_effort == "max"
        with pytest.raises(ValueError, match="reasoning_effort"):
            SubagentConfig(description="Deep", reasoning_effort="ultra")


class TestSubagentsConfig:
    def test_defaults(self):
        cfg = SubagentsConfig()
        assert cfg.enabled == ["general-purpose"]
        assert cfg.definitions == {}

    def test_a_new_subagent_needs_a_description_on_every_path(self):
        # A built-in brings its own; a new name built in code, not just from
        # YAML, is refused without one, since the parent delegates by it.
        assert SubagentsConfig(definitions={"research": SubagentConfig(model="m")})
        with pytest.raises(ValueError, match="'macro'.*needs a description"):
            SubagentsConfig(definitions={"macro": SubagentConfig(model="m")})


# ---------------------------------------------------------------------------
# SkillsConfig
# ---------------------------------------------------------------------------


class TestSkillsConfig:
    def test_defaults(self):
        cfg = SkillsConfig()
        assert cfg.enabled is True
        assert cfg.user_skills_dir == DEFAULT_USER_SKILLS_DIR
        assert DEFAULT_USER_SKILLS_DIR.endswith("/langalpha/skills")

    def test_local_skill_dirs(self):
        # Bundles are patched away for this package (see conftest), so what is
        # left is the operator's own directory, after the earlier releases' one.
        cfg = SkillsConfig()
        assert cfg.local_skill_dirs() == [
            str(Path(PREVIOUS_USER_SKILLS_DIR).expanduser()),
            str(Path(DEFAULT_USER_SKILLS_DIR).expanduser()),
        ]

    def test_a_folder_of_the_operators_own_is_the_only_one(self, tmp_path):
        cfg = SkillsConfig(user_skills_dir=str(tmp_path))
        assert cfg.local_skill_dirs() == [str(tmp_path)]

    @pytest.mark.parametrize(
        ("made", "wins"),
        [
            (("default",), "default"),
            (("previous",), "previous"),
            (("default", "previous"), "default"),
        ],
    )
    def test_a_skill_in_either_folder_loads_and_the_default_one_wins(
        self, monkeypatch, tmp_path, made, wins
    ):
        folders = {"default": tmp_path / "config", "previous": tmp_path / "ptc-agent"}
        monkeypatch.setattr(agent_module, "DEFAULT_USER_SKILLS_DIR", str(folders["default"]))
        monkeypatch.setattr(agent_module, "PREVIOUS_USER_SKILLS_DIR", str(folders["previous"]))
        for name in made:
            (folders[name] / "memo").mkdir(parents=True)
            (folders[name] / "memo" / "SKILL.md").write_text(name)

        dirs = host_skill_dirs(str(folders["default"]))

        # Last wins, as every reader of the list resolves a name.
        found = [d for d in dirs if (d / "memo" / "SKILL.md").exists()]
        assert found[-1] == folders[wins]

    @pytest.mark.skipif(os.geteuid() == 0, reason="root searches any folder")
    def test_a_skills_folder_that_cannot_be_searched_is_left_out(self, tmp_path):
        """Skill sync probes every folder listed, and on Python 3.13 a probe
        under an unsearchable config home raises."""
        locked = tmp_path / "xdg"
        (locked / "langalpha" / "skills").mkdir(parents=True)
        locked.chmod(0o000)
        try:
            dirs = host_skill_dirs(str(locked / "langalpha" / "skills"))
            assert locked / "langalpha" / "skills" not in dirs
        finally:
            locked.chmod(0o700)

    def test_the_sources_do_not_depend_on_the_working_directory(
        self, monkeypatch, tmp_path
    ):
        # The shipped skills live in the bundle that declares them, so nothing
        # resolves against cwd any more; a server started from anywhere has to
        # see the same set.
        cfg = SkillsConfig()
        before = cfg.local_skill_dirs()
        monkeypatch.chdir(tmp_path)
        assert cfg.local_skill_dirs() == before


# ---------------------------------------------------------------------------
# LLMDefinition
# ---------------------------------------------------------------------------


class TestLLMDefinition:
    def test_construction(self):
        defn = LLMDefinition(
            model_id="gpt-4o",
            provider="openai",
            sdk="langchain_openai.ChatOpenAI",
            api_key_env="OPENAI_API_KEY",
        )
        assert defn.model_id == "gpt-4o"
        assert defn.base_url is None
        assert defn.parameters == {}


# ---------------------------------------------------------------------------
# CompactionConfig
# ---------------------------------------------------------------------------


class TestCompactionConfig:
    def test_defaults(self):
        cfg = CompactionConfig()
        assert cfg.enabled is True
        assert cfg.token_threshold == 120000
        assert cfg.keep_tokens == 20_000
        assert cfg.truncate_args_idle_minutes is None
        assert cfg.truncate_args_keep_messages == 20
        assert cfg.truncate_args_max_length == 2000

    def test_custom_values(self):
        cfg = CompactionConfig(
            enabled=False,
            token_threshold=80000,
            keep_tokens=3,
            truncate_args_idle_minutes=None,
        )
        assert cfg.enabled is False
        assert cfg.token_threshold == 80000
        assert cfg.keep_tokens == 3
        assert cfg.truncate_args_idle_minutes is None


# ---------------------------------------------------------------------------
# AgentConfig — compaction + search_api fields
# ---------------------------------------------------------------------------


class TestAgentConfigNewFields:
    def test_default_compaction(self):
        """AgentConfig should have CompactionConfig with defaults."""
        config = _minimal_config()
        assert isinstance(config.compaction, CompactionConfig)
        assert config.compaction.enabled is True
        assert config.compaction.token_threshold == 120000

    def test_default_search_api(self):
        """AgentConfig should have search_api defaulting to 'tavily'."""
        config = _minimal_config()
        assert config.search_api == "tavily"

    def test_custom_compaction(self):
        compaction = CompactionConfig(enabled=False, token_threshold=50000)
        config = _minimal_config(compaction=compaction)
        assert config.compaction.enabled is False
        assert config.compaction.token_threshold == 50000

    def test_custom_search_api(self):
        config = _minimal_config(search_api="serper")
        assert config.search_api == "serper"


class TestAgentConfigFeatureEnabled:
    def test_resolved_features_win(self):
        config = _minimal_config()
        config.features = {"market_watch": False}
        assert config.feature_enabled("market_watch") is False
        config.features = {"market_watch": True}
        assert config.feature_enabled("market_watch") is True

    def test_unresolved_falls_back_to_no_user_default(self):
        config = _minimal_config()
        assert config.features is None
        with patch(
            "src.config.features.default_feature_enabled", return_value=False
        ) as gate:
            assert config.feature_enabled("market_watch") is False
        gate.assert_called_once_with("market_watch")

    def test_missing_key_falls_back_to_no_user_default(self):
        config = _minimal_config()
        config.features = {"other_feature": True}
        with patch(
            "src.config.features.default_feature_enabled", return_value=True
        ):
            assert config.feature_enabled("market_watch") is True
