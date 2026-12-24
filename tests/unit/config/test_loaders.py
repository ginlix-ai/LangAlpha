"""
Tests for harness.config.loaders — load_from_dict() and load_from_files().

Covers:
- load_from_dict() with full config dict
- load_from_dict() with string LLM format
- load_from_dict() with dict LLM format
- Missing required sections
- Optional sections (agent, subagents, skills)
- Subagent validation against builtins
- load_from_files() config search behavior
- generate_config_template()
"""

from unittest.mock import patch

import pytest

from harness.config.agent import DEFAULT_USER_SKILLS_DIR
from harness.config.loaders import generate_config_template, load_from_dict


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


def _full_config_dict(**overrides) -> dict:
    """Return a valid full config dictionary matching agent_config.yaml structure."""
    base = {
        "llm": {
            "name": "test-model",
            "background": "test-background",
            "compaction": "test-summary",
            "fetch": "test-fetch",
            "fallback": ["fallback-1"],
        },
        "daytona": {
            "base_url": "https://test.daytona.io/api",
            "auto_stop_interval": 3600,
            "auto_archive_interval": 86400,
            "auto_delete_interval": 604800,
            "python_version": "3.12",
        },
        "mcp": {
            "servers": [],
            "tool_discovery_enabled": True,
        },
        "logging": {
            "level": "INFO",
            "file": "logs/test.log",
        },
        "filesystem": {
            "allowed_directories": ["/home/workspace", "/tmp"],
        },
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# load_from_dict — LLM config
# ---------------------------------------------------------------------------


class TestLoadFromDictLLM:
    def test_dict_llm_format(self):
        """LLM section as dict with name and optional fields."""
        config = load_from_dict(_full_config_dict())
        assert config.llm.name == "test-model"
        assert config.llm.background == "test-background"
        assert config.llm.compaction == "test-summary"
        assert config.llm.fetch == "test-fetch"
        assert config.llm.fallback == ["fallback-1"]

    def test_string_llm_format(self):
        """String LLM format should produce LLMConfig with name only."""
        data = _full_config_dict(llm="claude-sonnet-4-5")
        config = load_from_dict(data)
        assert config.llm.name == "claude-sonnet-4-5"
        assert config.llm.background is None
        assert config.llm.compaction is None
        assert config.llm.fetch is None
        assert config.llm.fallback is None

    def test_dict_llm_missing_name_raises(self):
        data = _full_config_dict(llm={"background": "model"})
        with pytest.raises(ValueError, match="llm.name is required"):
            load_from_dict(data)

    def test_dict_llm_empty_name_raises(self):
        data = _full_config_dict(llm={"name": ""})
        with pytest.raises(ValueError, match="llm.name is required"):
            load_from_dict(data)

    def test_invalid_llm_type_raises(self):
        data = _full_config_dict(llm=42)
        with pytest.raises(ValueError, match="llm section must be"):
            load_from_dict(data)

    def test_null_llm_allowed(self):
        """llm: null produces config with llm=None."""
        data = _full_config_dict(llm=None)
        config = load_from_dict(data)
        assert config.llm is None

    def test_missing_llm_allowed(self):
        """Omitting llm section entirely produces config with llm=None."""
        data = _full_config_dict()
        del data["llm"]
        config = load_from_dict(data)
        assert config.llm is None

    def test_dict_llm_minimal(self):
        """Dict with only name — others default to None."""
        data = _full_config_dict(llm={"name": "gpt-4o"})
        config = load_from_dict(data)
        assert config.llm.name == "gpt-4o"
        assert config.llm.background is None
        assert config.llm.compaction is None

    def test_the_old_llm_flash_is_refused_naming_llm_background(self):
        """A dict handed straight to the loader skips load_yaml_config, so the
        loader refuses the old spelling itself rather than dropping it."""
        data = _full_config_dict(llm={"name": "gpt-4o", "flash": "gpt-4o-mini"})
        with pytest.raises(ValueError, match=r"llm\.flash was renamed to llm\.background"):
            load_from_dict(data)


# ---------------------------------------------------------------------------
# load_from_dict — required sections
# ---------------------------------------------------------------------------


class TestLoadFromDictRequiredSections:
    @pytest.mark.parametrize("missing_key", ["mcp", "logging", "filesystem"])
    def test_missing_required_section(self, missing_key):
        data = _full_config_dict()
        del data[missing_key]
        with pytest.raises(ValueError, match=f"Missing required sections.*{missing_key}"):
            load_from_dict(data)

    def test_missing_sandbox_and_daytona(self):
        """Missing both 'sandbox' and 'daytona' keys should raise."""
        data = _full_config_dict()
        del data["daytona"]
        with pytest.raises(ValueError, match="sandbox.*daytona"):
            load_from_dict(data)


# ---------------------------------------------------------------------------
# load_from_dict — optional sections
# ---------------------------------------------------------------------------


class TestLoadFromDictOptionalSections:
    def test_no_agent_section(self):
        """Missing agent section uses defaults."""
        config = load_from_dict(_full_config_dict())
        assert config.background_auto_wait is False

    def test_agent_section_with_values(self):
        data = _full_config_dict(agent={"background_auto_wait": True})
        config = load_from_dict(data)
        assert config.background_auto_wait is True

    def test_agent_section_none(self):
        """YAML sections with only comments parse as None."""
        data = _full_config_dict(agent=None)
        config = load_from_dict(data)
        assert config.background_auto_wait is False

    def test_no_skills_section(self):
        config = load_from_dict(_full_config_dict())
        assert config.skills.enabled is True
        assert config.skills.user_skills_dir == DEFAULT_USER_SKILLS_DIR

    def test_custom_skills_section(self):
        data = _full_config_dict(skills={
            "enabled": False,
            "user_skills_dir": "/custom/skills",
        })
        config = load_from_dict(data)
        assert config.skills.enabled is False
        assert config.skills.user_skills_dir == "/custom/skills"

    def test_a_retired_flash_section_still_loads(self):
        # An agent_config.yaml written for the removed Flash agent keeps
        # starting the server; the section is ignored, not an error.
        data = _full_config_dict(flash={"enabled": False})
        config = load_from_dict(data)
        assert "flash" not in type(config).model_fields
        assert config.llm.background == "test-background"


# ---------------------------------------------------------------------------
# load_from_dict — subagents
# ---------------------------------------------------------------------------


class TestLoadFromDictSubagents:
    def test_default_subagents(self):
        config = load_from_dict(_full_config_dict())
        assert config.subagents.enabled == ["general-purpose"]
        assert config.subagents.definitions == {}

    def test_custom_enabled_subagents(self):
        """Enable a built-in subagent by name."""
        data = _full_config_dict(subagents={
            "enabled": ["general-purpose"],
        })
        config = load_from_dict(data)
        assert "general-purpose" in config.subagents.enabled

    def test_unknown_subagent_raises(self):
        """Enabling an undefined subagent should raise."""
        data = _full_config_dict(subagents={
            "enabled": ["nonexistent-agent"],
        })
        with pytest.raises(ValueError, match="not defined"):
            load_from_dict(data)

    def test_a_subagent_only_a_pack_not_running_defines_is_left_out(self, caplog):
        """One config serves a deployment with or without the pack."""
        from harness.agent import parts
        from src.packs.finance.agent import AGENT as FINANCE
        from src.server.agent_runtime.part import RUNTIME

        before = parts.installed(), parts.absent()
        parts.install((RUNTIME,), absent=(FINANCE,))
        try:
            data = _full_config_dict(subagents={
                "enabled": ["general-purpose", "data-prep"],
            })
            with caplog.at_level("WARNING", logger="harness.config.loaders"):
                config = load_from_dict(data)
        finally:
            parts.install(before[0], absent=before[1])
        assert config.subagents.enabled == ["general-purpose"]
        assert [
            r.levelname for r in caplog.records if "data-prep" in r.getMessage()
        ] == ["WARNING"]

    def test_a_definition_of_an_absent_packs_subagent_defines_nothing(self, deploy, caplog):
        """A definition patches the pack's subagent, so with the pack off the
        name is still left out of the enabled list, not taken as the operator's own."""
        data = _full_config_dict(subagents={
            "enabled": ["general-purpose", "data-prep"],
            "definitions": {"data-prep": {"model": "m-deploy"}},
        })

        deploy()
        with caplog.at_level("WARNING", logger="harness.config.loaders"):
            config = load_from_dict(data)
        assert config.subagents.enabled == ["general-purpose"]
        assert [
            r.levelname for r in caplog.records if "data-prep" in r.getMessage()
        ] == ["WARNING"]

        deploy("finance")
        config = load_from_dict(data)
        assert config.subagents.enabled == ["general-purpose", "data-prep"]
        assert config.subagents.definitions["data-prep"].model == "m-deploy"

    def test_a_name_nothing_defines_still_raises_with_no_pack(self, deploy):
        deploy()
        data = _full_config_dict(subagents={"enabled": ["nonexistent-agent"]})
        with pytest.raises(ValueError, match="not defined"):
            load_from_dict(data)

    def test_user_defined_subagent(self):
        """User can define and enable custom subagents."""
        data = _full_config_dict(subagents={
            "enabled": ["general-purpose", "my-agent"],
            "definitions": {
                "my-agent": {
                    "description": "Custom agent",
                    "tools": ["web_search"],
                },
            },
        })
        config = load_from_dict(data)
        assert "my-agent" in config.subagents.enabled
        assert config.subagents.definitions["my-agent"].tools == ["web_search"]

    @pytest.mark.parametrize(("name", "loads"), [("research", True), ("my-agent", False)])
    def test_only_a_new_subagent_needs_a_description(self, name, loads):
        """A built-in's name changes only the fields given; a new subagent has
        no description to keep."""
        data = _full_config_dict(subagents={
            "enabled": ["general-purpose"],
            "definitions": {name: {"model": "m-deploy", "reasoning_effort": "low"}},
        })
        if loads:
            assert load_from_dict(data).subagents.definitions[name].model == "m-deploy"
        else:
            with pytest.raises(ValueError, match="needs a description"):
                load_from_dict(data)

    @pytest.mark.parametrize("value", [[], 0, ""])
    def test_a_definition_that_is_not_a_map_is_refused(self, value):
        data = _full_config_dict(subagents={"definitions": {"research": value}})
        with pytest.raises(ValueError, match="Invalid subagent definition 'research'"):
            load_from_dict(data)

    def test_a_bare_builtin_key_is_an_empty_patch(self):
        data = _full_config_dict(subagents={"definitions": {"research": None}})
        assert load_from_dict(data).subagents.definitions["research"].model_fields_set == set()

    def _one_subagent(self, **defn):
        return _full_config_dict(subagents={
            "enabled": ["my-agent"],
            "definitions": {"my-agent": {"description": "Custom agent", **defn}},
        })

    def test_mode_flash_is_refused_naming_sections(self):
        with pytest.raises(ValueError, match="mode: flash was retired") as refused:
            load_from_dict(self._one_subagent(mode="flash"))
        assert "subagents.definitions.my-agent" in str(refused.value)
        assert "sections:" in str(refused.value)

    def test_mode_flash_on_a_builtin_patch_is_refused_too(self):
        data = _full_config_dict(subagents={"definitions": {"research": {"mode": "flash"}}})
        with pytest.raises(ValueError, match="subagents.definitions.research: mode: flash"):
            load_from_dict(data)

    def test_mode_ptc_is_dropped_as_the_old_default(self):
        with_mode = load_from_dict(self._one_subagent(mode="ptc"))
        without = load_from_dict(self._one_subagent())
        defn = with_mode.subagents.definitions["my-agent"]
        assert "mode" not in defn.model_fields_set
        assert defn == without.subagents.definitions["my-agent"]

    @pytest.mark.parametrize("value", ["pttc", None, "Flash"])
    def test_any_other_mode_is_refused_as_before(self, value):
        with pytest.raises(ValueError, match="mode was retired; remove it"):
            load_from_dict(self._one_subagent(mode=value))

    def test_mode_ptc_on_a_builtin_patch_leaves_an_empty_patch(self):
        data = _full_config_dict(subagents={"definitions": {"research": {"mode": "ptc"}}})
        assert load_from_dict(data).subagents.definitions["research"].model_fields_set == set()


# ---------------------------------------------------------------------------
# load_from_dict — MCP servers
# ---------------------------------------------------------------------------


class TestLoadFromDictMCP:
    def test_empty_servers(self):
        config = load_from_dict(_full_config_dict())
        assert config.mcp.servers == []

    def test_with_mcp_servers(self):
        data = _full_config_dict()
        data["mcp"]["servers"] = [
            {"name": "tavily", "command": "npx", "args": ["-y", "tavily-mcp"]},
            {"name": "finance", "command": "python", "args": ["server.py"], "enabled": False},
        ]
        config = load_from_dict(data)
        assert len(config.mcp.servers) == 2
        assert config.mcp.servers[0].name == "tavily"
        assert config.mcp.servers[1].enabled is False


# ---------------------------------------------------------------------------
# load_from_dict — filesystem
# ---------------------------------------------------------------------------


class TestLoadFromDictFilesystem:
    @pytest.fixture(autouse=True)
    def _clean_env(self, monkeypatch):
        monkeypatch.delenv("SANDBOX_PROVIDER", raising=False)

    def test_filesystem_defaults(self):
        config = load_from_dict(_full_config_dict())
        assert config.filesystem.working_directory == "/home/workspace"
        assert config.filesystem.allowed_directories == ["/home/workspace", "/tmp"]

    def test_filesystem_with_custom_working_dir(self):
        """Custom working_directory from config should be applied."""
        data = _full_config_dict()
        data["filesystem"]["working_directory"] = "/workspace"
        config = load_from_dict(data)
        assert config.filesystem.working_directory == "/workspace"

    def test_filesystem_denied_directories(self):
        data = _full_config_dict()
        data["filesystem"]["denied_directories"] = ["/secret"]
        config = load_from_dict(data)
        assert config.filesystem.denied_directories == ["/secret"]


# ---------------------------------------------------------------------------
# load_from_dict — security
# ---------------------------------------------------------------------------


class TestLoadFromDictSecurity:
    def test_uses_create_default_security_config(self):
        """load_from_dict uses create_default_security_config(), not SecurityConfig()."""
        config = load_from_dict(_full_config_dict())
        # create_default_security_config uses DEFAULT_ALLOWED_IMPORTS
        from harness.config.core import DEFAULT_ALLOWED_IMPORTS
        assert config.security.allowed_imports == DEFAULT_ALLOWED_IMPORTS


# ---------------------------------------------------------------------------
# load_from_dict — compaction + search_api
# ---------------------------------------------------------------------------


class TestLoadFromDictCompaction:
    def test_default_compaction(self):
        """No compaction section should produce defaults."""
        config = load_from_dict(_full_config_dict())
        assert config.compaction.enabled is True
        assert config.compaction.token_threshold == 120000
        assert config.compaction.keep_tokens == 20_000

    def test_custom_compaction(self):
        data = _full_config_dict(compaction={
            "enabled": False,
            "token_threshold": 80000,
            "keep_tokens": 3,
            "truncate_args_idle_minutes": 30,
            "truncate_args_keep_messages": 10,
            "truncate_args_max_length": 1000,
        })
        config = load_from_dict(data)
        assert config.compaction.enabled is False
        assert config.compaction.token_threshold == 80000
        assert config.compaction.keep_tokens == 3
        assert config.compaction.truncate_args_idle_minutes == 30

    def test_partial_compaction(self):
        """Partial compaction section uses defaults for missing fields."""
        data = _full_config_dict(compaction={"enabled": True, "keep_tokens": 10})
        config = load_from_dict(data)
        assert config.compaction.keep_tokens == 10
        assert config.compaction.token_threshold == 120000  # default

    def test_default_search_api(self):
        config = load_from_dict(_full_config_dict())
        assert config.search_api == "tavily"

    def test_custom_search_api(self):
        data = _full_config_dict(search_api="serper")
        config = load_from_dict(data)
        assert config.search_api == "serper"

    def test_default_search_depth(self):
        config = load_from_dict(_full_config_dict())
        assert config.search_depth == "standard"

    def test_custom_search_depth(self):
        """Operators restore pre-branch behavior via search_depth in agent_config.yaml."""
        data = _full_config_dict(search_depth="deep")
        config = load_from_dict(data)
        assert config.search_depth == "deep"


# ---------------------------------------------------------------------------
# load_from_files — config search
# ---------------------------------------------------------------------------


class TestLoadFromFiles:
    @pytest.mark.asyncio
    async def test_raises_when_not_found(self):
        """Should raise FileNotFoundError with searched paths when config not found."""
        from harness.config.loaders import load_from_files

        with patch(
            "harness.config.loaders.find_config_file",
            return_value=None,
        ):
            with pytest.raises(FileNotFoundError, match="agent_config.yaml not found"):
                await load_from_files(search_paths=True)

    @pytest.mark.asyncio
    async def test_loads_from_explicit_path(self, tmp_path):
        """Should load config from explicit file path."""
        import yaml
        from harness.config.loaders import load_from_files

        config_data = _full_config_dict()
        config_file = tmp_path / "agent_config.yaml"
        config_file.write_text(yaml.dump(config_data))

        config = await load_from_files(config_file=config_file, search_paths=False)
        assert config.llm.name == "test-model"
        assert config.config_file_dir == tmp_path

    @pytest.mark.asyncio
    async def test_auto_generate(self, tmp_path):
        """auto_generate=True should create template when config not found."""
        from harness.config.loaders import load_from_files

        with (
            patch("harness.config.loaders.find_config_file", return_value=None),
            patch(
                "harness.config.loaders.get_default_config_dir",
                return_value=tmp_path,
            ),
        ):
            # auto_generate creates a template, but it has placeholder values
            # so load_from_dict will likely fail or succeed depending on the template
            # The test verifies the auto_generate path creates a file
            try:
                await load_from_files(auto_generate=True)
            except (ValueError, KeyError):
                pass  # Template has placeholder values that may not validate

            # Template file should have been created
            assert (tmp_path / "agent_config.yaml").exists()


# ---------------------------------------------------------------------------
# generate_config_template
# ---------------------------------------------------------------------------


class TestGenerateConfigTemplate:
    def test_creates_config_file(self, tmp_path):
        result = generate_config_template(tmp_path)
        assert "agent_config.yaml" in result
        assert result["agent_config.yaml"].exists()

    def test_raises_on_existing_no_overwrite(self, tmp_path):
        generate_config_template(tmp_path)
        with pytest.raises(FileExistsError):
            generate_config_template(tmp_path, overwrite=False)

    def test_overwrites_when_requested(self, tmp_path):
        generate_config_template(tmp_path)
        result = generate_config_template(tmp_path, overwrite=True)
        assert result["agent_config.yaml"].exists()

    def test_template_content_is_valid_yaml(self, tmp_path):
        import yaml

        result = generate_config_template(tmp_path)
        content = result["agent_config.yaml"].read_text()
        data = yaml.safe_load(content)
        # Template should have required sections
        assert "llm" in data
        assert "daytona" in data["sandbox"]
        assert "provider" not in data["sandbox"]  # detected from the keys
        assert "mcp" in data
        assert "logging" in data
        assert "filesystem" in data
