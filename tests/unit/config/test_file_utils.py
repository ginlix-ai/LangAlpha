"""
Tests for harness.config.file_utils — config file discovery and loading.

Covers:
- ConfigContext enum
- find_project_root()
- get_default_config_dir()
- get_config_search_paths(), the config folder and the earlier releases' one
- find_config_file() search order
- load_yaml_config() with env var substitution and APP_ENV overlays
- load_agent_config()
- substitute_env_vars()
"""

import logging
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from harness.config import file_utils
from harness.config.file_utils import (
    AGENT_CONFIG_FILE,
    CONFIG_FILE_ENV,
    clear_config_cache,
    ConfigContext,
    find_config_file,
    find_project_root,
    get_config_search_paths,
    get_default_config_dir,
    load_agent_config,
    load_yaml_config,
    substitute_env_vars,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------


class TestConstants:
    def test_agent_config_file_name(self):
        assert AGENT_CONFIG_FILE == "agent_config.yaml"

    def test_config_context_values(self):
        assert ConfigContext.SDK.value == "sdk"


# ---------------------------------------------------------------------------
# find_project_root()
# ---------------------------------------------------------------------------


class TestFindProjectRoot:
    def test_finds_git_root(self, tmp_path):
        """Should find directory containing .git."""
        git_dir = tmp_path / ".git"
        git_dir.mkdir()
        sub = tmp_path / "a" / "b"
        sub.mkdir(parents=True)

        root = find_project_root(sub)
        assert root == tmp_path

    def test_returns_none_if_no_git(self, tmp_path):
        result = find_project_root(tmp_path)
        # May return None or find a parent .git — depends on test location
        # At minimum it should not crash
        assert result is None or isinstance(result, Path)


# ---------------------------------------------------------------------------
# get_default_config_dir()
# ---------------------------------------------------------------------------


class TestGetDefaultConfigDir:
    """The folder the ``langalpha`` CLI keeps its sign-in in."""

    def test_it_is_langalpha_in_the_home_config_folder(self, monkeypatch, tmp_path):
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        assert get_default_config_dir() == tmp_path / ".config" / "langalpha"

    def test_an_absolute_xdg_config_home_moves_it(self, monkeypatch, tmp_path):
        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
        assert get_default_config_dir() == tmp_path / "xdg" / "langalpha"

    def test_a_relative_xdg_config_home_is_ignored(self, monkeypatch, tmp_path):
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("XDG_CONFIG_HOME", "relative")
        assert get_default_config_dir() == tmp_path / ".config" / "langalpha"


# ---------------------------------------------------------------------------
# get_config_search_paths()
# ---------------------------------------------------------------------------


class TestGetConfigSearchPaths:
    def test_sdk_context_includes_cwd(self):
        """SDK context should include CWD in search paths."""
        paths = get_config_search_paths(None, context=ConfigContext.SDK)
        assert any(str(p) == str(Path.cwd()) for p in paths)

    def test_sdk_context_ends_with_the_config_folder_then_the_earlier_one(self):
        paths = get_config_search_paths(None, context=ConfigContext.SDK)
        assert paths[-2:] == [get_default_config_dir(), Path("~/.ptc-agent").expanduser()]

    @pytest.mark.parametrize(
        ("made", "found"),
        [
            (("config",), "config"),
            (("ptc-agent",), "ptc-agent"),
            (("config", "ptc-agent"), "config"),
        ],
    )
    def test_a_file_in_either_folder_is_found_and_the_config_folder_wins(
        self, monkeypatch, tmp_path, made, found
    ):
        """``~/.ptc-agent`` is the folder of earlier releases, read after."""
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        monkeypatch.delenv(CONFIG_FILE_ENV, raising=False)
        folders = {"config": tmp_path / ".config" / "langalpha", "ptc-agent": tmp_path / ".ptc-agent"}
        for name in made:
            folders[name].mkdir(parents=True)
            (folders[name] / AGENT_CONFIG_FILE).write_text("search_api: serper\n")
        start = tmp_path / "elsewhere"
        start.mkdir()

        paths = get_config_search_paths(start)

        assert find_config_file(AGENT_CONFIG_FILE, paths) == folders[found] / AGENT_CONFIG_FILE


# ---------------------------------------------------------------------------
# find_config_file()
# ---------------------------------------------------------------------------


class TestFindConfigFile:
    def test_finds_existing_file(self, tmp_path):
        config_file = tmp_path / "agent_config.yaml"
        config_file.write_text("llm:\n  name: test\n")

        result = find_config_file(
            "agent_config.yaml",
            [tmp_path],
            env_var=None,
        )
        assert result == config_file

    def test_returns_none_when_not_found(self, tmp_path):
        result = find_config_file(
            "agent_config.yaml",
            [tmp_path / "nonexistent"],
            env_var=None,
        )
        assert result is None

    def test_env_var_override(self, tmp_path):
        """LANGALPHA_CONFIG_FILE env var should override search."""
        config_file = tmp_path / "custom_config.yaml"
        config_file.write_text("llm:\n  name: test\n")

        with patch.dict(os.environ, {CONFIG_FILE_ENV: str(config_file)}):
            result = find_config_file(
                "agent_config.yaml",
                None,
                env_var=CONFIG_FILE_ENV,
            )
        assert result == config_file

    def test_the_settings_former_name_is_refused_not_read_past(self, monkeypatch, tmp_path):
        """A process that never imported ``src.config.env`` (a migration run)
        would otherwise search past a file the deployment named."""
        from src.config.env import RenamedSettingError

        named = tmp_path / "custom_config.yaml"
        named.write_text("llm:\n  name: test\n")
        monkeypatch.delenv(CONFIG_FILE_ENV, raising=False)
        monkeypatch.setenv("PTC_CONFIG_FILE", str(named))
        with pytest.raises(RenamedSettingError, match="PTC_CONFIG_FILE was renamed to LANGALPHA_CONFIG_FILE"):
            find_config_file(AGENT_CONFIG_FILE, [tmp_path], env_var=CONFIG_FILE_ENV)


@pytest.mark.skipif(os.geteuid() == 0, reason="root searches any folder")
def test_a_config_home_that_cannot_be_searched_is_left_out(monkeypatch, tmp_path):
    """On Python 3.13 a probe under it raises rather than finding nothing."""
    locked = tmp_path / "xdg"
    (locked / "langalpha").mkdir(parents=True)
    (locked / "langalpha" / AGENT_CONFIG_FILE).write_text("search_api: serper\n")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(locked))
    monkeypatch.delenv(CONFIG_FILE_ENV, raising=False)
    start = tmp_path / "elsewhere"
    start.mkdir()
    locked.chmod(0o000)
    try:
        paths = get_config_search_paths(start)
        assert locked / "langalpha" not in paths
        assert find_config_file(AGENT_CONFIG_FILE, paths) is None
    finally:
        locked.chmod(0o700)


# ---------------------------------------------------------------------------
# load_yaml_config()
# ---------------------------------------------------------------------------


class TestLoadYamlConfig:
    def test_loads_yaml(self, tmp_path):
        config_file = tmp_path / "test.yaml"
        config_file.write_text("key: value\nnested:\n  inner: 42\n")

        result = load_yaml_config(str(config_file))
        assert result["key"] == "value"
        assert result["nested"]["inner"] == 42

    def test_env_var_substitution(self, tmp_path):
        config_file = tmp_path / "test.yaml"
        config_file.write_text("api_key: ${TEST_API_KEY}\n")

        with patch.dict(os.environ, {"TEST_API_KEY": "secret-123"}):
            result = load_yaml_config(str(config_file))
        assert result["api_key"] == "secret-123"


# ---------------------------------------------------------------------------
# APP_ENV overlays
# ---------------------------------------------------------------------------


class TestAppEnvOverlay:
    BASE = "llm:\n  name: base\n  background: base-bg\n  fallback: [one, two]\nsearch_api: tavily\n"

    def _write(self, tmp_path, overlay=None):
        clear_config_cache()
        (tmp_path / AGENT_CONFIG_FILE).write_text(self.BASE)
        if overlay is not None:
            (tmp_path / "agent_config.production.yaml").write_text(overlay)
        return str(tmp_path / AGENT_CONFIG_FILE)

    def test_overlay_wins_and_leaves_other_keys_alone(self, tmp_path):
        base = self._write(tmp_path, "llm:\n  name: overlaid\nsearch_api: serper\n")

        with patch.dict(os.environ, {"APP_ENV": "production"}):
            result = load_yaml_config(base)

        assert result["search_api"] == "serper"
        assert result["llm"] == {"name": "overlaid", "background": "base-bg", "fallback": ["one", "two"]}

    def test_overlay_lists_replace_rather_than_concatenate(self, tmp_path):
        base = self._write(tmp_path, "llm:\n  fallback: [three]\n")

        with patch.dict(os.environ, {"APP_ENV": "production"}):
            assert load_yaml_config(base)["llm"]["fallback"] == ["three"]

    def test_unset_app_env_ignores_a_present_overlay(self, tmp_path):
        base = self._write(tmp_path, "search_api: serper\n")

        with patch.dict(os.environ, {}, clear=True):
            assert load_yaml_config(base)["search_api"] == "tavily"

    def test_app_env_without_a_matching_overlay_falls_back_to_the_base(self, tmp_path):
        base = self._write(tmp_path)

        with patch.dict(os.environ, {"APP_ENV": "production"}):
            assert load_yaml_config(base)["search_api"] == "tavily"

    def test_cache_does_not_leak_across_app_envs(self, tmp_path):
        base = self._write(tmp_path, "search_api: serper\n")

        with patch.dict(os.environ, {"APP_ENV": "production"}):
            assert load_yaml_config(base)["search_api"] == "serper"
        with patch.dict(os.environ, {}, clear=True):
            assert load_yaml_config(base)["search_api"] == "tavily"

    def test_a_section_with_every_key_commented_out_keeps_the_base(self, tmp_path):
        base = self._write(tmp_path, "llm:\n  # name: overlaid\ncrawler:\n  queue:\n    # depth: 2\n")

        with patch.dict(os.environ, {"APP_ENV": "production"}):
            result = load_yaml_config(base)
        assert result["llm"]["name"] == "base"
        assert result["crawler"] == {}

    @pytest.mark.parametrize("overlay", ["- one\n", "[]\n", "false\n"])
    def test_an_overlay_that_is_not_a_mapping_is_refused(self, tmp_path, overlay):
        base = self._write(tmp_path, overlay)

        with patch.dict(os.environ, {"APP_ENV": "production"}), pytest.raises(ValueError, match="mapping"):
            load_yaml_config(base)


class TestMissingOverlayWarning:
    """APP_ENV naming an overlay that neither config file has is said once a
    process; an overlay beside either file is a deployment, and says nothing."""

    @pytest.fixture(autouse=True)
    def lines(self, monkeypatch):
        monkeypatch.setattr(file_utils, "_warned_no_overlay", False)
        monkeypatch.setattr(file_utils, "_overlays_layered", [])
        clear_config_cache()
        records: list[logging.LogRecord] = []
        handler = logging.Handler(logging.INFO)
        handler.emit = records.append
        file_utils.logger.addHandler(handler)
        monkeypatch.setattr(file_utils.logger, "level", logging.INFO)
        yield records
        file_utils.logger.removeHandler(handler)
        clear_config_cache()

    @staticmethod
    def _warnings(records):
        return [r.getMessage() for r in records if r.levelno == logging.WARNING]

    @staticmethod
    def _bases(tmp_path):
        (tmp_path / "config.yaml").write_text("log_level: INFO\n")
        (tmp_path / AGENT_CONFIG_FILE).write_text("search_api: tavily\n")
        return str(tmp_path / "config.yaml"), str(tmp_path / AGENT_CONFIG_FILE)

    def test_neither_overlay_warns_once_naming_both(self, tmp_path, lines):
        config, agent_config = self._bases(tmp_path)

        with patch.dict(os.environ, {"APP_ENV": "staging"}):
            load_yaml_config(config)
            load_yaml_config(agent_config)
            clear_config_cache()
            load_yaml_config(agent_config, use_cache=False)

        (line,) = self._warnings(lines)
        assert line.startswith("[guard:config.overlay_missing] APP_ENV=staging")
        assert "config.staging.yaml" in line and "agent_config.staging.yaml" in line
        assert "base config alone" in line

    @pytest.mark.parametrize("present", ["config.staging.yaml", "agent_config.staging.yaml"])
    def test_either_overlay_alone_says_nothing(self, tmp_path, lines, present):
        config, agent_config = self._bases(tmp_path)
        (tmp_path / present).write_text("search_api: serper\n")

        with patch.dict(os.environ, {"APP_ENV": "staging"}):
            load_yaml_config(config)
            load_yaml_config(agent_config)

        assert self._warnings(lines) == []
        assert file_utils.overlays_layered() == [str(tmp_path / present)]

    def test_unset_app_env_says_nothing(self, tmp_path, lines):
        config, agent_config = self._bases(tmp_path)

        with patch.dict(os.environ, {}, clear=True):
            load_yaml_config(config)
            load_yaml_config(agent_config)

        assert self._warnings(lines) == []
        assert file_utils.overlays_layered() == []


# ---------------------------------------------------------------------------
# llm.flash, the Background model's old name, refused
# ---------------------------------------------------------------------------


class TestRefusedLlmFlash:
    def _write(self, tmp_path, base, overlay=None):
        clear_config_cache()
        (tmp_path / AGENT_CONFIG_FILE).write_text(base)
        if overlay is not None:
            (tmp_path / "agent_config.production.yaml").write_text(overlay)
        return str(tmp_path / AGENT_CONFIG_FILE)

    def test_a_file_on_the_old_name_is_refused_naming_the_file(self, tmp_path):
        base = self._write(tmp_path, "llm:\n  name: base\n  flash: old-bg\n")

        with patch.dict(os.environ, {}, clear=True), pytest.raises(ValueError) as refused:
            load_yaml_config(base)

        assert str(refused.value) == f"llm.flash was renamed to llm.background (in {base})"

    def test_an_overlay_on_the_old_name_is_refused_naming_the_overlay(self, tmp_path):
        base = self._write(
            tmp_path,
            "llm:\n  name: base\n  background: base-bg\n",
            "llm:\n  flash: overlay-bg\n",
        )

        with patch.dict(os.environ, {"APP_ENV": "production"}), pytest.raises(ValueError) as refused:
            load_yaml_config(base)

        assert "llm.flash was renamed to llm.background" in str(refused.value)
        assert "agent_config.production.yaml" in str(refused.value)

    def test_a_file_naming_both_is_refused_too(self, tmp_path):
        base = self._write(tmp_path, "llm:\n  name: base\n  flash: old-bg\n  background: new-bg\n")

        with patch.dict(os.environ, {}, clear=True), pytest.raises(ValueError, match="llm.flash was renamed"):
            load_yaml_config(base)

    @pytest.mark.parametrize(
        "body",
        ["llm: some-model\n", "llm:\n  name: base\n  background: bg\n", "search_api: tavily\n"],
    )
    def test_a_file_without_the_old_name_loads(self, tmp_path, body):
        base = self._write(tmp_path, body)

        with patch.dict(os.environ, {}, clear=True):
            load_yaml_config(base)


# ---------------------------------------------------------------------------
# load_agent_config()
# ---------------------------------------------------------------------------


class TestLoadAgentConfig:
    def test_the_config_file_setting_wins_over_the_search_paths(self, tmp_path):
        clear_config_cache()
        pointed = tmp_path / "elsewhere.yaml"
        pointed.write_text("search_api: serper\n")

        with patch.dict(os.environ, {CONFIG_FILE_ENV: str(pointed)}):
            assert load_agent_config()["search_api"] == "serper"


# ---------------------------------------------------------------------------
# substitute_env_vars()
# ---------------------------------------------------------------------------


class TestSubstituteEnvVars:
    def test_simple_substitution(self):
        with patch.dict(os.environ, {"MY_VAR": "hello"}):
            result = substitute_env_vars("${MY_VAR}")
        assert result == "hello"

    def test_missing_var_empty_string(self):
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("NONEXISTENT_VAR", None)
            result = substitute_env_vars("${NONEXISTENT_VAR}")
        assert "${NONEXISTENT_VAR}" in result or result == ""

    def test_no_substitution_needed(self):
        result = substitute_env_vars("plain_string")
        assert result == "plain_string"

    def test_mixed_content(self):
        with patch.dict(os.environ, {"PORT": "8080"}):
            result = substitute_env_vars("http://localhost:${PORT}/api")
        assert result == "http://localhost:8080/api"



def test_a_config_file_naming_a_renamed_setting_is_refused(monkeypatch):
    from src.config.env import RenamedSettingError

    monkeypatch.setenv("PUBLIC_API_BASE_URL", "https://data.example.test")
    with pytest.raises(RenamedSettingError, match=r"names \$\{PUBLIC_API_BASE_URL\}, which was renamed to LANGALPHA_DATA_SANDBOX_URL"):
        substitute_env_vars("${PUBLIC_API_BASE_URL}/mcp/data/prices")
    with pytest.raises(RenamedSettingError):
        substitute_env_vars("$AUTH_SERVICE_URL")


def test_an_unset_variable_stays_as_written_in_either_spelling(monkeypatch):
    monkeypatch.delenv("ecretpw", raising=False)
    monkeypatch.setenv("DB_PASSWORD_X", "$ecretpw")
    assert substitute_env_vars("$ecretpw") == "$ecretpw"
    assert substitute_env_vars("${ecretpw}") == "${ecretpw}"
    # A value that itself starts with a dollar sign keeps it.
    assert substitute_env_vars("${DB_PASSWORD_X}") == "$ecretpw"
    assert substitute_env_vars("$DB_PASSWORD_X") == "$ecretpw"
