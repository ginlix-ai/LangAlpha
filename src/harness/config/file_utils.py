"""Config file discovery and YAML loading utilities.

This module provides self-contained utilities for finding and loading
configuration files, with no dependencies on the server package (src.*).

Functions:
- Config file search: find_config_file, get_config_search_paths, find_project_root
- Config directory: get_default_config_dir, ensure_config_dir
- YAML loading: load_yaml_config, load_agent_config, clear_config_cache, overlays_layered
- Env var substitution: substitute_env_vars
"""

from __future__ import annotations

import logging
import os
import re
from enum import Enum
from pathlib import Path
from typing import Any

import yaml

logger = logging.getLogger(__name__)

# Config filenames
AGENT_CONFIG_FILE = "agent_config.yaml"
#: An explicit path to agent_config.yaml, read before any search.
CONFIG_FILE_ENV = "LANGALPHA_CONFIG_FILE"
#: The config folder of earlier releases, where a person may still keep
#: files: searched after ``get_default_config_dir()``, and never written.
PREVIOUS_CONFIG_DIR = Path("~/.ptc-agent")
#: LangAlpha's folder in a config home, the one the ``langalpha`` CLI keeps
#: its sign-in in. Defined here rather than in ``harness.core.paths``, which
#: re-exports it, because importing ``harness.core`` loads the whole sandbox.
LANGALPHA_CONFIG_DIR: str = "langalpha"


class ConfigContext(str, Enum):
    """Context for configuration loading behavior."""

    SDK = "sdk"  # CWD → git root → ~/.config/langalpha/ → ~/.ptc-agent/


# =============================================================================
# Environment Variable Substitution
# =============================================================================


def _env_value(name: str, unresolved: str) -> str:
    """*name*'s value, else *unresolved*; refused for a setting a release renamed,
    which is never set (setting it fails the boot), so it would expand to nothing."""
    try:
        from src.config.env import RENAMED_SETTINGS, RenamedSettingError
    except ImportError:
        return os.getenv(name, unresolved)
    if name in RENAMED_SETTINGS:
        raise RenamedSettingError(
            f"A config file names ${{{name}}}, which was renamed to {RENAMED_SETTINGS[name]}: "
            f"write ${{{RENAMED_SETTINGS[name]}}} instead."
        )
    return os.getenv(name, unresolved)


def _refuse_former_names(name: str) -> None:
    """Fail when a former name of the setting *name* is still set, as the
    server's boot does; a process that never imports ``src.config.env`` (a
    migration run, a library user) would otherwise read past it."""
    try:
        from src.config.env import refuse_former_names
    except ImportError:
        return
    refuse_former_names(name)


def substitute_env_vars(value: str) -> str:
    """Replace environment variables in string values.

    Supports both formats:
    - $VAR - Simple format
    - ${VAR} - Bash-style format with braces
    """
    if not isinstance(value, str):
        return value

    # Handle ${VAR} format first (bash style)
    pattern = r"\$\{([^}]+)\}"
    result = re.sub(
        pattern,
        lambda m: _env_value(m.group(1), m.group(0)),
        value,
    )

    # Handle $VAR format (simple)
    if result.startswith("$") and not result.startswith("${"):
        env_var = result[1:]
        if env_var.isidentifier():
            return _env_value(env_var, env_var)

    return result


def _process_dict(config: dict[str, Any]) -> dict[str, Any]:
    """Recursively process dictionary to replace environment variables."""
    if not config:
        return {}
    result = {}
    for key, value in config.items():
        if isinstance(value, dict):
            result[key] = _process_dict(value)
        elif isinstance(value, list):
            result[key] = _process_list(value)
        elif isinstance(value, str):
            result[key] = substitute_env_vars(value)
        else:
            result[key] = value
    return result


def _process_list(config_list: list[Any]) -> list[Any]:
    """Recursively process list to replace environment variables."""
    result = []
    for item in config_list:
        if isinstance(item, dict):
            result.append(_process_dict(item))
        elif isinstance(item, list):
            result.append(_process_list(item))
        elif isinstance(item, str):
            result.append(substitute_env_vars(item))
        else:
            result.append(item)
    return result


# =============================================================================
# Config File Search
# =============================================================================


def find_project_root(start_path: Path | None = None) -> Path | None:
    """Find git repository root by walking up from start_path."""
    current = start_path or Path.cwd()
    while current != current.parent:
        if (current / ".git").exists():
            return current
        current = current.parent
    return None


def langalpha_config_dir(home: str, config_home: str | None = None) -> str:
    """LangAlpha's folder in the config home of a login whose home is ``home``
    and whose ``$XDG_CONFIG_HOME`` is ``config_home``; a relative one is
    ignored, as the XDG spec has it."""
    base = config_home if config_home and config_home.startswith("/") else home.rstrip("/") + "/.config"
    return f"{base.rstrip('/')}/{LANGALPHA_CONFIG_DIR}"


def get_default_config_dir() -> Path:
    """This process's ``langalpha_config_dir``."""
    return Path(langalpha_config_dir("~", os.environ.get("XDG_CONFIG_HOME"))).expanduser()


def searchable_folders(folders: list[Path]) -> list[Path]:
    """*folders* less any this process cannot search, so a caller's own probes
    under them cannot raise.

    On Python 3.13 ``Path.exists()`` raises ``PermissionError`` under a parent
    that cannot be searched (a root-owned ``~/.config``, say) rather than
    returning False. A folder that is not there is kept: probes under it find
    nothing."""
    kept = []
    for folder in folders:
        try:
            os.stat(folder)
        except (FileNotFoundError, NotADirectoryError):
            kept.append(folder)
            continue
        except OSError:
            continue
        if os.access(folder, os.R_OK | os.X_OK):
            kept.append(folder)
    return kept


def ensure_config_dir() -> Path:
    """Ensure the default config directory exists."""
    config_dir = get_default_config_dir()
    config_dir.mkdir(parents=True, exist_ok=True)
    return config_dir


def get_config_search_paths(
    start_path: Path | None = None,
    *,
    context: ConfigContext = ConfigContext.SDK,
) -> list[Path]:
    """Get ordered list of config search paths.

    Search order: CWD → project root → ~/.config/langalpha/ → ~/.ptc-agent/
    """
    cwd = start_path or Path.cwd()

    paths = [cwd]
    project_root = find_project_root(cwd)
    if project_root and project_root != cwd:
        paths.append(project_root)
    paths.append(get_default_config_dir())
    paths.append(PREVIOUS_CONFIG_DIR.expanduser())
    return searchable_folders(paths)


def find_config_file(
    filename: str,
    search_paths: list[Path] | None = None,
    env_var: str | None = None,
    *,
    context: ConfigContext = ConfigContext.SDK,
) -> Path | None:
    """Find first existing config file in search paths."""
    if env_var:
        _refuse_former_names(env_var)
        env_path = os.getenv(env_var)
        if env_path:
            path = Path(env_path)
            if path.exists():
                return path

    if search_paths is None:
        search_paths = get_config_search_paths(context=context)

    for search_path in search_paths:
        candidate = search_path / filename
        if candidate.exists():
            return candidate

    return None


# =============================================================================
# YAML Loading with Caching
# =============================================================================

_config_cache: dict[str, dict[str, Any]] = {}

#: The two files an APP_ENV overlay is layered over, each one's overlay beside it.
_OVERLAID_FILES = ("config.yaml", AGENT_CONFIG_FILE)
#: The overlays this process has layered, in the order it read them.
_overlays_layered: list[str] = []
_warned_no_overlay = False


def overlays_layered() -> list[str]:
    """The APP_ENV overlays this process has layered, as paths."""
    return list(_overlays_layered)


def _warn_if_no_overlay(folder: Path, app_env: str) -> None:
    """Say once a process that APP_ENV names an overlay and neither config
    file has one in *folder*: the process then runs on the base config alone,
    which nothing else would show. One without the other is a deployment that
    overrides a single file, and says nothing."""
    global _warned_no_overlay
    if _warned_no_overlay:
        return
    names = [f"{Path(name).stem}.{app_env}{Path(name).suffix}" for name in _OVERLAID_FILES]
    if any((folder / name).is_file() for name in names):
        return
    _warned_no_overlay = True
    message = "APP_ENV=%s, but neither %s nor %s is in %s; running on the base config alone"
    args = (app_env, *names, folder)
    try:
        from src.utils.refusals import refused
    except ImportError:  # the harness installed without the server
        logger.warning(f"[guard:config.overlay_missing] {message}", *args)
        return
    refused(logger, "config.overlay_missing", message, *args)


def _read_yaml(file_path: str | Path) -> Any:
    # Only an empty file reads as {}: a falsey non-mapping (`[]`, `false`) has to
    # reach the overlay check intact, or it passes as an empty overlay.
    with open(file_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return {} if data is None else data


def _deep_merge(base: Any, overlay: Any) -> Any:
    """Nested maps merge key by key; lists replace outright, because they are
    ordered preference chains (llm.fallback, fetch_chain) where appending would
    keep an entry the overlay meant to drop. A null sets nothing, at any depth:
    a section whose keys are all commented out parses as null and must not wipe
    the base or reach a validator."""
    if not isinstance(overlay, dict):
        return overlay
    merged = dict(base) if isinstance(base, dict) else {}
    for key, value in overlay.items():
        if value is not None:
            merged[key] = _deep_merge(merged.get(key), value)
    return merged


def refuse_renamed_llm_keys(config: Any, source: str | Path) -> None:
    """Fail on ``llm.flash``, the Background model's name before ``llm.background``.

    Read as an unknown key it would be ignored, and the Background model would
    quietly become the main one, so a file still on it stops the load instead.
    Run on each file, so the error names the one to fix.
    """
    llm = config.get("llm") if isinstance(config, dict) else None
    if isinstance(llm, dict) and "flash" in llm:
        raise ValueError(f"llm.flash was renamed to llm.background (in {source})")


def warn_retired_compaction_keys(config: Any, source: str | Path) -> None:
    """Warn on ``compaction.keep_messages``, which a summary no longer reads.

    Ignored as an unknown key, it would change what a deployment keeps with
    no word of it. Warned, not refused: the token tail that replaces it is a
    safe default, and a file kept from before it should still load.
    """
    compaction = config.get("compaction") if isinstance(config, dict) else None
    if isinstance(compaction, dict) and "keep_messages" in compaction:
        logger.warning(
            f"compaction.keep_messages is no longer read (in {source}); a summary "
            "keeps the newest compaction.keep_tokens instead"
        )


def _keep_mcp_header_references(raw: dict[str, Any], processed: dict[str, Any]) -> None:
    """Put each MCP server's ``headers`` back as written, ``${VAR}`` and all.

    They are expanded where they are sent, strictly (``header_env``): expanded
    here, a variable unset or empty would already be gone, and the value would
    sit in the config object every reader of it holds.
    """
    raw_servers = (raw.get("mcp") or {}).get("servers") if isinstance(raw.get("mcp"), dict) else None
    servers = (processed.get("mcp") or {}).get("servers") if isinstance(processed.get("mcp"), dict) else None
    if not isinstance(raw_servers, list) or not isinstance(servers, list):
        return
    for written, server in zip(raw_servers, servers, strict=True):
        if isinstance(written, dict) and isinstance(server, dict) and "headers" in written:
            server["headers"] = written["headers"]


def load_yaml_config(file_path: str, use_cache: bool = True) -> dict[str, Any]:
    """Load and process YAML configuration file with env var substitution.

    APP_ENV layers a sibling overlay on top: APP_ENV=production reads
    agent_config.production.yaml beside agent_config.yaml. Applied at load
    rather than at discovery, so every caller picks it up without knowing it
    exists; an overlay is never loaded without its base beside it.
    """
    if not os.path.exists(file_path):
        logger.warning(f"Configuration file not found: {file_path}")
        return {}

    app_env = os.getenv("APP_ENV", "").strip()
    cache_key = f"{file_path}|{app_env}"
    if use_cache and cache_key in _config_cache:
        return _config_cache[cache_key]

    raw_config = _read_yaml(file_path)
    refuse_renamed_llm_keys(raw_config, file_path)
    warn_retired_compaction_keys(raw_config, file_path)

    if app_env:
        base = Path(file_path)
        overlay = base.with_name(f"{base.stem}.{app_env}{base.suffix}")
        if overlay.is_file():
            overlay_config = _read_yaml(overlay)
            if not isinstance(overlay_config, dict):
                raise ValueError(f"{overlay} must be a mapping of config keys")
            refuse_renamed_llm_keys(overlay_config, overlay)
            warn_retired_compaction_keys(overlay_config, overlay)
            raw_config = _deep_merge(raw_config, overlay_config)
            logger.info(f"Applied {overlay.name} over {file_path}")
            if str(overlay) not in _overlays_layered:
                _overlays_layered.append(str(overlay))
        else:
            _warn_if_no_overlay(base.parent, app_env)

    if not raw_config:
        logger.warning(f"Empty configuration file: {file_path}")
        return {}

    processed_config = _process_dict(raw_config)
    _keep_mcp_header_references(raw_config, processed_config)

    logger.debug(f"Loaded configuration from {file_path} (settings: {len(processed_config)})")

    if use_cache:
        _config_cache[cache_key] = processed_config
    return processed_config


def load_agent_config() -> dict[str, Any]:
    """agent_config.yaml as a raw dict, from the same file the agent's own
    loader picks: LANGALPHA_CONFIG_FILE first, then the search paths."""
    path = find_config_file(AGENT_CONFIG_FILE, env_var=CONFIG_FILE_ENV)
    return load_yaml_config(str(path)) if path else {}


def clear_config_cache() -> None:
    """Clear the configuration cache."""
    global _config_cache
    _config_cache = {}
    logger.debug("Configuration cache cleared")
