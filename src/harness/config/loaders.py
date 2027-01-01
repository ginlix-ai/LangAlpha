"""Configuration loaders for file-based config.

This module provides functions to load AgentConfig and CoreConfig from files.

Usage:
    # File-based loading (CLI, LangGraph)
    from harness.config import load_from_files
    config = await load_from_files()

Config Search Paths:
    When no explicit path is provided, files are searched in order:
    1. Current working directory
    2. Project root (git repository root)
    3. ~/.config/langalpha/ (user config directory), then ~/.ptc-agent/

    Environment variable overrides:
    - LANGALPHA_CONFIG_FILE: explicit path to agent_config.yaml

LLM Configuration:
    LLM models are configured by name in agent_config.yaml and resolved
    at runtime via src/llms/create_llm() using models.json.
"""

import asyncio
import logging
from pathlib import Path
from typing import Any

from harness.config.agent import (
    DEFAULT_USER_SKILLS_DIR,
    AgentConfig,
    CompactionConfig,
    PromptSuggestionConfig,
    LLMConfig,
    SkillsConfig,
    SubagentConfig,
    SubagentsConfig,
)
from harness.config.core import (
    CoreConfig,
    KindsInReach,
    create_default_security_config,
)
from harness.config.utils import (
    configure_structlog,
    create_filesystem_config,
    create_logging_config,
    create_mcp_config,
    create_sandbox_config,
    default_search_api,
    load_dotenv_async,
    validate_required_sections,
)
from harness.config.file_utils import (
    AGENT_CONFIG_FILE,
    CONFIG_FILE_ENV,
    find_config_file,
    get_config_search_paths,
    load_yaml_config,
    refuse_renamed_llm_keys,
)

logger = logging.getLogger(__name__)


async def _resolve_config_file(
    config_file: Path | None,
    *,
    search_paths: bool,
) -> tuple[Path, dict[str, Any]]:
    """Find and load agent_config.yaml, returning the path and parsed data.

    Raises:
        FileNotFoundError: If agent_config.yaml is not found
    """
    cwd = await asyncio.to_thread(Path.cwd)

    if config_file is None:
        if search_paths:
            config_file = await asyncio.to_thread(
                find_config_file, AGENT_CONFIG_FILE, env_var=CONFIG_FILE_ENV
            )
        else:
            config_file = cwd / AGENT_CONFIG_FILE

    if config_file is None or not config_file.exists():
        searched = (
            await asyncio.to_thread(get_config_search_paths)
            if search_paths
            else [cwd]
        )
        raise FileNotFoundError(
            f"agent_config.yaml not found in search paths:\n"
            f"  {chr(10).join(str(p) for p in searched)}\n"
            f"Create one or set {CONFIG_FILE_ENV} environment variable."
        )

    config_data = await asyncio.to_thread(load_yaml_config, str(config_file))
    return config_file, config_data


async def load_from_files(
    config_file: Path | None = None,
    env_file: Path | None = None,
    *,
    search_paths: bool = True,
    autodetect: bool = True,
    in_reach: KindsInReach | None = None,
) -> AgentConfig:
    """Load AgentConfig from config files (agent_config.yaml, .env).

    Search order: CWD → git root → ~/.config/langalpha/ → ~/.ptc-agent/

    Environment variable overrides:
    - LANGALPHA_CONFIG_FILE: explicit path to agent_config.yaml

    LLM models are specified by name in agent_config.yaml and resolved
    at runtime via src/llms/create_llm() using models.json.

    Args:
        config_file: Optional path to agent_config.yaml file
        env_file: Optional path to .env file
        search_paths: If True, search multiple paths for config files
        autodetect: Fill what the config leaves open (the sandbox provider,
            a search engine without a key) from the keys present
        in_reach: A self-hosted owner's sandbox choice made in the app

    Returns:
        Configured AgentConfig instance

    Raises:
        FileNotFoundError: If agent_config.yaml is not found
        ValueError: If required configuration is missing or invalid
        KeyError: If required fields are missing from config files
    """
    await load_dotenv_async(env_file)
    config_file, config_data = await _resolve_config_file(
        config_file,
        search_paths=search_paths,
    )

    config = load_from_dict(config_data, autodetect=autodetect, in_reach=in_reach)
    config.config_file_dir = config_file.parent if config_file else None
    return config


def _validate_core_sections(config_data: dict[str, Any]) -> None:
    validate_required_sections(config_data, ["mcp", "logging", "filesystem"])
    # Accept either "sandbox" or "daytona" as the sandbox config key
    if "sandbox" not in config_data and "daytona" not in config_data:
        raise ValueError(
            "Missing required sections in agent_config.yaml: sandbox (or daytona)\n"
            "Please add these sections to your agent_config.yaml file."
        )


async def load_core_from_files(
    config_file: Path | None = None,
    env_file: Path | None = None,
    *,
    search_paths: bool = True,
) -> CoreConfig:
    """Load CoreConfig from config files (agent_config.yaml, .env).

    Search order: CWD → git root → ~/.config/langalpha/ → ~/.ptc-agent/

    Args:
        config_file: Optional path to agent_config.yaml file
        env_file: Optional path to .env file
        search_paths: If True, search multiple paths for config files

    Returns:
        Configured CoreConfig instance

    Raises:
        FileNotFoundError: If agent_config.yaml is not found
        ValueError: If required configuration is missing or invalid
        KeyError: If required fields are missing from config files
    """
    await load_dotenv_async(env_file)
    config_file, config_data = await _resolve_config_file(
        config_file,
        search_paths=search_paths,
    )

    _validate_core_sections(config_data)

    sandbox_config = create_sandbox_config(config_data)
    security_config = create_default_security_config()
    mcp_config = create_mcp_config(config_data["mcp"])
    logging_config = create_logging_config(config_data["logging"])

    filesystem_config = create_filesystem_config(config_data["filesystem"])

    core_config = CoreConfig(
        sandbox=sandbox_config,
        security=security_config,
        mcp=mcp_config,
        logging=logging_config,
        filesystem=filesystem_config,
    )
    core_config.config_file_dir = config_file.parent if config_file else None
    return core_config


def load_from_dict(
    config_data: dict[str, Any],
    *,
    autodetect: bool = True,
    in_reach: KindsInReach | None = None,
) -> AgentConfig:
    """Create AgentConfig from a dictionary (e.g., parsed YAML).

    This allows creating config from any dict source, not just files.

    LLM is specified by name in the config and resolved at runtime via
    src/llms/create_llm() using models.json.

    Args:
        config_data: Configuration dictionary (same structure as agent_config.yaml)

    Returns:
        Configured AgentConfig instance

    Raises:
        ValueError: If required configuration is missing or invalid
    """
    _validate_core_sections(config_data)

    # Load LLM configuration - extract name and the Background model
    # llm: null (or omitted) is allowed — users configure models via the UI instead.
    # A dict passed in directly never went through load_yaml_config, which
    # refuses the retired llm.flash spelling for a file.
    refuse_renamed_llm_keys(config_data, "the agent config")
    llm_data = config_data.get("llm")

    llm_config: LLMConfig | None = None
    if isinstance(llm_data, str):
        # Simple string format: "claude-sonnet-4-5"
        llm_config = LLMConfig(name=llm_data)
    elif isinstance(llm_data, dict):
        llm_name = llm_data.get("name", "")
        if not llm_name:
            raise ValueError("llm.name is required in agent_config.yaml when llm is a dict")
        # Blank compaction/fetch stay None so they resolve per turn
        # (LLMConfig.compaction_name / fetch_name), not to this file's models.
        llm_config = LLMConfig(
            name=llm_name,
            background=llm_data.get("background"),
            compaction=llm_data.get("compaction") or None,
            fetch=llm_data.get("fetch") or None,
            fallback=llm_data.get("fallback"),
        )
    elif llm_data is not None:
        raise ValueError(
            "llm section must be null, a string (LLM name), or dict with 'name' key"
        )

    # Load configurations using shared factory functions
    sandbox_config = create_sandbox_config(
        config_data, autodetect=autodetect, in_reach=in_reach
    )
    security_config = create_default_security_config()
    mcp_config = create_mcp_config(config_data["mcp"])
    logging_config = create_logging_config(config_data["logging"])

    filesystem_config = create_filesystem_config(config_data["filesystem"])

    # Configure structlog to respect the log level from config
    configure_structlog(logging_config.level)

    # Load Agent configuration (optional section)
    # Note: YAML sections with only comments parse as None, not {}
    agent_data = config_data.get("agent") or {}
    background_auto_wait = agent_data.get("background_auto_wait", False)

    # Load Subagent configuration (optional section)
    subagents_data = config_data.get("subagents") or {}
    subagents_enabled = subagents_data.get("enabled", ["general-purpose"])
    from harness.agent.subagents.builtins import absent_subagents, builtin_subagents

    subagent_definitions: dict[str, SubagentConfig] = {}
    for name, defn_data in (subagents_data.get("definitions") or {}).items():
        if isinstance(defn_data, dict) and "mode" in defn_data:
            # ``mode`` is retired: ``ptc`` was the default, and ``flash`` only
            # turned every prompt section off, which ``sections:`` says itself.
            # Any other value was refused while the field existed, so it still is.
            defn_data = dict(defn_data)
            mode = defn_data.pop("mode")
            if mode == "flash":
                raise ValueError(
                    f"subagents.definitions.{name}: mode: flash was retired; "
                    "under sections:, set to false each prompt section it "
                    "should leave out"
                )
            if mode != "ptc":
                raise ValueError(
                    f"subagents.definitions.{name}: mode was retired; remove it"
                )
        try:
            # A bare key is an empty patch; any other value that is not a map fails here.
            subagent_definitions[name] = SubagentConfig(**({} if defn_data is None else defn_data))
        except Exception as e:
            raise ValueError(f"Invalid subagent definition '{name}': {e}") from e

    # Validate enabled subagent names exist in builtins or user definitions.
    # The installed parts decide which subagents are built in, so one
    # agent_config.yaml serves a deployment with or without a pack: a name
    # only a pack this deployment does not run defines is left out, and a
    # name nothing defines is a mistake.
    elsewhere = absent_subagents()
    # A definition of such a name patches a subagent that is not here, so it
    # defines nothing (``SubagentRegistry``).
    known_names = set(builtin_subagents()) | (set(subagent_definitions) - elsewhere)
    for name in subagents_enabled:
        if name not in known_names and name not in elsewhere:
            available = ", ".join(sorted(known_names))
            raise ValueError(
                f"Subagent '{name}' in 'enabled' list but not defined. "
                f"Available: [{available}]"
            )
    left_out = [name for name in subagents_enabled if name not in known_names]
    if left_out:
        logger.warning(
            "Left out of subagents.enabled, since only a pack this deployment "
            "does not run defines them: %s",
            ", ".join(left_out),
        )
        subagents_enabled = [n for n in subagents_enabled if n in known_names]

    subagents_config = SubagentsConfig(
        enabled=subagents_enabled,
        definitions=subagent_definitions,
    )

    # Load Skills configuration (optional section)
    skills_data = config_data.get("skills") or {}
    skills_config = SkillsConfig(
        enabled=skills_data.get("enabled", True),
        user_skills_dir=skills_data.get("user_skills_dir", DEFAULT_USER_SKILLS_DIR),
    )

    # Load Compaction configuration (optional section)
    compaction_data = config_data.get("compaction") or {}
    compaction_config = CompactionConfig(**compaction_data) if compaction_data else CompactionConfig()
    prompt_suggestions = PromptSuggestionConfig(**(config_data.get("prompt_suggestions") or {}))

    # Search API provider + default depth level
    search_api = default_search_api(config_data, autodetect=autodetect)
    search_depth = config_data.get("search_depth", "standard")

    # Create config object
    config = AgentConfig(
        llm=llm_config,
        security=security_config,
        logging=logging_config,
        sandbox=sandbox_config,
        mcp=mcp_config,
        filesystem=filesystem_config,
        skills=skills_config,
        subagents=subagents_config,
        compaction=compaction_config,
        prompt_suggestions=prompt_suggestions,
        search_api=search_api,
        search_depth=search_depth,
        background_auto_wait=background_auto_wait,
    )

    return config
