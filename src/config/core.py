"""
Unified configuration loader for both infrastructure and agent configs.

This module re-exports config file utilities from harness.config.file_utils
and adds server-specific infrastructure config loading.

Config Files:
- config.yaml: Infrastructure settings (server, Redis, background tasks, logging, CORS)
- agent_config.yaml: Agent capabilities (LLM, MCP, tools, crawler, web_fetch, security)
"""

import logging
from functools import lru_cache

from src.config.models import InfrastructureConfig

# load_agent_config and load_yaml_config are re-exported for the rest of src.config.
from harness.config.file_utils import (  # noqa: F401
    clear_config_cache as _clear_file_cache,
    find_config_file,
    load_agent_config,
    load_yaml_config,
)

logger = logging.getLogger(__name__)


# =============================================================================
# Infrastructure Config Loading
# =============================================================================

# Config filenames
INFRASTRUCTURE_CONFIG_FILE = "config.yaml"


@lru_cache(maxsize=1)
def get_infrastructure_config() -> InfrastructureConfig:
    """The validated config.yaml, read once per process."""
    path = find_config_file(INFRASTRUCTURE_CONFIG_FILE)
    if path is None:
        logger.warning("No infrastructure config file found, using defaults")
        return InfrastructureConfig()

    config_dict = load_yaml_config(str(path))
    return InfrastructureConfig(**config_dict)


def clear_config_cache() -> None:
    """Clear all configuration caches (YAML file cache + infrastructure LRU cache)."""
    _clear_file_cache()
    get_infrastructure_config.cache_clear()
    logger.debug("All configuration caches cleared")
