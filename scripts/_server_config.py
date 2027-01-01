"""The config the server would load, for the scripts that build what it asks for."""

from __future__ import annotations

from pathlib import Path

from harness.config.core import CoreConfig
from harness.config.loaders import load_core_from_files
from harness.config.utils import load_dotenv_async


async def load_server_config(project_root: Path) -> CoreConfig:
    # Named outright: a bare dotenv search starts from the loader's own module,
    # not from this checkout, and so misses the key.
    env_file = project_root / ".env"
    env = env_file if env_file.exists() else None
    await load_dotenv_async(env)
    # The server's parts and host decide which bundles' servers are in the
    # image, and which credential kinds a built-in may name. After the
    # environment, which some of what they import reads as it loads.
    from src.server.agent_runtime import install_agent_runtime

    install_agent_runtime()
    return await load_core_from_files(env_file=env)
