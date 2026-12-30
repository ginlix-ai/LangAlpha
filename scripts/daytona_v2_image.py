"""Build the image for sandboxes on Daytona's second platform ahead of the first
computer that needs it.

Without this the first computer waits while the image builds (several minutes).
One image serves every resource tier. Its name is the one the create path asks
for, ``<prefix>-<base hash>-t<toolset tag>``, so an image built here is the one
a sandbox starts from. A change to the toolset's table moves only the tag, and
until that image is built here a create takes the newest ready one of the same
base, whose computers install the new tools at their first start. A ready
image, or one already building, is left alone.

    uv run python scripts/daytona_v2_image.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from harness.config.loaders import load_core_from_files  # noqa: E402
from harness.core.sandbox.providers._image_recipe import (  # noqa: E402
    builtin_mcp_packages,
)
from harness.core.sandbox.providers.daytona_v2 import (  # noqa: E402
    IMAGE_IN_PROGRESS,
    IMAGE_READY,
    DaytonaV2Provider,
)


async def main() -> int:
    env_file = PROJECT_ROOT / ".env"
    # The server's parts and host, as the server loads its config with them:
    # they decide which bundles' servers are in the image. The environment
    # first, which some of what they import reads as it loads.
    from harness.config.utils import load_dotenv_async
    from src.server.agent_runtime import install_agent_runtime

    await load_dotenv_async(env_file if env_file.exists() else None)
    install_agent_runtime()
    config = await load_core_from_files(env_file=env_file if env_file.exists() else None)
    settings = config.sandbox.daytona_v2
    try:
        settings.require_api_key()
    except ValueError as e:
        print(e, file=sys.stderr)
        return 2

    provider = DaytonaV2Provider(settings, working_dir=config.filesystem.working_directory)
    try:
        packages = builtin_mcp_packages(config)
        name = provider.image_name(packages)
        status = await provider.image_status(name)
        if status == IMAGE_READY:
            print(f"{name} is ready")
            return 0
        if status in IMAGE_IN_PROGRESS:
            print(f"{name} is already building; rerun once it finishes")
            return 0
        print(f"Building {name}")
        await provider.build_image(packages, on_status=lambda s: print(f"  {s}", flush=True))
        print(f"Built {name}")
        return 0
    except Exception as e:
        print(f"Build failed: {e}", file=sys.stderr)
        return 1
    finally:
        await provider.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
