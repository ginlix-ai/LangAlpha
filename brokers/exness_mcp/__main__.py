"""``python -m brokers.exness_mcp``: serve on EXNESS_MCP_HOST:EXNESS_MCP_PORT (127.0.0.1:8765).

Settings come from the environment, with a ``.env`` file filling what is unset:
``EXNESS_MCP_ENV_FILE`` names it, else ``.env`` in the working directory.
"""

import os

import uvicorn
from dotenv import load_dotenv


def main() -> None:
    load_dotenv(os.getenv("EXNESS_MCP_ENV_FILE") or ".env", override=False)
    from brokers.exness_mcp.server import build_app

    uvicorn.run(
        build_app(),
        host=os.getenv("EXNESS_MCP_HOST", "127.0.0.1"),
        port=int(os.getenv("EXNESS_MCP_PORT", "8765")),
        proxy_headers=True,
        forwarded_allow_ips="127.0.0.1",
    )


if __name__ == "__main__":
    main()
