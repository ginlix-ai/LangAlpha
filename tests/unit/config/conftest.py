"""Config tests run against no bundled plugins unless they ask for some.

``create_mcp_config`` composes the shipped MCP servers out of ``plugins/``
before it reads a line of YAML, so a test about the YAML half would otherwise
assert against whatever the repo happens to ship that week — and, worse, an
assertion on ``servers[0]`` would pass by landing on a bundled server instead
of the one the test declared. A test that wants the composition points
``BUNDLES_DIR`` somewhere itself; its own monkeypatch runs after this one.
The packs' own bundle folders are left out too, whatever roots the session
searches.
"""

import json

import pytest

from harness.config import plugins


@pytest.fixture(autouse=True)
def _no_bundled_plugins(monkeypatch, tmp_path):
    monkeypatch.setattr(plugins, "BUNDLES_DIR", tmp_path / "no-bundles")
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [plugins.BUNDLES_DIR])


@pytest.fixture
def bundled(monkeypatch, tmp_path):
    """Ships one http server in a bundle of its own, with ``meta`` beside it. It
    carries a credential of the deployment's unless ``headers`` says otherwise."""
    root = tmp_path / "bundles"
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])

    def ship(server: str, meta: dict, headers: dict | None = None) -> None:
        if headers is None:
            headers = {"Authorization": f"Bearer ${{{server.upper()}_KEY}}"}
        (root / "data").mkdir(parents=True)
        (root / "data" / "plugin.json").write_text(
            json.dumps(
                {
                    "name": "data",
                    "extensions": {"ai.langalpha": {"servers": {server: meta}}},
                }
            )
        )
        (root / "data" / "mcp.json").write_text(
            json.dumps(
                {
                    "mcpServers": {
                        server: {
                            "type": "streamable-http",
                            "url": f"https://{server}.example.com/mcp",
                            "headers": headers,
                        }
                    }
                }
            )
        )

    return ship
