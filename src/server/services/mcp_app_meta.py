"""What the MCP Apps spec has a server and its host tell each other: that this
host shows pages, which page a tool's result is drawn in, which tools the page
may call, and the call the page is drawn from. Which tools are left out of the agent's is the harness's half
(``harness.core.mcp_sanitize.app_only``).
"""

from __future__ import annotations

import json
from hashlib import sha256
from typing import Any
from uuid import uuid4

from src.server.services.mcp_config import canonical_server_url

#: The one kind of page an MCP App may be.
APP_MIME = "text/html;profile=mcp-app"
#: The artifact ``type`` of a result the chat shows in the server's own page.
APP_ARTIFACT = "mcp_app"


def apps_extension() -> Any:
    """What a client declares so a server offers the tools that have a page:
    the spec lets one leave them out for a client that cannot show it."""
    from mcp.client.extension import advertise

    return advertise("io.modelcontextprotocol/ui", {"mimeTypes": [APP_MIME]})


def app_visible(meta: object) -> bool:
    """Whether the server's own page may call a tool; one that says nothing may be."""
    ui = meta.get("ui") if isinstance(meta, dict) else None
    visibility = ui.get("visibility") if isinstance(ui, dict) else None
    return not isinstance(visibility, list) or "app" in visibility


def app_uri(meta: object) -> str | None:
    """The page (``ui://…``) a tool's result is shown in, or None."""
    if not isinstance(meta, dict):
        return None
    ui = meta.get("ui")
    uri = ui.get("resourceUri") if isinstance(ui, dict) else None
    # The flat key is the spelling the spec replaced; servers send either,
    # and some keep it beside a ``ui`` that says only who may call the tool.
    uri = uri or meta.get("ui/resourceUri")
    return uri if isinstance(uri, str) and uri.startswith("ui://") else None


# The most one call keeps for its page. It stays in the thread for good and is
# sent whole each time the chat is opened, however little of the result the
# model was given. A widget's inline data has the same bound.
MAX_CALL_BYTES = 500 * 1024


def connector_key(url: str | None) -> str:
    """Which server a recorded call went to, whatever its row is called since.

    A name is the user's to give to another server, whose page would then be
    handed this one's call. A digest, since an address can carry a secret.
    """
    return sha256(canonical_server_url(url).encode()).hexdigest()[:16]


def app_call(
    uri: str, connector: str, arguments: dict[str, Any], result: Any
) -> dict[str, Any] | None:
    """The artifact of a call shown in its server's page: the call as the
    server had it, so the page draws what the server drew it for.

    ``id`` is this showing's own, which what the user does in it is kept
    under; a provider can reuse a call's id. ``structuredContent`` is left
    out, since the artifact carries it already as ``structured_content``.
    None past ``MAX_CALL_BYTES``: the call then shows as its row, without the
    page.
    """
    content = [b.model_dump(mode="json", by_alias=True, exclude_none=True) for b in result.content]
    call = {
        "arguments": arguments,
        "result": {"content": content, **({"_meta": result.meta} if result.meta else {})},
    }
    if len(json.dumps(call, ensure_ascii=False, default=str).encode("utf-8", "replace")) > MAX_CALL_BYTES:
        return None
    return {
        "type": APP_ARTIFACT,
        "app": {"id": uuid4().hex, "uri": uri, "connector": connector, **call},
    }
