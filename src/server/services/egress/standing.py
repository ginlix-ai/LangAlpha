"""Whether a user's own connection lets one of its tools run right now.

Asked by whoever calls a connector from the host: a turn's direct call, and a
connector's page in the chat. What only a turn knows (the path a tool is bound
to, the approval an order waits for) is the turn's to add.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from src.server.database import mcp_servers
from src.server.database.mcp_oauth import SERVABLE, ConnectionStatus, get_connection
from src.server.services import connector_families
from src.server.services.egress.policy_gate import PolicyGate
from src.server.services.egress.relay_jwt import CALLER_HOST

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Standing:
    """What a call that may run is judged by."""

    #: The connector family's member, or None for a server no family claims.
    vendor: str | None
    granted: Sequence[str]
    row: Mapping[str, Any]
    #: The address the call dials.
    url: str | None


async def connection_standing(
    user_id: str | None, server: str, tool: str, *, workspace_id: str | None
) -> Standing | str:
    """The connection's standing, or why ``tool`` may not run on it."""
    if not user_id:
        return "no user is attached to this turn"
    gate = PolicyGate(
        user_id, via="direct", caller=CALLER_HOST,
        workspace_id=workspace_id,
    )
    # A turn started before the suspension runs on; what it reaches
    # through the account's connections does not.
    if await gate.suspended():
        return (
            "No call was made: this account's access through the user's "
            "organization has ended. Tell the user."
        )
    connection = await get_connection(user_id, server)
    # A revoked record is history, not a claim on the row: the user
    # disconnected, and the row's own headers may authenticate it now.
    if connection is not None and connection.status is ConnectionStatus.REVOKED:
        connection = None
    if connection is not None and connection.status not in SERVABLE:
        return f"{server} needs to be reconnected before it can be used"
    try:
        row = await mcp_servers.get_catalog_server(user_id, server)
    except Exception:
        # Fails closed, because the alternative is judging the call against
        # a row nobody could read: the consent, the binding and the gate all
        # come off this one read.
        logger.warning(
            "[DIRECT_MCP] %r/%r: catalog re-read failed",
            server,
            tool,
            exc_info=True,
        )
        return f"{server} could not be read just now; send this again"
    # The row governs either credential kind: a live token says nothing about
    # a server the user has taken out of delivery. A plugin's disable leaves
    # its rows' own flag alone, and the plugin's is what takes them out of
    # delivery -- the relay reads both the same way.
    if row is None or not row.get("enabled") or row.get("plugin_enabled") is False:
        return f"{server} is switched off or no longer connected"
    # Judged on the address the call dials, as the relay judges it. Consent was
    # given for what the token was issued for, so a connection's own address
    # outranks the row's. A header-authenticated row consented to nothing,
    # which is what denies a curated vendor's whole curation to a row that
    # never went through a consent screen.
    if connection is not None:
        url, granted = connection.server_url, connection.granted_capabilities or ()
    else:
        url, granted = row.get("url"), ()
    vendor = connector_families.member_for_url(url)
    # A host whose pack does not run here: nothing serves it, by either
    # path, so the call is not offered back to the sandbox.
    if connector_families.unserved(url) is not None:
        return f"{server}: {connector_families.UNSERVED_REASON}"
    if refusal := await gate.own_server(url, server=server, tool=tool):
        return refusal
    denied = connector_families.denied_tools(vendor, granted)
    if not connector_families.curated(vendor).permits(tool, denied):
        return f"the connection to {server} does not permit {tool}"
    if refusal := await gate.family_rule(vendor, tool, server=server):
        return refusal
    return Standing(vendor, granted, row, url)
