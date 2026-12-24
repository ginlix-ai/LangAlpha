"""The RFC 8707 ``resource`` a connection's token requests name.

One function for the authorize request, the code exchange and every refresh,
so all three name the same resource: an authorization server may bind the
grant to the first and refuse, or quietly re-scope, a refresh that names
another.
"""

from __future__ import annotations

from typing import Any

from mcp.shared.auth import ProtectedResourceMetadata
from mcp.shared.auth_utils import check_resource_allowed, resource_url_from_server_url


def resource_indicator(
    server_url: str,
    resource_metadata: ProtectedResourceMetadata | dict[str, Any] | None,
) -> str:
    """The server's canonical URL, or its protected-resource metadata's
    ``resource`` where that is a parent of it.

    The rule the SDK's ``OAuthContext.get_resource_url`` applies, computed from
    what the connection row keeps (its address and the metadata document), so
    a refresh rebuilds exactly the value its connect sent.
    """
    resource = resource_url_from_server_url(server_url)
    if isinstance(resource_metadata, ProtectedResourceMetadata):
        declared: Any = resource_metadata.resource
    else:
        declared = (resource_metadata or {}).get("resource")
    if declared and check_resource_allowed(
        requested_resource=resource, configured_resource=str(declared)
    ):
        return str(declared)
    return resource
