"""What the institutional pack adds: its agent part, which ships two bundles,
and the credentials the relay sends its remote servers (the Bloomberg
bridge, J.P. Morgan DataQuery)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from src.packs import Pack, ServerPart
from src.packs.institutional.agent import AGENT

if TYPE_CHECKING:
    from src.server.pack_api.relay import CredentialKind


def _credential_kinds() -> Mapping[str, CredentialKind]:
    from src.packs.institutional.credential import BLOOMBERG_BRIDGE, JPM_DATAQUERY

    return {"bloomberg_bridge": BLOOMBERG_BRIDGE, "jpm_dataquery": JPM_DATAQUERY}


PACK = Pack(
    name="institutional",
    agent=AGENT,
    server=ServerPart(credential_kinds=_credential_kinds),
)
