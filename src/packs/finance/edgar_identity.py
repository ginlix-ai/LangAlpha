"""The EDGAR identity a computer's processes send."""

from __future__ import annotations

import logging
import os

from src.data_client.edgar_access import usable_edgar_identity

logger = logging.getLogger(__name__)


def sandbox_edgar_identity() -> str | None:
    """The name and email every EDGAR client on a computer (the fundamentals
    server, edgartools in agent code, a fetch from the shell) sends as its
    User-Agent, under any fundamentals transport.

    EDGAR_SANDBOX_IDENTITY when set, so what the agent fetches is never sent
    under the contact the deployment's own requests use; otherwise
    EDGAR_IDENTITY. None when the chosen one is a placeholder or otherwise
    unusable: a set EDGAR_SANDBOX_IDENTITY is never replaced by
    EDGAR_IDENTITY.
    """
    name = (
        "EDGAR_SANDBOX_IDENTITY"
        if (os.environ.get("EDGAR_SANDBOX_IDENTITY") or "").strip()
        else "EDGAR_IDENTITY"
    )
    identity = usable_edgar_identity(os.environ.get(name))
    if identity is None and name == "EDGAR_SANDBOX_IDENTITY":
        logger.warning(
            "EDGAR_SANDBOX_IDENTITY is not a usable name and email, so "
            "sandboxes get no EDGAR identity"
        )
    return identity
