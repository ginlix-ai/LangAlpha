"""The handles one server process shares.

Each is read when asked rather than bound at import, since the lifespan sets
them after the pack's modules load.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from src.server import runtime as _runtime

if TYPE_CHECKING:
    from src.server.services.llm.service import LLMService


def long_term_store() -> Any | None:
    """The server's LangGraph store, or None where the process runs none."""
    return _runtime.store


def llm_service() -> LLMService | None:
    """The server's one-shot model call, or None where the process runs none.

    Its ``complete`` uses the user's own key, sign-in and model choice before
    the deployment's, which a model built directly would skip.
    """
    return _runtime.llm_service


__all__ = ["llm_service", "long_term_store"]
