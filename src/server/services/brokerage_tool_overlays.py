"""Curated additions to a vendor's tool descriptions, applied before the model reads them.

A vendor's schema is the contract and ships verbatim; this only fills the
holes that cost the model tool calls in practice. The first case: moomoo's
simulated order tool documents ``order_side`` as "see Side enum" and defines
the enum nowhere the model can reach, so it burned nine calls grepping the
generated docs for it before guessing. Applied once, at composite install, so
the sandbox docs, the generated wrappers and the direct JSON tools all carry
the same words.
"""

from __future__ import annotations

# vendor -> tool -> parameter -> text appended to that parameter's description
PARAM_OVERLAYS: dict[str, dict[str, dict[str, str]]] = {
    "moomoo": {
        "sim_trade_input_order": {
            "order_side": "Side enum: 1=BUY, 2=SELL, 3=SELL_SHORT, 4=BUY_BACK.",
        },
        "sim_trade_modify_order": {
            "order_side": "Side enum: 1=BUY, 2=SELL, 3=SELL_SHORT, 4=BUY_BACK.",
        },
    },
}


def overlay_tool_schemas(vendor: str | None, tools: list[dict]) -> list[dict]:
    """The same list with the curated text folded into parameter descriptions.

    Copies only what it changes; a vendor with no overlay gets its list back
    untouched.
    """
    # Imported here: the capability map reads the table above when it loads.
    from src.server.services.brokerage_capabilities import curated

    return curated(vendor).overlay_tool_schemas(tools)
