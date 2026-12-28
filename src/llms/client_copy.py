"""Copies of a built client with something about its calls changed, chiefly the
pair a fast turn has: the fast client it runs, on a second id or a priority
tier, and the same client at standard speed.

The factory marks a fast client (``mark_fast``) and everything else asks here,
so what tells the two apart is written and read in one place.
"""

from __future__ import annotations

from typing import Any

from .env_isolation import isolate_anthropic_clients
from .model_identity import api_model_id

#: The ``metadata`` key a fast client keeps what its standard one differs by.
_STANDARD_KEY = "standard_speed"


def copy_client(client: Any, **update: Any) -> Any:
    """The ChatAnthropic ``client`` with ``update``, on connections of its own.

    A copy carries the SDK clients its source has built, with the settings they
    were built on, so those are dropped. The ones built in their place read the
    server's environment again, which a client on a user's key must not send.
    """
    copied = client.model_copy(update=update)
    for built in ("_client", "_async_client", "_client_params"):
        copied.__dict__.pop(built, None)
    if (client.metadata or {}).get("billing_type") in ("byok", "oauth"):
        isolate_anthropic_clients(copied)
    return copied


def mark_fast(client: Any, standard: dict[str, Any]) -> None:
    """Notes on a client just built to run fast the fields its standard one
    differs by: ``model`` on a fast id, ``service_tier`` on a priority tier.

    On a fast id the SDK's own retries are turned off: it would wait out one
    with no room several times over before anyone could move the call to
    standard speed. Called before the client's SDK clients are built, which
    keep the retries they were built with."""
    on_fast_id = "model" in standard
    if on_fast_id:
        standard = {**standard, "max_retries": client.max_retries}
    client.metadata = {**(client.metadata or {}), _STANDARD_KEY: standard}
    if on_fast_id:
        client.max_retries = 0


def _standard(client: Any) -> dict[str, Any] | None:
    metadata = getattr(client, "metadata", None)
    found = metadata.get(_STANDARD_KEY) if isinstance(metadata, dict) else None
    return found if isinstance(found, dict) else None


def standard_model_id(client: Any) -> str | None:
    """The id ``client``'s model has at standard speed, whichever it runs: two
    clients of one model at different speeds answer alike."""
    return (_standard(client) or {}).get("model") or api_model_id(client)


def runs_fast_id(client: Any) -> bool:
    """Whether ``client`` calls a second id, which can be full or gone while
    the standard one answers. A priority tier is asked for on the one id."""
    return "model" in (_standard(client) or {})


def at_standard_speed(client: Any) -> Any | None:
    """``client`` at its model's standard speed, priced as that, or None for
    one that is not running fast. The key, the route and the rest of the
    request are the ones the fast client had."""
    standard = _standard(client)
    if standard is None:
        return None
    kept = {key: value for key, value in client.metadata.items() if key != _STANDARD_KEY}
    if "model" in standard:
        return copy_client(
            client, **standard, metadata={**kept, "pricing_model_id": standard["model"]},
        )
    # The tier goes out with each request, so the connections can be shared.
    kept.pop("service_tier", None)
    if standard["service_tier"]:
        kept["service_tier"] = standard["service_tier"]
    return client.model_copy(update={**standard, "metadata": kept})
