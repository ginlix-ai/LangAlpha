"""Copies of a built client with something about its calls changed, chiefly the
pair a Fast or Flex run has: the client it runs, on a second id, a service tier
or a request field, and the same client at standard speed.

The factory marks such a client (``mark_speed``) and everything else asks here,
so what tells the two apart is written and read in one place.
"""

from __future__ import annotations

from typing import Any

from .env_isolation import isolate_anthropic_clients
from .error_classification import extract_status_code, refuses_speed
from .model_identity import api_model_id

#: The ``metadata`` key a client off standard speed keeps what its standard one
#: differs by.
_STANDARD_KEY = "standard_speed"

#: The ``metadata`` key naming the speed, which is what prices a call whose id
#: is the standard one's.
SPEED_KEY = "speed"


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


def mark_speed(client: Any, speed: str, standard: dict[str, Any]) -> None:
    """Notes on a client just built to run at ``speed`` what its standard one
    differs by: ``model`` on a second id, ``service_tier`` on a tier, and
    ``speed`` (always None) on a request field of its own.

    On a Fast that can be full, the SDK's own retries are turned off: it would
    wait out one with no room several times over before anyone could move the
    call to standard speed. Flex keeps them, since waiting is what it is for.
    Called before the client's SDK clients are built, which keep the retries
    they were built with."""
    hurried = speed == "fast" and "service_tier" not in standard
    if hurried:
        standard = {**standard, "max_retries": client.max_retries}
    client.metadata = {**(client.metadata or {}), _STANDARD_KEY: standard, SPEED_KEY: speed}
    if hurried:
        client.max_retries = 0


def _standard(client: Any) -> dict[str, Any] | None:
    metadata = getattr(client, "metadata", None)
    found = metadata.get(_STANDARD_KEY) if isinstance(metadata, dict) else None
    return found if isinstance(found, dict) else None


def client_speed(client: Any) -> str:
    """The speed ``client`` asks for: ``standard`` for one nothing marked."""
    return client.metadata[SPEED_KEY] if _standard(client) is not None else "standard"


def standard_model_id(client: Any) -> str | None:
    """The id ``client``'s model has at standard speed, whichever it runs: two
    clients of one model at different speeds answer alike."""
    return (_standard(client) or {}).get("model") or api_model_id(client)


def speed_can_run_out(client: Any) -> bool:
    """Whether ``client``'s speed can be full or gone while the standard one
    answers. OpenAI's Fast cannot: a call it has no room for is served, and
    priced, at standard speed."""
    standard = _standard(client)
    return standard is not None and not (
        client_speed(client) == "fast" and "service_tier" in standard
    )


def refuses_its_speed(client: Any, exc: BaseException, status: int | None = None) -> bool:
    """Whether ``exc`` says ``client``'s speed is not to be had at all, by name
    or by a second id the provider no longer knows, so only Standard answers."""
    if status is None:
        status = extract_status_code(exc)
    return refuses_speed(exc, status) or (status == 404 and speed_can_run_out(client))


def at_standard_speed(client: Any) -> Any | None:
    """``client`` at its model's standard speed, priced as that, or None for
    one already running it. The key, the route and the rest of the request are
    the ones it had."""
    standard = _standard(client)
    if standard is None:
        return None
    kept = {
        key: value for key, value in client.metadata.items()
        if key not in (_STANDARD_KEY, SPEED_KEY)
    }
    if "model" in standard:
        return copy_client(
            client, **standard, metadata={**kept, "pricing_model_id": standard["model"]},
        )
    if "speed" in standard:
        body = client.model_kwargs.get("extra_body") or {}
        update = {key: value for key, value in standard.items() if key != "speed"}
        return copy_client(
            client, **update, metadata=kept,
            model_kwargs={
                **client.model_kwargs,
                "extra_body": {key: value for key, value in body.items() if key != "speed"},
            },
        )
    # The tier goes out with each request, so the connections can be shared.
    kept.pop("service_tier", None)
    if standard["service_tier"]:
        kept["service_tier"] = standard["service_tier"]
    return client.model_copy(update={**standard, "metadata": kept})


def without_fast(client: Any) -> Any | None:
    """``client`` for a call that is not the person's own turn (a subagent, a
    title, a page read): off Fast, whose price is that turn's to pay, or None
    where it runs no Fast. Flex stays, or a run chosen for its price would pay
    full price for its helpers."""
    return at_standard_speed(client) if client_speed(client) == "fast" else None
