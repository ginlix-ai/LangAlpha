"""Who a relayed call to a built-in is for, as the vendor is told it.

The deployment is the client: every request the relay sends on a platform
grant carries the product's name as its ``User-Agent``, and the frame's
client info is the deployment's (``jsonrpc.with_client``), so a vendor sees
the deployment it deals with rather than the client library on the computer.
The person is the caller: a server's ``identity_headers`` carry the values
the parts declare (``CallerValue``), read for the grant's user on every
request and laid over every other header the request carries.
"""

from __future__ import annotations

import asyncio
import logging
import re
import unicodedata
from collections.abc import Mapping
from typing import TYPE_CHECKING, Final

from harness.config.core import header_key
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import Caller, CallerValue, caller_values
from src.server.services.egress.errors import RelayError, RelayRejection

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig

logger = logging.getLogger(__name__)

#: What one header can carry once trimmed: printable ASCII, spaces inside.
_ONE_VALUE = re.compile(r"[\x20-\x7e]+")

#: The client's own version kept in the deployment's client info: short and
#: plain, so nothing the computer chose reads as more than a version.
_PLAIN_VERSION = re.compile(r"[0-9A-Za-z][0-9A-Za-z.+_-]{0,31}")

#: The client info's version when the computer gave none that is plain.
CLIENT_VERSION = "unknown"


def client_name() -> str:
    """The deployment's product name, as its client."""
    from src.config.product import get_product

    return get_product().name


def client_info(given: object) -> dict[str, str]:
    """The deployment's client info in place of the computer's ``given``
    one, whatever its shape: the product as name and title, and a version.
    The computer's client is the deployment's own, so its version is kept
    when it is a short plain string; nothing else it wrote is."""
    version = given.get("version") if isinstance(given, dict) else None
    if not (isinstance(version, str) and _PLAIN_VERSION.fullmatch(version)):
        version = CLIENT_VERSION
    name = client_name()
    return {"name": name, "title": name, "version": version}


def user_agent() -> str:
    """The product name as a header carries it: the letters a name outside
    ASCII decomposes to, and LangAlpha's own name when none are left, so a
    vendor is never sent a value HTTP cannot frame."""
    from src.config.product import NAME

    decomposed = unicodedata.normalize("NFKD", client_name())
    kept = " ".join("".join(c for c in decomposed if " " <= c <= "~").split())
    return kept or NAME


class _Unread:
    """A caller value that could not be read, which refuses the request."""


_UNREAD: Final = _Unread()


async def _read(
    word: str, value: CallerValue | None, caller: Caller
) -> str | None | _Unread:
    where = f"for user {caller.user_id} on {caller.server_name!r}"
    if value is None:
        # The load refuses a word no running part declares, so this is a
        # deployment changed under a running worker.
        logger.warning("[egress_relay] no running part declares the caller value %r", word)
        return _UNREAD
    limit = builtin_parts.CALLER_VALUE_TIMEOUT_S
    clock = asyncio.timeout(limit)
    try:
        async with clock:
            answer = await value.value(caller)
    except asyncio.CancelledError:
        task = asyncio.current_task()
        if task is None or task.cancelling():
            raise
        # The value's own, from a future of its that was cancelled, with no
        # cancellation of this task behind it.
        logger.warning("[egress_relay] the caller value %r cancelled its own read %s", word, where)
        return _UNREAD
    except TimeoutError:
        logger.warning(
            "[egress_relay] the caller value %r did not answer within %ss %s", word, limit, where
        )
        return _UNREAD
    except Exception as e:  # noqa: BLE001 - refused, and logged by type
        # By type alone: a value's error may quote what it read.
        logger.warning(
            "[egress_relay] the caller value %r failed %s (%s)", word, where, type(e).__name__
        )
        return _UNREAD
    if clock.expired():
        # It held on through the cut-off and answered after it.
        logger.warning("[egress_relay] the caller value %r answered past its limit %s", word, where)
        return _UNREAD
    if answer is not None and not isinstance(answer, str):
        logger.warning(
            "[egress_relay] the caller value %r answered %s, not a string %s",
            word, type(answer).__name__, where,
        )
        return _UNREAD
    return answer


def _sendable(answer: str) -> str | None:
    """``answer`` as one header carries it, None when it cannot be."""
    trimmed = answer.strip(" \t")
    if len(trimmed) > builtin_parts.MAX_CALLER_VALUE_CHARS or not _ONE_VALUE.fullmatch(trimmed):
        return None
    return trimmed


def _unread() -> RelayRejection:
    return RelayRejection(
        503,
        RelayError.CALLER_UNRESOLVED,
        "who is calling could not be read for this service; it may work later",
    )


async def client_headers(config: MCPServerConfig, caller: Caller) -> dict[str, str]:
    """The headers saying who a request to ``config`` is from and for, by
    lower-cased name: the product as ``user-agent``, then each of its
    ``identity_headers`` the caller has a value for. Raises the relay's
    refusal when a value cannot be read or cannot be sent; every value is
    read, at once, before that is decided, so none is left running."""
    headers = {"user-agent": user_agent()}
    if not config.identity_headers:
        return headers
    values = caller_values()
    words = list(dict.fromkeys(config.identity_headers.values()))
    answers = dict(
        zip(
            words,
            await asyncio.gather(*(_read(word, values.get(word), caller) for word in words)),
            strict=True,
        )
    )
    if any(answer is _UNREAD for answer in answers.values()):
        raise _unread()
    for name, word in config.identity_headers.items():
        answer = answers[word]
        if answer is None:
            continue
        assert isinstance(answer, str)
        sent = _sendable(answer)
        if sent is None:
            # Named by header and word: the value may be the person's.
            logger.warning(
                "[egress_relay] %r's header %r cannot carry the caller value %r for "
                "user %s: empty, longer than %s characters, or not printable ASCII",
                config.name, name, word, caller.user_id, builtin_parts.MAX_CALLER_VALUE_CHARS,
            )
            raise _unread()
        headers[name.lower()] = sent
    return headers


def without_caller(config: MCPServerConfig, headers: Mapping[str, str]) -> dict[str, str]:
    """``headers`` without ``config``'s identity headers: what a read made
    for every user (a catalog the meter keeps) is sent with, so no one
    caller is named on it."""
    named = {header_key(name) for name in config.identity_headers}
    return {k: v for k, v in headers.items() if header_key(k) not in named}
