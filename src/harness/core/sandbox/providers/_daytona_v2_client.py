"""One connection to Daytona's second platform, and how its errors read.

The provider and every runtime it made share a ``DaytonaV2Connection``: the
SDK client, and the HTTP client that streams a file's signed URL, which the SDK
only offers to read into memory or onto the server's disk.
"""

from __future__ import annotations

import contextvars
import os
from datetime import datetime
from typing import Any

import httpx
import structlog
from daytona import DEFAULT_V2_API_URL, AsyncDaytona, DaytonaConfig
from daytona.v2.errors import (
    ClientTimeoutError,
    ConnectionError as DaytonaConnectionError,
    DaytonaError,
    NotFoundError,
    QueueTimeoutError,
    RequestTimeoutError,
)

from harness.core.sandbox.providers._client_lifetime import close_when_dropped
from harness.core.sandbox.runtime import (
    SandboxFailureKind,
    SandboxGoneError,
    SandboxRateLimitedError,
    SandboxTransientError,
)

logger = structlog.get_logger(__name__)

# One control-plane call; the SDK's waits carry budgets of their own.
CALL_TIMEOUT_S = 60
# How long a streamed download may go without a byte.
_STREAM_IDLE_S = 60

# Refusals that waiting settles: the sandbox is already changing state.
_IN_TRANSITION = frozenset(
    {"SANDBOX_TRANSITION_IN_PROGRESS", "SANDBOX_WAKING"}
)


class DaytonaV2Connection:
    """The clients behind one API key, closed with the last holder.

    Built outside the caller's context: the SDK starts long-lived tasks, and a
    task copies the context it is created in, which would pin the state of the
    turn that built the provider for the connection's whole life.
    """

    def __init__(self, api_key: str) -> None:
        self._root = contextvars.Context().run(
            AsyncDaytona, DaytonaConfig(api_key=api_key, request_timeout=CALL_TIMEOUT_S)
        )
        self._http = httpx.AsyncClient(timeout=httpx.Timeout(_STREAM_IDLE_S))
        self._api_key = api_key
        self._bills: str | None = None
        self._finalizer = close_when_dropped(self, _Closer(self._root, self._http))

    @property
    def api(self) -> Any:
        return self._root.v2

    @property
    def http(self) -> httpx.AsyncClient:
        return self._http

    async def bill(self, sandbox_id: str, since: datetime, until: datetime) -> dict[str, Any]:
        """One sandbox's bill from *since* to *until*, as Daytona gives it.

        The SDK has no call for it. Its address is the API's own to say, so the
        key goes to no host the API does not name.
        """
        if self._bills is None:
            api = os.environ.get("DAYTONA_V2_API_URL", "").rstrip("/") or DEFAULT_V2_API_URL
            self._bills = (await self._get(f"{api}/config")).get("analytics_url")
            if not self._bills:
                raise RuntimeError("this Daytona deployment publishes no bills")
        return await self._get(
            f"{self._bills.rstrip('/')}/usage/spending/sandboxes/{sandbox_id}",
            params={"from": since.isoformat(), "to": until.isoformat()},
            headers={"Authorization": f"Bearer {self._api_key}"},
        )

    async def _get(self, url: str, **options: Any) -> dict[str, Any]:
        response = await self._http.get(url, **options)
        if response.status_code == 429:
            raise SandboxRateLimitedError("Daytona refused the read for its rate limit")
        if response.status_code in (401, 403):
            raise PermissionError("the Daytona API key lacks the read:spending permission")
        response.raise_for_status()
        return response.json()

    async def close(self) -> None:
        self._finalizer.detach()
        try:
            await _Closer(self._root, self._http)()
        except Exception as e:  # noqa: BLE001 - nothing is left to act on it
            logger.debug("Failed to close Daytona client", error=str(e))


class _Closer:
    """Closes both clients, holding neither their connection nor its owner."""

    def __init__(self, root: AsyncDaytona, http: httpx.AsyncClient) -> None:
        self._root, self._http = root, http

    async def __call__(self) -> None:
        try:
            await self._http.aclose()
        finally:
            await self._root.close()


def error_code(exc: BaseException) -> str | None:
    return exc.code if isinstance(exc, DaytonaError) else None


def in_transition(exc: Exception) -> bool:
    """The call was refused because the sandbox is already changing state."""
    return error_code(exc) in _IN_TRANSITION


def is_transient(exc: Exception) -> bool:
    """Whether *exc* may clear on retry, judged by type and code alone.

    ``SANDBOX_NOT_RUNNING`` is transient because the reconnect that follows
    decides whether the sandbox is stopped or gone.
    """
    if isinstance(
        exc,
        (
            SandboxTransientError,
            DaytonaConnectionError,
            ClientTimeoutError,
            RequestTimeoutError,
            QueueTimeoutError,
            ConnectionError,
            TimeoutError,
            httpx.TransportError,
        ),
    ):
        return True
    if not isinstance(exc, DaytonaError):
        return False
    if exc.code == "SANDBOX_NOT_RUNNING" or in_transition(exc):
        return True
    # A plan's own limit is a 429 that no retry clears.
    if exc.code == "LIMIT_EXCEEDED":
        return False
    status = exc.status_code
    return status is not None and (status == 429 or status >= 500)


def classify(exc: Exception) -> SandboxFailureKind:
    """What a failed call means, from the SDK's types and machine codes.

    A missing file and a missing sandbox are both 404s: the sandbox's own
    daemon reports the one, with a code, and the control plane or the proxy
    before the sandbox reports the other. An authentication failure stays
    ``UNKNOWN``: gone authorizes replacing the sandbox, which a bad key must
    never do.
    """
    if isinstance(exc, FileNotFoundError) or error_code(exc) == "FILE_NOT_FOUND":
        return SandboxFailureKind.PATH_ABSENT
    if isinstance(exc, SandboxGoneError):
        return SandboxFailureKind.SANDBOX_GONE
    if (
        isinstance(exc, NotFoundError)
        and exc.code == "NOT_FOUND"
        and exc.source in ("DAYTONA_API", "DAYTONA_PROXY")
    ):
        return SandboxFailureKind.SANDBOX_GONE
    if is_transient(exc):
        return SandboxFailureKind.TRANSIENT
    return SandboxFailureKind.UNKNOWN
