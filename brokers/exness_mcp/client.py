"""A small async client for the Exness Trader REST API.

Every request is signed (``signing.py``). The account's Access Point is looked
up once on the Gateway the user copied from Key Management and cached, since
discovery is rate limited. A mutating request carries an idempotency key, and a
request that failed in transit is sent again under the same key: Exness answers
a repeat with the original ``operation_id`` and does not execute it twice, which
is the only safe way to retry an order.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from brokers.exness_mcp.signing import load_signing_key, signed_headers

USER_AGENT = "langalpha-exness-mcp/1.0"
#: Discovery is rate limited and an account's Access Point rarely moves.
ACCESS_POINT_TTL_S = 3600
_TRANSIT_RETRIES = 2


class ExnessError(Exception):
    """A refusal from Exness, with its public error code and name."""

    def __init__(
        self,
        status: int,
        code: int | None,
        name: str | None,
        description: str | None = None,
        retry_after: float | None = None,
    ):
        self.status = status
        self.code = code
        self.name = name or f"HTTP_{status}"
        self.description = description
        self.retry_after = retry_after
        super().__init__(f"{self.name} ({status}){': ' + description if description else ''}")


class ExnessUnreachable(Exception):
    """No answer from Exness after retries: a mutating request may or may not have run."""


@dataclass(frozen=True)
class Credentials:
    api_key: str
    private_key: str
    account_id: str
    gateway: str


#: Where a person creates the key the connect page asks for.
API_MANAGEMENT_URL = "https://my.exness.com/pa/settings/api-management"

#: The key the operator may set in the server's environment instead of having it
#: pasted: the same four values the connect page takes.
ENV_FIELDS = {
    "account_id": "EXNESS_ACCOUNT_ID",
    "api_key": "EXNESS_API_KEY",
    "private_key": "EXNESS_PRIVATE_KEY",
    "gateway": "EXNESS_GATEWAY",
}
#: Required before the connect page offers the environment's key: the page is
#: public and registration is open, so without it anyone reaching the page
#: could connect to the operator's account.
ENV_PASSWORD = "EXNESS_MCP_CONNECT_PASSWORD"


def env_credentials() -> Credentials | None:
    """The key set in the environment, or None unless all four values are."""
    values = {field: os.getenv(name, "").strip() for field, name in ENV_FIELDS.items()}
    if not all(values.values()):
        return None
    # A PEM key in a one-line .env value carries its line breaks as ``\n``.
    values["private_key"] = values["private_key"].replace("\\n", "\n")
    values["gateway"] = values["gateway"].rstrip("/")
    return Credentials(**values)


def env_password() -> str | None:
    return os.getenv(ENV_PASSWORD, "").strip() or None


def insecure_hosts_allowed() -> bool:
    """Plain http to loopback, for the fake gateway the tests and a local trial run use."""
    return os.getenv("EXNESS_MCP_ALLOW_INSECURE_GATEWAY", "").strip() == "1"


def check_base_url(url: str, what: str) -> str:
    """A base URL Exness could serve: https, or loopback http when allowed."""
    parts = urlsplit((url or "").strip())
    if parts.scheme == "https" and parts.hostname:
        return url.strip().rstrip("/")
    if (
        parts.scheme == "http"
        and parts.hostname in ("127.0.0.1", "localhost", "::1")
        and insecure_hosts_allowed()
    ):
        return url.strip().rstrip("/")
    raise ValueError(f"the {what} must be an https:// address")


_ACCESS_POINTS: dict[tuple[str, str, str], tuple[str, float]] = {}


def query_string(params: dict[str, Any] | None) -> str:
    """The query exactly as signed and sent: insertion order, every value encoded."""
    pairs = [
        f"{quote(str(k), safe='')}={quote(str(v), safe='')}"
        for k, v in (params or {}).items()
        if v is not None
    ]
    return ("?" + "&".join(pairs)) if pairs else ""


class ExnessClient:
    """One trading account, signed with its key."""

    def __init__(self, creds: Credentials, http: httpx.AsyncClient):
        self.creds = creds
        self.account_id = creds.account_id
        self._http = http
        self._key = load_signing_key(creds.private_key)
        self._gateway = check_base_url(creds.gateway, "Gateway address")

    # --- transport ---------------------------------------------------------

    async def _send(
        self,
        method: str,
        base: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        idempotency_key: str = "",
    ) -> Any:
        url = base + path + query_string(query)
        split = urlsplit(url)
        signed_path = split.path + (f"?{split.query}" if split.query else "")
        raw = (
            json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
            if body is not None
            else b""
        )
        attempts = 1 + (_TRANSIT_RETRIES if idempotency_key else 0)
        last: Exception | None = None
        for attempt in range(attempts):
            headers = signed_headers(
                api_key=self.creds.api_key,
                key=self._key,
                method=method,
                path_with_query=signed_path,
                body=raw,
                idempotency_key=idempotency_key,
            )
            headers["User-Agent"] = USER_AGENT
            if body is not None:
                headers["Content-Type"] = "application/json"
            try:
                resp = await self._http.request(
                    method, url, headers=headers, content=raw or None
                )
            except httpx.TransportError as exc:
                last = exc
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue
                raise ExnessUnreachable(type(exc).__name__) from exc
            return _decode(resp)
        raise ExnessUnreachable(type(last).__name__ if last else "no answer")

    async def access_point(self) -> str:
        cache_key = (self._gateway, self.account_id, self.creds.api_key)
        hit = _ACCESS_POINTS.get(cache_key)
        if hit and hit[1] > time.monotonic():
            return hit[0]
        data = await self._send(
            "GET",
            self._gateway,
            "/v1/trading/access-point",
            query={"account_id": self.account_id},
        )
        point = check_base_url(str((data or {}).get("access_point") or ""), "Access Point")
        _ACCESS_POINTS[cache_key] = (point, time.monotonic() + ACCESS_POINT_TTL_S)
        return point

    async def _account(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        idempotency_key: str = "",
    ) -> Any:
        base = await self.access_point()
        return await self._send(
            method,
            base,
            path.format(account=quote(self.account_id, safe="")),
            query=query,
            body=body,
            idempotency_key=idempotency_key,
        )

    # --- reads -------------------------------------------------------------

    async def account_details(self) -> dict[str, Any]:
        return await self._account("GET", "/v1/configuration/accounts/{account}/account")

    async def snapshot(self) -> dict[str, Any]:
        return await self._account("GET", "/v1/trading/accounts/{account}/snapshot")

    async def instruments(self) -> dict[str, Any]:
        return await self._account("GET", "/v1/configuration/accounts/{account}/instruments")

    async def instrument_conditions(self, instrument: str) -> dict[str, Any]:
        return await self._account(
            "GET",
            "/v1/configuration/accounts/{account}/instruments/"
            + quote(instrument, safe="")
            + "/conditions",
        )

    async def limits(self) -> dict[str, Any]:
        return await self._account("GET", "/v1/configuration/accounts/{account}/limits")

    async def candles(self, **query: Any) -> dict[str, Any]:
        return await self._account(
            "GET", "/v1/market-data/accounts/{account}/candles", query=query
        )

    async def operation(self, operation_id: str) -> dict[str, Any]:
        return await self._account(
            "GET",
            "/v1/trading/accounts/{account}/operations/" + quote(operation_id, safe=""),
        )

    async def orders_history(self, **query: Any) -> dict[str, Any]:
        return await self._account(
            "GET", "/v1/history/accounts/{account}/orders", query=query
        )

    async def deals_history(self, **query: Any) -> dict[str, Any]:
        return await self._account(
            "GET", "/v1/history/accounts/{account}/deals", query=query
        )

    # --- mutations: each answers an ACK with the operation to follow ----------

    async def open_position(self, body: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._account(
            "POST", "/v1/trading/accounts/{account}/positions", body=body, idempotency_key=key
        )

    async def place_pending_order(self, body: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._account(
            "POST", "/v1/trading/accounts/{account}/orders", body=body, idempotency_key=key
        )

    async def modify_order(self, order_id: str, body: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._account(
            "PATCH",
            "/v1/trading/accounts/{account}/orders/" + quote(order_id, safe=""),
            body=body,
            idempotency_key=key,
        )

    async def cancel_order(self, order_id: str, key: str) -> dict[str, Any]:
        return await self._account(
            "DELETE",
            "/v1/trading/accounts/{account}/orders/" + quote(order_id, safe=""),
            idempotency_key=key,
        )

    async def close_position(
        self, position_id: str, key: str, *, volume: str | None = None
    ) -> dict[str, Any]:
        return await self._account(
            "DELETE",
            "/v1/trading/accounts/{account}/positions/" + quote(position_id, safe=""),
            query={"volume": volume},
            idempotency_key=key,
        )


def _decode(resp: httpx.Response) -> Any:
    try:
        data = resp.json() if resp.content else {}
    except ValueError:
        data = None
    if resp.is_success:
        return data if data is not None else {}
    retry_after: float | None = None
    header = resp.headers.get("retry-after")
    if header:
        try:
            retry_after = float(header)
        except ValueError:
            retry_after = None
    if isinstance(data, dict):
        code = data.get("code")
        raise ExnessError(
            resp.status_code,
            code if isinstance(code, int) else None,
            data.get("error_message") or data.get("error"),
            data.get("description") or data.get("message"),
            retry_after if retry_after is not None else data.get("retry_after"),
        )
    # A refusal that is not Exness's JSON comes from an edge in front of it.
    snippet = (resp.text or "").strip().replace("\n", " ")[:160]
    raise ExnessError(resp.status_code, None, None, snippet or None, retry_after)
