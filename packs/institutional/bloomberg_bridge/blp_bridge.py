# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "blpapi==3.26.9.1",
#     "mcp==2.0.0",
#     "uvicorn==0.47.0",
# ]
#
# [[tool.uv.index]]
# name = "bloomberg"
# url = "https://blpapi.bloomberg.com/repository/releases/python/simple/"
# explicit = true
#
# [tool.uv.sources]
# blpapi = { index = "bloomberg" }
# ///
"""Bloomberg bridge: the Bloomberg API (blpapi) as a streamable-HTTP MCP server.

Runs where the Bloomberg API answers: on the Windows PC that runs the Terminal
(Desktop API, ``localhost:8194``), or anywhere that reaches a Server API or a
B-PIPE. The app's egress relay dials it as the ``bloomberg`` server of the
``institutional`` pack, sending ``Authorization: Bearer <token>``; nothing
reaches it without that token.

    set BLOOMBERG_BRIDGE_TOKEN=<a long random string>
    uv run blp_bridge.py --host 0.0.0.0 --port 8765

Every tool only reads. Every request counts against the Bloomberg account's
data limits, and what the Terminal's Desktop API returns is licensed to the
Terminal's user: read ``README.md`` beside this file before serving it to
anyone else.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hmac
import logging
import os
import sys
import threading
from collections.abc import Iterable
from typing import Any

import anyio
import blpapi
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations

logger = logging.getLogger("blp_bridge")

SOURCE = "bloomberg"
REFDATA = "//blp/refdata"
INSTRUMENTS = "//blp/instruments"

#: Rows a single reply carries; a read past it keeps the newest and says so.
MAX_ROWS = 10_000
#: How long one request may wait on the Bloomberg API.
REQUEST_TIMEOUT_S = 90
#: Securities and fields one call may name, so a call stays a call.
MAX_SECURITIES = 100
MAX_FIELDS = 50

READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=True)

_PERIODICITY = {"daily": "DAILY", "weekly": "WEEKLY", "monthly": "MONTHLY", "quarterly": "QUARTERLY", "yearly": "YEARLY"}
_YELLOW_KEYS = {
    "equity": "YK_FILTER_EQTY",
    "index": "YK_FILTER_INDX",
    "currency": "YK_FILTER_CURR",
    "commodity": "YK_FILTER_CMDT",
    "govt": "YK_FILTER_GOVT",
    "corp": "YK_FILTER_CORP",
    "mtge": "YK_FILTER_MTGE",
    "muni": "YK_FILTER_MUNI",
    "pfd": "YK_FILTER_PRFD",
}


class BloombergError(Exception):
    """A request the Bloomberg API refused or never answered."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail


def _error(code: str, detail: str, **context: Any) -> dict[str, Any]:
    return {"error": code, "detail": detail, **context}


def _response(data: Any, *, count: int, truncated: bool = False, **echo: Any) -> dict[str, Any]:
    out: dict[str, Any] = {**echo, "count": count, "data": data, "source": SOURCE}
    if truncated:
        out["truncated"] = True
    return out


def _plain(value: Any) -> Any:
    """``toPy`` output made JSON-safe: dates as ISO strings, the rest as is."""
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(v) for v in value]
    if isinstance(value, dt.datetime | dt.date | dt.time):
        return value.isoformat()
    return value


class Bloomberg:
    """One blpapi session, started on first use and restarted after it drops.

    Each request gets its own event queue, so calls run side by side without
    reading one another's replies.
    """

    def __init__(self, host: str, port: int, app_name: str | None) -> None:
        self._host = host
        self._port = port
        self._app_name = app_name
        self._session: blpapi.Session | None = None
        self._opened: set[str] = set()
        self._lock = threading.Lock()

    def _start(self) -> blpapi.Session:
        options = blpapi.SessionOptions()
        options.setServerHost(self._host)
        options.setServerPort(self._port)
        if self._app_name:
            # B-PIPE and Server API deployments that authorize by application.
            options.setSessionIdentityOptions(blpapi.AuthOptions.createWithApp(self._app_name))
        session = blpapi.Session(options)
        if not session.start():
            raise BloombergError(
                "client_unavailable",
                f"could not start a Bloomberg API session at {self._host}:{self._port}; "
                "is the Terminal signed in (or the Server API / B-PIPE reachable)?",
            )
        return session

    def session(self, service: str) -> blpapi.Session:
        with self._lock:
            if self._session is None:
                self._session = self._start()
                self._opened = set()
            if service not in self._opened:
                if not self._session.openService(service):
                    raise BloombergError("client_unavailable", f"could not open {service}")
                self._opened.add(service)
            return self._session

    def reset(self) -> None:
        with self._lock:
            session, self._session = self._session, None
            self._opened = set()
        if session is not None:
            try:
                session.stop()
            except Exception:  # noqa: BLE001 - already broken
                pass

    def request(self, service: str, operation: str, build) -> list[dict[str, Any]]:
        """Send one request and return every reply message as plain data."""
        try:
            session = self.session(service)
            request = session.getService(service).createRequest(operation)
            build(request)
            queue = blpapi.EventQueue()
            session.sendRequest(request, eventQueue=queue)
            messages: list[dict[str, Any]] = []
            deadline = dt.datetime.now() + dt.timedelta(seconds=REQUEST_TIMEOUT_S)
            while True:
                left_ms = int((deadline - dt.datetime.now()).total_seconds() * 1000)
                if left_ms <= 0:
                    raise BloombergError("upstream_error", f"{operation} timed out after {REQUEST_TIMEOUT_S}s")
                event = queue.nextEvent(left_ms)
                kind = event.eventType()
                if kind == blpapi.Event.TIMEOUT:
                    continue
                for message in event:
                    if kind in (blpapi.Event.RESPONSE, blpapi.Event.PARTIAL_RESPONSE):
                        messages.append(message.toPy())
                    elif kind == blpapi.Event.REQUEST_STATUS:
                        raise BloombergError("upstream_error", f"{operation} failed: {message}")
                if kind == blpapi.Event.RESPONSE:
                    return messages
        except BloombergError:
            raise
        except blpapi.Exception as e:
            # An invalid argument (an unknown element, a malformed date) is the
            # caller's; anything else may be a dead session, so start afresh.
            if isinstance(e, blpapi.InvalidArgumentException | blpapi.NotFoundException):
                raise BloombergError("invalid_argument", str(e)) from e
            self.reset()
            raise BloombergError("upstream_error", str(e)) from e


def _get(message: dict[str, Any], name: str) -> Any:
    """Element ``name`` of a reply, whether ``toPy`` put it at the top or
    under the response element (``ReferenceDataResponse`` and so on)."""
    if name in message:
        return message[name]
    if len(message) == 1:
        inner = next(iter(message.values()))
        if isinstance(inner, dict):
            return inner.get(name)
    return None


def _response_error(message: dict[str, Any]) -> BloombergError | None:
    err = _get(message, "responseError")
    if not isinstance(err, dict):
        return None
    category = str(err.get("category", ""))
    code = "auth_failed" if "AUTHORIZ" in category.upper() else "upstream_error"
    return BloombergError(code, str(err.get("message") or category))


def _security_error(entry: dict[str, Any]) -> dict[str, Any] | None:
    err = entry.get("securityError")
    if not err:
        return None
    return {"category": err.get("category"), "message": err.get("message")}


def _field_errors(entry: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"field": item.get("fieldId"), "message": (item.get("errorInfo") or {}).get("message")}
        for item in entry.get("fieldExceptions") or []
    ]


def _append_all(request: Any, name: str, values: Iterable[str]) -> None:
    element = request.getElement(name)
    for value in values:
        element.appendValue(value)


def _apply_overrides(request: Any, overrides: dict[str, str] | None) -> None:
    if not overrides:
        return
    element = request.getElement("overrides")
    for field_id, value in overrides.items():
        item = element.appendElement()
        item.setElement("fieldId", field_id)
        item.setElement("value", str(value))


def _check_lists(securities: list[str], fields: list[str]) -> dict[str, Any] | None:
    if not securities or not fields:
        return _error("invalid_argument", "name at least one security and one field")
    if len(securities) > MAX_SECURITIES:
        return _error("invalid_argument", f"at most {MAX_SECURITIES} securities per call")
    if len(fields) > MAX_FIELDS:
        return _error("invalid_argument", f"at most {MAX_FIELDS} fields per call")
    return None


def _yyyymmdd(value: str, name: str) -> str:
    try:
        return dt.date.fromisoformat(value).strftime("%Y%m%d")
    except ValueError as e:
        raise BloombergError("invalid_argument", f"{name} must be YYYY-MM-DD, got {value!r}") from e


def _utc(value: str, name: str) -> dt.datetime:
    try:
        moment = dt.datetime.fromisoformat(value)
    except ValueError as e:
        raise BloombergError("invalid_argument", f"{name} must be ISO 8601, got {value!r}") from e
    if moment.tzinfo is not None:
        moment = moment.astimezone(dt.UTC).replace(tzinfo=None)
    return moment


def build_server(bloomberg: Bloomberg) -> MCPServer:
    mcp = MCPServer("Bloomberg")

    async def run(fn, *args):
        try:
            return await anyio.to_thread.run_sync(fn, *args)
        except BloombergError as e:
            return _error(e.code, e.detail)

    @mcp.tool(annotations=READ_ONLY)
    async def reference_data(
        securities: list[str], fields: list[str], overrides: dict[str, str] | None = None
    ) -> dict:
        """Current value of Bloomberg fields for securities (BDP).

        Args:
            securities: Bloomberg spellings with yellow key, e.g. "AAPL US Equity", "XAU Curncy". Up to 100.
            fields: Field mnemonics, e.g. "PX_LAST", "BEST_EPS", "CUR_MKT_CAP". Up to 50.
            overrides: Field overrides, e.g. {"BEST_FPERIOD_OVERRIDE": "1BF"}.

        Returns:
            dict: {count, data, source}. data: list of {security, fields: {mnemonic: value},
            field_errors, security_error}, in request order. On error: {error: <code>, detail}.
        """
        if (bad := _check_lists(securities, fields)) is not None:
            return bad

        def call() -> dict:
            def build(request: Any) -> None:
                _append_all(request, "securities", securities)
                _append_all(request, "fields", fields)
                _apply_overrides(request, overrides)

            rows: list[dict[str, Any]] = []
            for message in bloomberg.request(REFDATA, "ReferenceDataRequest", build):
                if (err := _response_error(message)) is not None:
                    raise err
                for entry in _get(message, "securityData") or []:
                    rows.append(
                        {
                            "security": entry.get("security"),
                            "fields": _plain(entry.get("fieldData") or {}),
                            "field_errors": _field_errors(entry),
                            "security_error": _security_error(entry),
                        }
                    )
            return _response(rows, count=len(rows))

        return await run(call)

    @mcp.tool(annotations=READ_ONLY)
    async def historical_data(
        securities: list[str],
        fields: list[str],
        start_date: str,
        end_date: str,
        periodicity: str = "daily",
        overrides: dict[str, str] | None = None,
    ) -> dict:
        """Historical values of Bloomberg fields (BDH), one series per security.

        Args:
            securities: Bloomberg spellings with yellow key, e.g. "SPX Index". Up to 100.
            fields: Field mnemonics, e.g. "PX_LAST", "PX_VOLUME". Up to 50.
            start_date: "YYYY-MM-DD".
            end_date: "YYYY-MM-DD".
            periodicity: daily|weekly|monthly|quarterly|yearly.
            overrides: Field overrides.

        Returns:
            dict: {count, data, source, truncated?}. data: list of {security, rows, field_errors,
            security_error}; rows: list of {date, <mnemonic>: value}, ascending (oldest first).
            count is total rows; a cut read keeps the newest. On error: {error: <code>, detail}.
        """
        if (bad := _check_lists(securities, fields)) is not None:
            return bad
        period = _PERIODICITY.get(periodicity.lower())
        if period is None:
            return _error("invalid_argument", f"periodicity is one of {', '.join(_PERIODICITY)}")

        def call() -> dict:
            start, end = _yyyymmdd(start_date, "start_date"), _yyyymmdd(end_date, "end_date")

            def build(request: Any) -> None:
                _append_all(request, "securities", securities)
                _append_all(request, "fields", fields)
                request.set("startDate", start)
                request.set("endDate", end)
                request.set("periodicitySelection", period)
                _apply_overrides(request, overrides)

            series: list[dict[str, Any]] = []
            for message in bloomberg.request(REFDATA, "HistoricalDataRequest", build):
                if (err := _response_error(message)) is not None:
                    raise err
                entry = _get(message, "securityData") or {}
                series.append(
                    {
                        "security": entry.get("security"),
                        "rows": _plain(entry.get("fieldData") or []),
                        "field_errors": _field_errors(entry),
                        "security_error": _security_error(entry),
                    }
                )
            total = sum(len(s["rows"]) for s in series)
            truncated = total > MAX_ROWS
            if truncated:
                share = max(1, MAX_ROWS // max(1, len(series)))
                for s in series:
                    s["rows"] = s["rows"][-share:]
            return _response(series, count=sum(len(s["rows"]) for s in series), truncated=truncated)

        return await run(call)

    @mcp.tool(annotations=READ_ONLY)
    async def bulk_data(security: str, field: str, overrides: dict[str, str] | None = None) -> dict:
        """A Bloomberg bulk field (BDS): a table such as index members or a dividend history.

        Args:
            security: One Bloomberg spelling, e.g. "SPX Index".
            field: A bulk mnemonic, e.g. "INDX_MEMBERS", "DVD_HIST_ALL", "TOP_20_HOLDERS_PUBLIC_FILINGS".
            overrides: Field overrides.

        Returns:
            dict: {security, field, count, data, source, truncated?}. data: list of the table's rows
            as {column: value} in Bloomberg's order. On error: {error: <code>, detail}.
        """

        def call() -> dict:
            def build(request: Any) -> None:
                _append_all(request, "securities", [security])
                _append_all(request, "fields", [field])
                _apply_overrides(request, overrides)

            rows: list[dict[str, Any]] = []
            for message in bloomberg.request(REFDATA, "ReferenceDataRequest", build):
                if (err := _response_error(message)) is not None:
                    raise err
                for entry in _get(message, "securityData") or []:
                    if (sec_err := _security_error(entry)) is not None:
                        raise BloombergError("not_found", sec_err.get("message") or "unknown security")
                    if errors := _field_errors(entry):
                        raise BloombergError("invalid_argument", errors[0].get("message") or "bad field")
                    rows.extend(_plain((entry.get("fieldData") or {}).get(field) or []))
            truncated = len(rows) > MAX_ROWS
            return _response(
                rows[:MAX_ROWS], count=min(len(rows), MAX_ROWS), truncated=truncated,
                security=security, field=field,
            )

        return await run(call)

    @mcp.tool(annotations=READ_ONLY)
    async def intraday_bars(
        security: str,
        start: str,
        end: str,
        interval_minutes: int = 5,
        event_type: str = "TRADE",
    ) -> dict:
        """Intraday OHLCV bars for one security.

        Args:
            security: One Bloomberg spelling, e.g. "ESH7 Index", "EURUSD Curncy".
            start: ISO 8601 start; naive times are UTC.
            end: ISO 8601 end; naive times are UTC.
            interval_minutes: Bar size, 1 to 1440.
            event_type: TRADE|BID|ASK|BID_BEST|ASK_BEST|BEST_BID|BEST_ASK.

        Returns:
            dict: {security, interval_minutes, timezone, count, data, source, truncated?}.
            data: list of {time, open, high, low, close, volume, numEvents}, ascending; time is
            UTC "YYYY-MM-DDTHH:MM:SS". A cut read keeps the newest. On error: {error: <code>, detail}.
        """
        if not 1 <= interval_minutes <= 1440:
            return _error("invalid_argument", "interval_minutes is 1 to 1440")

        def call() -> dict:
            start_at, end_at = _utc(start, "start"), _utc(end, "end")

            def build(request: Any) -> None:
                request.set("security", security)
                request.set("eventType", event_type.upper())
                request.set("interval", interval_minutes)
                request.set("startDateTime", start_at)
                request.set("endDateTime", end_at)

            bars: list[dict[str, Any]] = []
            for message in bloomberg.request(REFDATA, "IntradayBarRequest", build):
                if (err := _response_error(message)) is not None:
                    raise err
                bar_data = _get(message, "barData") or {}
                bars.extend(_plain(bar_data.get("barTickData") or []))
            truncated = len(bars) > MAX_ROWS
            kept = bars[-MAX_ROWS:]
            return _response(
                kept, count=len(kept), truncated=truncated,
                security=security, interval_minutes=interval_minutes, timezone="UTC",
            )

        return await run(call)

    @mcp.tool(annotations=READ_ONLY)
    async def search_securities(query: str, asset_class: str | None = None, max_results: int = 10) -> dict:
        """Find Bloomberg securities by name or ticker, to get the spelling the other tools take.

        Args:
            query: Free text, e.g. "apple", "gold spot", "10y treasury".
            asset_class: Optional filter: equity|index|currency|commodity|govt|corp|mtge|muni|pfd.
            max_results: 1 to 50.

        Returns:
            dict: {query, count, data, source}. data: list of {security, description}, best match
            first; security is the spelling with yellow key. On error: {error: <code>, detail}.
        """
        if not 1 <= max_results <= 50:
            return _error("invalid_argument", "max_results is 1 to 50")
        yellow_key = None
        if asset_class:
            yellow_key = _YELLOW_KEYS.get(asset_class.lower())
            if yellow_key is None:
                return _error("invalid_argument", f"asset_class is one of {', '.join(_YELLOW_KEYS)}")

        def call() -> dict:
            def build(request: Any) -> None:
                request.set("query", query)
                request.set("maxResults", max_results)
                if yellow_key:
                    request.set("yellowKeyFilter", yellow_key)

            rows: list[dict[str, Any]] = []
            for message in bloomberg.request(INSTRUMENTS, "instrumentListRequest", build):
                for item in _get(message, "results") or []:
                    # The instruments service writes "AAPL US<equity>"; the
                    # other tools take "AAPL US Equity".
                    spelled = str(item.get("security", ""))
                    if "<" in spelled and spelled.endswith(">"):
                        name, key = spelled[:-1].split("<", 1)
                        spelled = f"{name.strip()} {key.strip().capitalize()}"
                    rows.append({"security": spelled, "description": item.get("description")})
            return _response(rows, count=len(rows), query=query)

        return await run(call)

    return mcp


class BearerAuth:
    """Refuse every request without ``Authorization: Bearer <token>``."""

    def __init__(self, app: Any, token: str) -> None:
        self.app = app
        self.expected = f"Bearer {token}".encode()

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            sent = dict(scope.get("headers") or []).get(b"authorization", b"")
            if not hmac.compare_digest(sent, self.expected):
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"text/plain"), (b"www-authenticate", b"Bearer")]})
                await send({"type": "http.response.body", "body": b"unauthorized"})
                return
        await self.app(scope, receive, send)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--host", default="127.0.0.1", help="address to serve on (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--blp-host", default=os.getenv("BLP_HOST", "localhost"),
                        help="Bloomberg API host: localhost for the Terminal, else the Server API or B-PIPE")
    parser.add_argument("--blp-port", type=int, default=int(os.getenv("BLP_PORT", "8194")))
    parser.add_argument("--app-name", default=os.getenv("BLP_APP_NAME"),
                        help="application name, for a B-PIPE or Server API that authorizes by application")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    token = os.getenv("BLOOMBERG_BRIDGE_TOKEN", "")
    if len(token) < 32:
        print("set BLOOMBERG_BRIDGE_TOKEN to a random string of at least 32 characters", file=sys.stderr)
        return 2

    server = build_server(Bloomberg(args.blp_host, args.blp_port, args.app_name))
    # The bearer token is the guard; the Host check would refuse the relay,
    # which dials this machine by its address on the network.
    security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    app = server.streamable_http_app(stateless_http=True, json_response=True,
                                     transport_security=security, host=args.host)
    logger.info("serving Bloomberg (%s:%s) at http://%s:%s/mcp", args.blp_host, args.blp_port, args.host, args.port)
    uvicorn.run(BearerAuth(app, token), host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())
