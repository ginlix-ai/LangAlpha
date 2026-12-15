#!/usr/bin/env python3
"""Goldman Sachs Marquee MCP Server.

Marquee's data catalog, dataset reads, asset ids, GS basket constituents and
the MarketView widget library, from Marquee's REST API (developer.gs.com).

Tools:
- search_datasets: find datasets this app may read
- describe_dataset: a dataset's fields, keys and covered values
- query_dataset: read rows by any key, a range or the latest per key
- resolve_assets: identifiers to Marquee asset ids
- get_basket_constituents: a GS basket's members
- search_research_widgets: the questions Goldman's analysts chart
- list_research_content: Goldman's published content (Content Services, GS Publishing)

The app signs in with OAuth client credentials sent as a Basic header, the
form a platform secret can stand in for. The catalog and each dataset's
entitlement are cached for the process's life, refreshed every few hours.
"""

# NOTE: Tool docstrings are agent prompt surface and follow
# mcp_servers/AGENT_CONTRACT.md: the success and error envelopes, and a
# Returns: section opening with dict:.

from __future__ import annotations

try:
    from _bootstrap import MCPServer  # script launch: this folder is sys.path[0]
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers._bootstrap import MCPServer

import asyncio
import json
import os
import re
import time
from datetime import date
from pathlib import Path
from typing import Any, Optional

import httpx

from mcp_servers._envelope import error_from_upstream, make_error, make_response
from mcp_servers._schemas import (
    BOOL,
    INT,
    NULLABLE_STR,
    OBJECT,
    RECORDS,
    STR,
    STR_LIST,
    described,
    envelope_schema,
    output_model,
)

mcp = MCPServer("GSMarqueeMCP")

SOURCE = "gs-marquee"
API = "https://api.gs.com/v1"
TOKEN_URL = "https://idfs.gs.com/as/token.oauth2"
SCOPES = "read_financial_data read_product_data read_content"
TIMEOUT_S = 60
#: How long the catalog and an entitlement answer are trusted.
CACHE_S = 6 * 3600
#: Rows one read returns at most.
MAX_ROWS = 10_000
#: Best catalog matches a search checks entitlement for; most of the catalog
#: is unreadable to a typical app, so checking every match would be slow.
MAX_CANDIDATES = 40
#: Fields every dataset carries that say nothing about what it measures.
_PLUMBING = {"updateTime", "date", "time", "assetId"}
ID_TYPES = ("bbid", "ticker", "ric", "isin", "cusip", "sedol", "name", "id")
_BASKET_FIELDS = (
    "underlyingAssetId",
    "positionDate",
    "positionType",
    "name",
    "bbid",
    "quantity",
    "assetClassificationsGicsSector",
    "assetClassificationsCountryCode",
)


class MarqueeError(Exception):
    """A refused or failed Marquee request; its text is safe to show."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


_client: httpx.AsyncClient | None = None
_token: tuple[float, str] | None = None
_token_lock = asyncio.Lock()
_catalog: tuple[float, dict[str, dict[str, Any]]] | None = None
_readable: dict[str, tuple[float, bool]] = {}


CREDENTIAL_NAMES = ("GS_MARQUEE_CLIENT_ID", "GS_MARQUEE_CLIENT_SECRET")
#: The computer's vault, where a person keeps their own keys
#: (`harness.core.paths.WorkspaceLayout.VAULT_SECRETS_FILE`). Staged servers
#: sit in `mcp_servers/` under the computer's root, so it is a level up.
VAULT_FILE = (
    Path(__file__).resolve().parent.parent / "_internal" / ".vault_secrets.json"
)


def _from_vault() -> tuple[str, str] | None:
    """The person's own keys from the computer's vault, which the platform
    rewrites in a running computer whenever they change."""
    try:
        secrets = json.loads(VAULT_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(secrets, dict):
        return None
    pair = tuple(str(secrets.get(name) or "").strip() for name in CREDENTIAL_NAMES)
    return pair if all(pair) else None  # type: ignore[return-value]


def _credentials() -> tuple[str, str] | None:
    """The person's own keys from the vault, else the deployment's.

    The person's come first: on a deployment many people share, each reads
    Marquee under their own firm's entitlement, and the deployment's keys
    are only the default for whoever brought none. Read at every sign-in,
    so a key added later is used without a restart.
    """
    own = _from_vault()
    if own is not None:
        return own
    pair = tuple(os.getenv(name, "").strip() for name in CREDENTIAL_NAMES)
    # An unset ${VAR} in mcp.json arrives spelled as itself.
    if all(pair) and not any(v.startswith("${") for v in pair):
        return pair  # type: ignore[return-value]
    return None


def _http() -> httpx.AsyncClient:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(base_url=API, timeout=TIMEOUT_S)
    return _client


async def _bearer(refresh: bool = False) -> str:
    global _token
    async with _token_lock:
        if not refresh and _token is not None and time.monotonic() < _token[0]:
            return _token[1]
        pair = _credentials()
        if pair is None:
            raise MarqueeError(
                503,
                "Marquee is not configured: add GS_MARQUEE_CLIENT_ID and GS_MARQUEE_CLIENT_SECRET to your vault",
            )
        reply = await _http().post(
            TOKEN_URL,
            auth=pair,
            data={"grant_type": "client_credentials", "scope": SCOPES},
        )
        if reply.status_code != 200:
            raise MarqueeError(401, "Marquee refused the app's client credentials")
        body = reply.json()
        # Renew five minutes before Marquee's expiry.
        _token = (
            time.monotonic() + float(body.get("expires_in", 3600)) - 300,
            body["access_token"],
        )
        return _token[1]


def _message(reply: httpx.Response) -> str:
    try:
        payload = reply.json()
        messages = payload.get("messages") or [payload.get("message")]
    except (ValueError, AttributeError):
        messages = []
    said = [m for m in messages if isinstance(m, str) and not m.startswith("Request:")]
    # Goldman's gateway refuses a service the app is not subscribed to before
    # any scope is read, naming the service in a later line.
    if said and said[0].startswith("This router is configured"):
        title = next(
            (m.split(":", 1)[1].strip() for m in said if m.startswith("API Title:")),
            "this service",
        )
        return f"Goldman has not enabled {title} for this app; request it on developer.gs.com"
    return (said[0] if said else reply.reason_phrase or "Marquee request failed")[:300]


async def _call(method: str, path: str, **kwargs: Any) -> dict[str, Any]:
    for attempt in (0, 1):
        token = await _bearer(refresh=attempt == 1)
        try:
            reply = await _http().request(
                method, path, headers={"Authorization": f"Bearer {token}"}, **kwargs
            )
        except httpx.HTTPError as e:
            raise MarqueeError(502, f"Marquee unreachable: {type(e).__name__}") from e
        # An expired token reads as 401: sign in again once.
        if reply.status_code == 401 and attempt == 0:
            continue
        if reply.status_code >= 400:
            raise MarqueeError(reply.status_code, _message(reply))
        return reply.json()
    raise MarqueeError(401, "Marquee refused the app's token")


def _error(e: MarqueeError, **context: Any) -> dict[str, Any]:
    if e.status_code == 503:
        return make_error("client_unavailable", str(e), **context)
    return error_from_upstream(str(e), status=e.status_code, **context)


async def _catalog_entries() -> dict[str, dict[str, Any]]:
    global _catalog
    if _catalog is not None and time.monotonic() - _catalog[0] < CACHE_S:
        return _catalog[1]
    body = await _call("GET", "/data/catalog", params={"limit": 1000})
    entries = {e["id"]: e for e in body.get("results") or [] if e.get("id")}
    _catalog = (time.monotonic(), entries)
    return entries


async def _is_readable(dataset_id: str) -> bool:
    cached = _readable.get(dataset_id)
    if cached is not None and time.monotonic() - cached[0] < CACHE_S:
        return cached[1]
    try:
        await _call(
            "POST", f"/data/{dataset_id}/last/query", json={"where": {}, "limit": 1}
        )
        readable = True
    except MarqueeError as e:
        # Only a refusal says "not yours"; a probe the dataset finds malformed
        # still proves access.
        if e.status_code in (401, 503):
            raise
        readable = e.status_code != 403
    _readable[dataset_id] = (time.monotonic(), readable)
    return readable


def _dimensions(entry: dict[str, Any]) -> list[str]:
    return [
        *(entry.get("symbolDimensions") or []),
        *(entry.get("nonSymbolDimensions") or []),
    ]


def _measures(entry: dict[str, Any]) -> list[str]:
    keys = {*_dimensions(entry), *_PLUMBING, entry.get("timeField")}
    return [name for name in entry.get("fields") or {} if name not in keys]


async def _label_assets(rows: list[dict[str, Any]]) -> None:
    """Put each row's Bloomberg id (and name, where the row has none) beside its assetId."""
    ids = sorted({r["assetId"] for r in rows if isinstance(r.get("assetId"), str)})
    labels: dict[str, tuple[Any, Any]] = {}
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        body = await _call(
            "POST",
            "/assets/data/query",
            json={
                "where": {"id": chunk},
                "fields": ["id", "bbid", "name"],
                "limit": len(chunk),
            },
        )
        for asset in body.get("results") or []:
            labels[asset.get("id")] = (asset.get("bbid"), asset.get("name"))
    for row in rows:
        bbid, name = labels.get(row.get("assetId"), (None, None))
        if bbid and "bbid" not in row:
            row["bbid"] = bbid
        if name and "name" not in row and name != row.get("bbid"):
            row["assetName"] = name


_DATASET_SUMMARY = described(
    RECORDS,
    "One per dataset, best match first: {dataset_id, name, vendor, description, "
    "dimensions, measures, time_field}.",
)

_OUT_SEARCH = output_model(
    "SearchDatasetsOut",
    envelope_schema(
        _DATASET_SUMMARY, echo={"query": described(STR, "The query as given.")}
    ),
)


@mcp.tool()
async def search_datasets(query: str, limit: int = 10) -> _OUT_SEARCH:
    """Find Marquee datasets this app is entitled to read, best match first.

    Args:
        query: Words to match in names and descriptions, e.g. "fx forecast",
            "financial conditions", "swaption vol".
        limit: 1 to 25 (default 10).

    Returns:
        dict: {query, count, data, source}. data: list of {dataset_id, name,
        vendor, description, dimensions, measures, time_field}; dimensions are
        the keys a read filters on (assetId, geographyId, metricName), measures
        the value fields. On error: {error: <code>, detail}.
    """
    words = [w for w in re.split(r"[^a-z0-9]+", query.lower()) if len(w) > 1]
    if not words:
        return make_error("invalid_argument", "query has no words to match")
    limit = max(1, min(limit, 25))
    try:
        entries = await _catalog_entries()
        scored = []
        for entry in entries.values():
            title = f"{entry['id']} {entry.get('name', '')}".lower()
            body = " ".join(
                str(entry.get(k) or "")
                for k in (
                    "description",
                    "shortDescription",
                    "vendor",
                    "dataProduct",
                    "tags",
                )
            ).lower()
            score = sum(3 * (w in title) + (w in body) for w in words)
            if score:
                scored.append((score, entry))
        scored.sort(key=lambda pair: (-pair[0], pair[1]["id"]))
        candidates = [entry for _, entry in scored[:MAX_CANDIDATES]]
        gate = asyncio.Semaphore(8)

        async def probe(dataset_id: str) -> bool:
            async with gate:
                return await _is_readable(dataset_id)

        readable = await asyncio.gather(*(probe(e["id"]) for e in candidates))
    except MarqueeError as e:
        return _error(e, query=query)
    hits = [
        {
            "dataset_id": entry["id"],
            "name": entry.get("name"),
            "vendor": entry.get("vendor"),
            "description": (
                entry.get("shortDescription") or entry.get("description") or ""
            )[:240],
            "dimensions": _dimensions(entry),
            "measures": _measures(entry)[:20],
            "time_field": entry.get("timeField"),
        }
        for entry, ok in zip(candidates, readable)
        if ok
    ][:limit]
    return make_response(hits, source=SOURCE, query=query)


_OUT_DESCRIBE = output_model(
    "DescribeDatasetOut",
    envelope_schema(
        described(RECORDS, "Covered key combinations, assets labelled with bbid."),
        echo={
            "dataset_id": described(STR, "The dataset."),
            "name": described(NULLABLE_STR, "Its catalog name."),
            "description": described(STR, "Its catalog description."),
            "time_field": described(NULLABLE_STR, "The field rows are dated by."),
            "dimensions": described(STR_LIST, "Keys a read filters on."),
            "fields": described(OBJECT, "Each field's {type, description}."),
            "coverage_total": described(INT, "Key combinations the dataset covers."),
            "latest": described(NULLABLE_STR, "Date of the newest row."),
        },
    ),
)


@mcp.tool()
async def describe_dataset(dataset_id: str, coverage_limit: int = 50) -> _OUT_DESCRIBE:
    """A dataset's fields and units, its keys, the values they take, and its latest date.

    Args:
        dataset_id: Marquee dataset id, e.g. "FXFORECASTS".
        coverage_limit: Covered key combinations to list, 0 to 200 (default 50).

    Returns:
        dict: {dataset_id, name, description, time_field, dimensions, fields,
        coverage_total, latest, count, data, source}. fields maps each field to
        {type, description}; data lists covered key combinations, with bbid
        beside each assetId. On error: {error: <code>, detail}; a dataset the
        app may not read is auth_failed.
    """
    coverage_limit = max(0, min(coverage_limit, 200))
    try:
        entry = (await _catalog_entries()).get(dataset_id)
        if entry is None:
            return make_error(
                "not_found",
                f"no dataset {dataset_id!r}; use search_datasets",
                dataset_id=dataset_id,
            )
        if not await _is_readable(dataset_id):
            return make_error(
                "auth_failed",
                f"this app is not entitled to {dataset_id}",
                dataset_id=dataset_id,
            )
        coverage: list[dict[str, Any]] = []
        total = 0
        if coverage_limit:
            body = await _call(
                "GET", f"/data/{dataset_id}/coverage", params={"limit": coverage_limit}
            )
            coverage = body.get("results") or []
            total = int(body.get("totalResults") or len(coverage))
            await _label_assets(coverage)
        latest = None
        try:
            last = await _call(
                "POST", f"/data/{dataset_id}/last/query", json={"where": {}, "limit": 1}
            )
            rows = last.get("data") or []
            latest = rows[0].get(entry.get("timeField") or "date") if rows else None
        except MarqueeError:
            pass  # a set that needs a key to read has no unfiltered latest
    except MarqueeError as e:
        return _error(e, dataset_id=dataset_id)
    fields = {
        name: {
            "type": spec.get("type"),
            "description": (spec.get("description") or "")[:160],
        }
        for name, spec in (entry.get("fields") or {}).items()
        if name != "updateTime"
    }
    return make_response(
        coverage,
        source=SOURCE,
        dataset_id=dataset_id,
        name=entry.get("name"),
        description=(entry.get("description") or "")[:600],
        time_field=entry.get("timeField"),
        dimensions=_dimensions(entry),
        fields=fields,
        coverage_total=total,
        latest=latest,
    )


_OUT_QUERY = output_model(
    "QueryDatasetOut",
    envelope_schema(
        described(
            RECORDS, "Rows ascending by the time field, bbid beside each assetId."
        ),
        echo={
            "dataset_id": described(STR, "The dataset."),
            "truncated": described(BOOL, "Present and true when limit cut the read."),
        },
    ),
)


@mcp.tool()
async def query_dataset(
    dataset_id: str,
    where: dict[str, Any],
    start: Optional[str] = None,
    end: Optional[str] = None,
    fields: Optional[list[str]] = None,
    latest: bool = False,
    limit: int = 5000,
) -> _OUT_QUERY:
    """Read rows from a Marquee dataset, filtered by any of its dimensions.

    Args:
        dataset_id: e.g. "CAI".
        where: Dimension filters, each a value or a list, e.g.
            {"geographyId": ["US", "EAagg"], "metricName": "CAI_HEADLINE"};
            assetId takes ids from resolve_assets.
        start: First date "YYYY-MM-DD" (ISO time for intraday sets).
        end: Last date, inclusive (default today).
        fields: Measures to return (default all).
        latest: Newest row of each key instead of a range; no start needed.
        limit: 1 to 10000 (default 5000).

    Returns:
        dict: {dataset_id, count, data, source, truncated?}. data: records
        ascending (oldest first), bbid beside each assetId. truncated: limit
        cut the read. On error: {error: <code>, detail}.
    """
    limit = max(1, min(limit, MAX_ROWS))
    where = {k: v if isinstance(v, list) else [v] for k, v in (where or {}).items()}
    try:
        entry = (await _catalog_entries()).get(dataset_id)
        if entry is None:
            return make_error(
                "not_found",
                f"no dataset {dataset_id!r}; use search_datasets",
                dataset_id=dataset_id,
            )
        time_field = entry.get("timeField") or "date"
        payload: dict[str, Any] = {"where": where, "limit": limit}
        # Marquee returns the time and key fields on every row and refuses a
        # selection that names one.
        keys = {time_field, *_dimensions(entry), *_PLUMBING}
        measures = [f for f in dict.fromkeys(fields or ()) if f not in keys]
        if measures:
            payload["fields"] = measures
        if latest:
            body = await _call("POST", f"/data/{dataset_id}/last/query", json=payload)
        else:
            if not start:
                return make_error(
                    "invalid_argument",
                    "pass start, or latest=True",
                    dataset_id=dataset_id,
                )
            stop = end or date.today().isoformat()
            if time_field == "date":
                payload.update(startDate=start[:10], endDate=stop[:10])
            else:
                payload.update(startTime=start, endTime=stop)
            body = await _call("POST", f"/data/{dataset_id}/query", json=payload)
        rows = body.get("data") or []
        cut = len(rows) >= limit
        rows.sort(key=lambda r: str(r.get(time_field, "")))
        if latest:
            # Marquee's "last" read returns a trail of recent stamps per key.
            dims = _dimensions(entry)
            rows = sorted(
                {tuple(r.get(d) for d in dims): r for r in rows}.values(),
                key=lambda r: str(r.get(time_field, "")),
            )
        for row in rows:
            row.pop("updateTime", None)
        await _label_assets(rows)
    except MarqueeError as e:
        return _error(e, dataset_id=dataset_id)
    return make_response(rows, source=SOURCE, truncated=cut, dataset_id=dataset_id)


_OUT_RESOLVE = output_model(
    "ResolveAssetsOut",
    envelope_schema(
        described(
            RECORDS, "{query, assetId, name, bbid, ticker, type, assetClass, currency}."
        ),
        echo={"unresolved": described(STR_LIST, "Identifiers no asset matched.")},
    ),
)


@mcp.tool()
async def resolve_assets(identifiers: list[str], id_type: str = "bbid") -> _OUT_RESOLVE:
    """Map identifiers to Marquee asset ids, the assetId FX, rates, commodity
    and basket datasets filter on.

    Args:
        identifiers: Up to 100, e.g. ["EURUSD", "USDJPY", "GC"].
        id_type: bbid|ticker|ric|isin|cusip|sedol|name|id (default bbid).

    Returns:
        dict: {count, data, unresolved, source}. data: list of {query, assetId,
        name, bbid, ticker, type, assetClass, currency}. On error:
        {error: <code>, detail}.
    """
    if id_type not in ID_TYPES:
        return make_error(
            "invalid_argument", f"id_type is one of {', '.join(ID_TYPES)}"
        )
    if not 1 <= len(identifiers) <= 100:
        return make_error("invalid_argument", "pass 1 to 100 identifiers")
    try:
        body = await _call(
            "POST",
            "/assets/data/query",
            json={
                "where": {id_type: identifiers},
                "fields": sorted(
                    {
                        "id",
                        "name",
                        "bbid",
                        "ticker",
                        "type",
                        "assetClass",
                        "currency",
                        id_type,
                    }
                ),
                "limit": len(identifiers) * 5,
            },
        )
    except MarqueeError as e:
        return _error(e)
    rows = [
        {
            "query": a.get(id_type),
            "assetId": a.get("id"),
            "name": a.get("name"),
            "bbid": a.get("bbid"),
            "ticker": a.get("ticker"),
            "type": a.get("type"),
            "assetClass": a.get("assetClass"),
            "currency": a.get("currency"),
        }
        for a in body.get("results") or []
    ]
    found = {r["query"] for r in rows}
    return make_response(
        rows, source=SOURCE, unresolved=[i for i in identifiers if i not in found]
    )


_OUT_BASKET = output_model(
    "GetBasketConstituentsOut",
    envelope_schema(
        described(RECORDS, "{assetId, name, bbid, quantity, sector, country}."),
        echo={
            "basket": described(STR, "The basket as given."),
            "as_of": described(NULLABLE_STR, "Position date."),
        },
    ),
)


@mcp.tool()
async def get_basket_constituents(
    basket: str, as_of: Optional[str] = None
) -> _OUT_BASKET:
    """Members of a GS basket or GS index: thematic, flagship and custom baskets.
    Third-party index members (S&P, MSCI) are not served.

    Args:
        basket: Bloomberg id ("GSXACHSB") or Marquee id ("MA...").
        as_of: Position date "YYYY-MM-DD" (default the latest).

    Returns:
        dict: {basket, as_of, count, data, source}. data: list of {assetId,
        name, bbid, quantity, sector, country}, largest quantity first. On
        error: {error: <code>, detail}.
    """
    try:
        asset_id = basket
        if not basket.startswith("MA"):
            body = await _call(
                "POST",
                "/assets/data/query",
                json={"where": {"bbid": [basket]}, "fields": ["id"], "limit": 1},
            )
            found = body.get("results") or []
            if not found:
                return make_error(
                    "not_found",
                    f"no basket with Bloomberg id {basket!r}",
                    basket=basket,
                )
            asset_id = found[0]["id"]
        params: list[tuple[str, str]] = [("fields", f) for f in _BASKET_FIELDS]
        if as_of:
            path = f"/indices/{asset_id}/positions/data"
            params += [("startDate", as_of), ("endDate", as_of)]
        else:
            path = f"/indices/{asset_id}/positions/last/data"
        body = await _call("GET", path, params=params)
    except MarqueeError as e:
        return _error(e, basket=basket)
    positions = body.get("results") or []
    closes = [p for p in positions if p.get("positionType") == "close"] or positions
    rows = sorted(
        (
            {
                "assetId": p.get("underlyingAssetId"),
                "name": p.get("name"),
                "bbid": p.get("bbid"),
                "quantity": p.get("quantity"),
                "sector": p.get("assetClassificationsGicsSector"),
                "country": p.get("assetClassificationsCountryCode"),
            }
            for p in closes
        ),
        key=lambda r: -(r["quantity"] or 0),
    )
    when = max((p.get("positionDate") or "" for p in closes), default="") or None
    return make_response(rows, source=SOURCE, basket=basket, as_of=when)


_OUT_WIDGETS = output_model(
    "SearchResearchWidgetsOut",
    envelope_schema(
        described(RECORDS, "{widget_id, title, description, datasets, updated}."),
        echo={"query": described(STR, "The query as given.")},
    ),
)


@mcp.tool()
async def search_research_widgets(query: str, limit: int = 10) -> _OUT_WIDGETS:
    """Search the questions Goldman's analysts chart in MarketView, each with
    the Marquee datasets behind it: a lens or a dataset to read, not numbers.

    Args:
        query: Free text, e.g. "gold", "risk appetite".
        limit: 1 to 25 (default 10).

    Returns:
        dict: {query, count, data, source}. data: list of {widget_id, title,
        description, datasets, updated}, best match first; datasets are the
        ids query_dataset reads. On error: {error: <code>, detail}.
    """
    limit = max(1, min(limit, 25))
    try:
        body = await _call(
            "GET",
            "/marketview/widgets",
            params={"limit": limit, "offset": 0, "metadata": "false", "query": query},
        )
    except MarqueeError as e:
        return _error(e, query=query)
    rows = [
        {
            "widget_id": w.get("id"),
            "title": (w.get("title") or "").strip(),
            "description": (w.get("description") or "")[:200],
            "datasets": [
                str(a.get("value", "")).rsplit("/", 1)[-1]
                for a in w.get("dataAttribution") or []
                if a.get("value")
            ],
            "updated": w.get("lastUpdatedTime"),
        }
        for w in body.get("results") or []
    ]
    return make_response(rows, source=SOURCE, query=query)


#: GS Publishing, where Goldman serves Content Services: another host than
#: Marquee's data APIs, on the same OAuth token.
PUBLISHING = "https://api.gspublishing.com/v1/content"

_OUT_CONTENT = output_model(
    "ListResearchContentOut",
    envelope_schema(
        described(
            RECORDS,
            "Content records as GS Publishing sends them; field names are vendor-native.",
        ),
        echo={
            "from_date": described(STR, "First publication date read."),
            "to_date": described(STR, "Last publication date read."),
            "offset": described(INT, "Records skipped before this page."),
        },
    ),
)


@mcp.tool()
async def list_research_content(
    from_date: str,
    to_date: str,
    language: str = "en",
    limit: int = 10,
    offset: int = 0,
) -> _OUT_CONTENT:
    """Goldman's published content from Content Services (GS Publishing) between
    two dates. Needs Goldman to have entitled the app to GS Publishing content.

    Args:
        from_date: First publication date, "YYYY-MM-DD".
        to_date: Last publication date, "YYYY-MM-DD".
        language: Content language (default "en").
        limit: 1 to 50 (default 10).
        offset: Records to skip, for the next page.

    Returns:
        dict: {from_date, to_date, offset, count, data, source}. data: content
        records as GS Publishing sends them (field names vendor-native); print
        one record's keys before relying on a field. On error:
        {error: <code>, detail}; an app not entitled is auth_failed.
    """
    limit = max(1, min(limit, 50))
    offset = max(0, offset)
    params = {
        "fromDate": from_date,
        "toDate": to_date,
        "offset": offset,
        "limit": limit,
        "language": language,
    }
    try:
        body = await _call("GET", PUBLISHING, params=params)
    except MarqueeError as e:
        if e.status_code == 403:
            # GS Publishing answers an app without the entitlement with a bare
            # 403 page, after the token is accepted.
            return make_error(
                "auth_failed",
                "Goldman has not entitled this app to GS Publishing content (Content Services); "
                "the read_content scope alone does not grant it",
            )
        return _error(e)
    records = body
    if isinstance(body, dict):
        records = next(
            (
                body[k]
                for k in ("data", "results", "content", "items")
                if isinstance(body.get(k), list)
            ),
            [body],
        )
    return make_response(
        records if isinstance(records, list) else [records],
        source=SOURCE,
        from_date=from_date,
        to_date=to_date,
        offset=offset,
    )


if __name__ == "__main__":
    mcp.run()
