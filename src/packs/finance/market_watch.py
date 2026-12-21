"""Market watch middleware: live-price stamps for watched tickers, kept as history.

Each stamp is a durable ``market_watch`` row, written before the model call it
is sent with (``abefore_model``) and kept where it was written, like every
other row, until a summary takes it. The model's own reasoning, answers and
tool calls quote the prices it read, so a stamp taken out of what it later
reads would leave it holding numbers it can no longer see the source of; and
a model that binds its reasoning to the prefix (Claude, GPT-6.2 on) would lose
the reasoning after any stamp taken out. So a stamp is written only when it
says something the model cannot already read: a turn's first call, a price
fetched after the refresh window, a changed watch list, or a summary that took
the last one. Inside the window, with the last stamp in view, nothing is
written, and the newest stamp stays the last price in front of the model. A
skip-when-already-quoted guard keeps the fetch off the call after a quote
tool; any failure degrades to writing nothing so the turn is never broken.

The row's text is the whole block the tail envelope used to render for the
call, header and closing guidance included, rendered once here. It must come
after every other row writer, so a turn's stamp follows its anchor.

Every stamp is also attested in the turn's provenance stream (one
``market_data`` record per watched symbol).
"""

import inspect
import logging
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from langchain_core.messages import HumanMessage, ToolMessage

from langchain.agents.middleware.types import AgentMiddleware

from harness.agent.middleware.utils import configurable as run_configurable
from harness.agent.middleware.provenance.body_store import (
    drain_body_writes,
    schedule_body_write,
    store_body,
)
from harness.agent.middleware.runtime_context import (
    RUNTIME_UPDATE_SOURCE,
    DurableUpdate,
    build_update_message,
    render_stamp,
)
from harness.agent.middleware.runtime_context.durable import last_stated
from harness.agent.middleware.runtime_context.turn import (
    MARKET_WATCH_KEPT_SINCE,
    MARKET_WATCH_ROW_KIND,
)
from harness.agent.provenance.types import (
    ProvenanceSource,
    build_provenance_event,
    fingerprint_result_with_body,
)
from src.config.settings import get_market_watch_min_interval
from src.data_client.instrument_clock import clock_for_ref
from src.data_client.registry import get_market_data_provider
from market_protocol import TRADING_PHASES, AssetClass
from src.tools.market_data.display import resolve_ref
from src.tools.market_data.quote_format import current_price, format_quote_block, holds_last_print
from src.packs.finance.watch_list import get_watchlist

logger = logging.getLogger(__name__)

_STAMP_OPEN = "<market-watch>"
_STAMP_CLOSE = "</market-watch>"
_STAMP_NOTE = "Automated live-price feed (not a user message)."
# Bump when the block's shape changes: a row outlives the code that wrote it.
# 2 is the first persisted shape, its text the whole rendered block, sent for
# one call; 3 the same block kept as history (``MARKET_WATCH_KEPT_SINCE``).
_STAMP_SCHEMA_VERSION = MARKET_WATCH_KEPT_SINCE

# Phases in which a watched price can move (``TRADING_PHASES``). A lunch
# break holds the morning close and an index's extended hours hold the
# regular close, so a stamp then would only repeat a price the venue is not
# changing. The US overnight session moves prices, if thinly: the block is
# written only once something watched has traded in it (:func:`_all_held`).

# Direct tools whose call already puts a fresh price for the symbol in front of
# the model; when the current batch has one for a watched ticker we skip the
# redundant injection. A stale/renamed entry only loses this optimization.
_QUOTE_TOOL_NAMES = {"get_quote", "get_company_overview"}


def _any_venue_open(symbols: list[str]) -> bool:
    """True if any watched symbol's price can be moving now.

    Each symbol is read on its own instrument clock, so a watchlist of only
    ``0700.HK`` stamps during Hong Kong hours even while US markets are shut,
    and goes quiet over its lunch break. An unresolvable symbol counts as open
    (fail-open → proceed to fetch); a clock lookup that raises propagates to
    the injection guard, which degrades to injecting nothing. Symbols read as
    the stocks they are fetched as, so a watched COMP is the company.
    """
    now = datetime.now(timezone.utc)
    for sym in symbols:
        ref = resolve_ref(sym, AssetClass.EQUITY)
        if ref is None:
            return True
        if clock_for_ref(ref).phase(now) in TRADING_PHASES:
            return True
    return False


def _all_held(snaps: list[dict[str, Any]]) -> bool:
    """Whether every watched row holds its last print through the overnight
    session (:func:`holds_last_print`), so a block would repeat old prices.

    ``holds_last_print`` answers only for a row on an overnight venue, so a
    row whose own venue is not trading (an index, a venue shut at this hour)
    holds its print too. Without one quiet overnight row nothing is held and
    no clock is read; a row with no readable clock counts as moving.
    """
    refs = [resolve_ref(s.get("symbol"), AssetClass.EQUITY) for s in snaps]
    quiet = [ref is not None and holds_last_print(s, ref) for s, ref in zip(snaps, refs)]
    if not any(quiet):
        return False
    now = datetime.now(timezone.utc)

    def shut(ref: Any) -> bool:
        if ref is None:
            return False
        try:
            return clock_for_ref(ref).phase(now) not in TRADING_PHASES
        except Exception:
            return False

    return all(q or shut(ref) for q, ref in zip(quiet, refs))


def _trailing_tool_batch(messages: list[Any]) -> list[ToolMessage]:
    """The run of consecutive ToolMessages at the tail (the just-completed batch)."""
    batch: list[ToolMessage] = []
    for msg in reversed(messages):
        if isinstance(msg, ToolMessage):
            batch.append(msg)
        else:
            break
    batch.reverse()
    return batch


def _tool_call_symbols(args: Any) -> set[str]:
    """Uppercased tickers referenced by a quote tool call, including the legacy batch spelling."""
    out: set[str] = set()
    if not isinstance(args, dict):
        return out
    listed = args.get("symbols", args.get("tickers"))
    if isinstance(listed, list):
        out |= {s.upper() for s in listed if isinstance(s, str)}
    single = args.get("symbol")
    if isinstance(single, str):
        out.add(single.upper())
    return out


def _batch_quotes_watched(
    messages: list[Any], batch: list[ToolMessage], symbols: list[str]
) -> bool:
    """True if the AIMessage that made the batch quoted EVERY watched symbol.

    Partial overlap must not suppress the stamp: a direct quote for one
    watched symbol would otherwise hide fresh prices for the rest of the list
    for that model call.
    """
    idx = len(messages) - len(batch) - 1
    if idx < 0:
        return False
    tool_calls = getattr(messages[idx], "tool_calls", None) or []
    watched = {s.upper() for s in symbols}
    quoted: set[str] = set()
    for tc in tool_calls:
        name = tc.get("name") if isinstance(tc, dict) else getattr(tc, "name", None)
        if name not in _QUOTE_TOOL_NAMES:
            continue
        args = tc.get("args") if isinstance(tc, dict) else getattr(tc, "args", None)
        quoted |= _tool_call_symbols(args)
    return bool(watched) and watched <= quoted


class MarketWatchMiddleware(AgentMiddleware):
    """Writes a ``market_watch`` stamp row before a model call that has none
    to read (see the module docstring); no-op without a watch list.

    Any failure (Redis, provider, formatting) degrades to writing nothing; it
    must never break the turn.

    Args:
        min_interval_seconds: Least time between two provider fetches in one
            turn. None reads the configured interval.
        guidance: Resolved prompt guidance level the row is rendered at.
    """

    def __init__(
        self,
        min_interval_seconds: int | None = None,
        *,
        guidance: str,
    ) -> None:
        self._min_interval = (
            min_interval_seconds
            if min_interval_seconds is not None
            else get_market_watch_min_interval()
        )
        self._guidance = guidance
        # abefore_model runs once per model call, sequentially — no lock needed.
        self._last_fetched_at: float | None = None
        self._last_prices: dict[str, float] = {}
        self._last_block: str | None = None
        # Watchlist the cached block was fetched for (uppercased): inside the
        # window the cached block is written again only for this same list,
        # once a summary took the last stamp; a changed list refetches.
        self._last_symbols: set[str] = set()
        # Provenance for the last fetched block: (symbol, provider) per line
        # plus the fetch time, so a rewritten cached block attests the original
        # access, not the time it was written again.
        self._last_sources: list[tuple[str, str | None]] = []
        self._last_fetch_ts: str | None = None
        self._last_body_sha: str | None = None
        self._body_tasks: set = set()

    def before_model(self, state: Any, runtime: Any = None) -> dict[str, Any] | None:
        # Sync fallback: the async agent won't call this but the protocol requires it.
        return None

    async def abefore_model(
        self, state: Any, runtime: Any = None
    ) -> dict[str, Any] | None:
        row = await self._row_for(state, runtime)
        if row is None:
            return None
        return {"messages": [build_update_message(row)]}

    async def _row_for(self, state: Any, runtime: Any) -> DurableUpdate | None:
        """The row to write before this call, or None to write nothing.

        The tail-shape guard runs first (no I/O), then the watchlist read (one
        Redis GET). Past that, the venue gate and throttle are re-evaluated on the
        CURRENT list every call: a venue close stops the stamps and a mid-window
        watchlist mutation refetches — only an unchanged list is throttled away.
        """
        messages = list(state.get("messages") or [])
        if not messages:
            return None
        tail = messages[-1]
        if not isinstance(tail, (HumanMessage, ToolMessage)):
            return None

        configurable = run_configurable()
        thread_id = configurable.get("thread_id")
        if not thread_id:
            return None
        try:
            symbols = await get_watchlist(thread_id)
        except Exception:
            logger.warning("[MarketWatch] watchlist read failed", exc_info=True)
            return None
        if not symbols:
            return None

        # Outer net past the cheap guards: any failure (venue lookup, provider,
        # formatting) degrades to writing nothing — it must never break the
        # turn. Inner `return None`s below are normal control flow.
        try:
            # Venue gate: stamp when ANY watched symbol's exchange is open. Pure
            # CPU (symbol resolve + clock phase).
            if not _any_venue_open(symbols):
                return None

            # Skip-if-already-quoted: the model just fetched a spot price for a
            # watched symbol, so don't fetch/write a second one.
            batch = (
                _trailing_tool_batch(messages) if isinstance(tail, ToolMessage) else []
            )
            if batch and _batch_quotes_watched(messages, batch, symbols):
                return None

            # Throttle (no provider I/O): within the window the last stamp is
            # still the newest price, so while the model can read it nothing is
            # written, and once a summary took it the cached block is written
            # again. Only while the watchlist is unchanged: a mid-window
            # mutation falls through to a fresh fetch, since the stamp in view
            # would resurface removed symbols or leave a just-watched one out
            # for the rest of the window. Venue re-checked above.
            watched = {s.upper() for s in symbols}
            if (
                self._last_fetched_at is not None
                and time.monotonic() - self._last_fetched_at < self._min_interval
                and self._last_block is not None
                and watched == self._last_symbols
            ):
                if not self._last_block:
                    return None  # nothing watched has traded tonight
                # The writer stores the uppercased list sorted.
                if last_stated(state, MARKET_WATCH_ROW_KIND, "symbols") == sorted(
                    watched
                ):
                    return None
                return await self._stamp(runtime, self._last_block)

            block = await self._fetch_block(symbols, configurable.get("user_id"))
            if block is None:
                return None
            self._last_block = block
            self._last_symbols = watched
            if not block:
                return None
            try:
                runtime.stream_writer(
                    {
                        "type": "market_watch_update",
                        # The authoritative watch list, not the priced subset —
                        # a provider timeout on one symbol must not make the
                        # chip claim the others are unwatched.
                        "symbols": sorted(watched),
                        "content": block,
                        "timestamp": time.time(),
                    }
                )
            except Exception:
                logger.debug(
                    "[MarketWatch] stream_writer unavailable, skipping SSE event"
                )
            return await self._stamp(runtime, block)
        except Exception:
            logger.warning("[MarketWatch] injection failed", exc_info=True)
            return None

    async def _stamp(self, runtime: Any, block: str) -> DurableUpdate | None:
        """The row for *block*, rendered once, attested; None when it is over the cap."""
        stamp = self._wrap(block)
        text = render_stamp(stamp, self._guidance)
        if not text:
            return None
        update = DurableUpdate(
            kind=MARKET_WATCH_ROW_KIND,
            schema_version=_STAMP_SCHEMA_VERSION,
            text=text,
            provenance={
                "source": RUNTIME_UPDATE_SOURCE,
                "writer": "market_watch",
                "symbols": sorted(self._last_symbols),
                "fetched_at": self._last_fetch_ts,
            },
        )
        await self._emit_provenance(runtime, stamp)
        return update

    async def _fetch_block(self, symbols: list[str], user_id: Any) -> str | None:
        """Fetch + format a quote block; None on failure/empty, '' when every row
        holds its last print overnight. Updates throttle state."""
        try:
            provider = get_market_data_provider()
            if inspect.isawaitable(provider):
                provider = await provider
            snaps = await provider.get_snapshots(
                symbols, asset_type="stocks", user_id=user_id
            )
            if not snaps:
                return None
            if _all_held(snaps):
                self._last_fetched_at = time.monotonic()
                return ""
            block = format_quote_block(
                snaps, prev_prices=self._last_prices, asset_class=AssetClass.EQUITY
            )
        except Exception:
            logger.warning("[MarketWatch] snapshot fetch failed", exc_info=True)
            return None
        self._last_fetched_at = time.monotonic()
        self._last_prices = {
            s["symbol"]: current_price(s)
            for s in snaps
            if s.get("symbol") and current_price(s) is not None
        }
        # Every snap renders a line in the block, so every snap is provenance.
        self._last_sources = [
            (s["symbol"], s.get("source")) for s in snaps if s.get("symbol")
        ]
        self._last_fetch_ts = datetime.now(timezone.utc).isoformat()
        return block

    async def _emit_provenance(self, runtime: Any, stamp: str) -> None:
        """Attest a written stamp in the turn's provenance stream.

        Fires on every written stamp, a fresh fetch or the cached block written
        again after a summary took the last one, so a turn's provenance records
        each block the model was sent. Persist-side dedup collapses same-content
        stamps within a turn; never raises.
        """
        if not self._last_sources:
            return
        try:
            sha256, size, snippet, body = fingerprint_result_with_body(stamp)
            timestamp = self._last_fetch_ts or datetime.now(timezone.utc).isoformat()
            for symbol, provider_name in self._last_sources:
                runtime.stream_writer(
                    build_provenance_event(
                        ProvenanceSource(
                            record_id=str(uuid4()),
                            source_type="market_data",
                            identifier=symbol,
                            timestamp=timestamp,
                            detail="market_watch",
                            provider=provider_name or "market_data_proxy",
                            result_sha256=sha256,
                            result_size=size,
                            result_snippet=snippet,
                        )
                    )
                )
            await self._store_body_once(sha256, body)
        except Exception:
            logger.debug("[MarketWatch] provenance emit failed", exc_info=True)

    async def _store_body_once(self, sha256: str, body: str) -> None:
        """Persist the stamp body to the content-addressed store, once per block.

        Deliberately unredacted: the stamp is deterministic live-price text with
        no user data, so it needs none of ProvenanceMiddleware's redaction.
        Scheduled off the model-call critical path; a cached block written again
        references the already-stored body through the sha.
        """
        if sha256 == self._last_body_sha:
            return
        self._last_body_sha = sha256
        await schedule_body_write(
            self._body_tasks,
            store_body(
                sha256, body, len(body.encode("utf-8")), "text/plain; charset=utf-8"
            ),
            name="market_watch_body",
        )

    async def aafter_agent(self, state: Any, runtime: Any) -> dict | None:
        """Drain background body writes at agent end (best-effort quiescence)."""
        await drain_body_writes(self._body_tasks)
        return None

    @staticmethod
    def _wrap(block: str) -> str:
        return f"{_STAMP_OPEN}\n{_STAMP_NOTE}\n{block}\n{_STAMP_CLOSE}"
