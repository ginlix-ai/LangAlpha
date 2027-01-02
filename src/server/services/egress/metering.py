"""Paid calls on the deployment's own vendor account: priced and held before
the relay sends them, settled from the vendor's reply after.

A ``platform_mcp`` grant spends a key the deployment pays for, so the relay is
the one place that sees every paid call, whether the model's code made it or a
hand-written frame did. The cost comes from the vendor's own reply, because
the price a catalog lists is not always what a call costs (some tools charge
per record), and is written to ``metered_vendor_calls`` and charged to the
thread the call ran for as it settles (``services/metered_charges.py``).
Nothing else can recover it: a Gateway account's own usage endpoints report
zero (checked 2026-10-28), so this ledger is the only per-user record of what
was spent.

Each vendor reports cost in its own places, so each platform account carries
its own ``Meter`` (``platform_accounts.py``).
"""

from __future__ import annotations

import asyncio
import enum
import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol
from urllib.parse import urlencode

import anyio
from harness.agent.provenance.trace import RelayedSource, redact_args
from harness.config.core import MAX_RELAY_TIMEOUT_S
from src.server.database.metered_vendor_calls import (
    Reservation,
    confirm,
    mark_job,
    release,
    reserve,
)
from src.server.database.relayed_sources import stage
from src.server.dependencies.principal import CALL_HEADER
from src.server.services.egress.errors import Dispatch, RelayError, RelayRejection
from src.server.services.egress.paid_balance import read_balance
from src.server.services.egress.caller_identity import without_caller
from src.server.services.egress.naming import header
from src.server.services.egress.jsonrpc import is_tool_error, tool_result
from src.server.services.livefs import outcomes
from src.server.services.metered_charges import settle_call, unit_prices, user_credits

if TYPE_CHECKING:
    from src.server.services.egress.relay import PreparedRelay

logger = logging.getLogger(__name__)


def finite_number(value: Any) -> float | None:
    """``value`` as a finite number, else None. JSON reads ``1e999`` as
    infinity, Python's parser takes ``NaN``, and an integer too long for a
    float would raise."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


@dataclass(frozen=True)
class Charge:
    """What a reply says its call cost, in the vendor's credits. With
    ``job_ref`` set it is the job's running total, of which only the growth
    since the last poll is billed."""

    credits: float
    job_ref: str | None = None

    @classmethod
    def from_reported(cls, value: Any) -> Charge | None:
        """A cost as a reply reports it, else None. A negative one is
        unreadable, which settles at the estimate: taken as is, it would settle
        the call free."""
        credits = finite_number(value)
        return None if credits is None or credits < 0 else cls(credits)


@dataclass(frozen=True)
class MeteredSource:
    """A source a meter read off a reply, priced in the vendor's credits."""

    source_type: str
    identifier: str
    body: str
    title: str | None = None
    provider: str | None = None
    site: str | None = None
    args: dict[str, Any] | None = None
    vendor_credits: float | None = None

    def priced(self, per_unit: float) -> RelayedSource:
        """As the turn's provenance holds it, its cost in the user's credits."""
        cost = self.vendor_credits
        return RelayedSource(
            source_type=self.source_type,
            identifier=self.identifier,
            title=self.title,
            provider=self.provider,
            site=self.site,
            args=self.args,
            # To the usage rows' precision: a vendor unit can be priced well
            # under a hundredth of a credit.
            cost_credits=None if cost is None else round(cost * per_unit, 6),
            body=self.body,
        )


def source_naming(
    base: str, args: Mapping[str, Any], *, shown: int = 6
) -> tuple[str, dict[str, Any] | None]:
    """A source's identifier and ``args`` as the source keeps them, both
    redacted: the identifier is stored and shown too. The identifier is
    ``base`` with up to ``shown`` of the scalar arguments as its query, so
    two runs of one capability (two tickers) stay two sources."""
    redacted = redact_args(dict(args))
    scalars = sorted(
        (k, v)
        for k, v in (redacted or {}).items()
        if isinstance(v, (str, int, float)) and not isinstance(v, bool)
    )[:shown]
    return (f"{base}?{urlencode(scalars)}" if scalars else base), redacted


class Meter(Protocol):
    """How one vendor's calls are priced, charged and read for sources."""

    #: The ``vendor`` its ledger rows carry.
    vendor: str
    #: The tracking name its credits are priced under (``auxiliary_tools``).
    tracking: str
    #: The vendor's name where its usage is listed.
    label: str
    #: What its units are called in a command's report of paid calls.
    unit: str
    #: The most a user's spend on this vendor not yet on any usage row (calls
    #: in flight, and calls waiting on the next turn) may reach, in its
    #: units, the call being admitted included, when no balance bounds it.
    #: With a balance the balance alone bounds each call, checked across every
    #: vendor, so a funded user is never paused by this.
    owed_cap: float
    #: For a vendor that enforces a ceiling the relay sends it, the request
    #: header carrying the most this call may cost, in the meter's units;
    #: None for one that does not. With it a call is held at what the user
    #: can still pay when that is under its estimate (``reserve``'s
    #: ``shrink``), and the vendor holds the call to that hold, so a user
    #: with some balance left is admitted rather than refused for a cap the
    #: call may never reach.
    ceiling_header: str | None

    def is_paid(self, tool: str) -> bool: ...

    def refusal(self, tool: str, arguments: Mapping[str, Any]) -> RelayRejection | None: ...

    #: The tools a page the agent wrote may call with nobody watching: one
    #: call, one answer, at a cost known before it is sent.
    page_tools: frozenset[str]

    #: A page's arguments as they are sent, with a bound put on whatever would
    #: otherwise be priced only by its reply. Raises ``RelayRejection`` for a
    #: call nothing can bound.
    def bounded(self, tool: str, arguments: Mapping[str, Any]) -> dict[str, Any]: ...

    #: What the call's ledger row names it, which is what a thread's usage and
    #: a command's report list it as: the tool, unless one tool fronts many.
    #: Never an argument as sent: a caller's own text must not land there.
    def listed_as(self, tool: str, arguments: Mapping[str, Any]) -> str: ...

    async def load_catalog(
        self, tool: str, arguments: Mapping[str, Any], *, url: str, headers: Mapping[str, str]
    ) -> Mapping[str, Any]: ...

    def estimate(
        self, tool: str, arguments: Mapping[str, Any], catalog: Mapping[str, Any]
    ) -> float: ...

    def charge(
        self, tool: str, arguments: Mapping[str, Any], result: Mapping[str, Any]
    ) -> Charge | None: ...

    def job_ref(
        self, tool: str, arguments: Mapping[str, Any], result: Mapping[str, Any]
    ) -> str | None: ...

    def sources(
        self,
        tool: str,
        arguments: Mapping[str, Any],
        result: Mapping[str, Any],
        *,
        catalog: Mapping[str, Any],
        call_cost: float,
    ) -> tuple[list[MeteredSource], str | None]: ...


async def _thread_of(computer_id: str | None, call_id: str | None) -> str | None:
    """The thread a paid call is charged to: the one the host filed its call
    id under when the command started, kept while the command goes on using
    it. Unknown, it is charged to the user's next turn, so a failed read costs
    only where the charge lands."""
    if not call_id or not computer_id:
        return None
    try:
        context = await outcomes.call_context(computer_id, call_id)
    except Exception:  # noqa: BLE001 - see docstring
        logger.warning("[egress_meter] could not find the thread of call %s", call_id)
        return None
    return str(context.thread_id) if context is not None and context.thread_id else None


class Settled(enum.Enum):
    """What a sent call is charged."""

    #: Answered with an error, or nothing readable came back whole.
    FREE = "free"
    #: Its cost could not be read, the reply was cut short, or none came
    #: after the request went out: the vendor charged the call all the same,
    #: so its hold is the charge.
    ESTIMATE = "estimate"
    #: What the reply says it cost.
    REPORTED = "reported"


#: The most the route waits for a call's recording. Its writes are shielded
#: from the request's cancellation, so without a bound a starved pool would
#: hold the route open; past it the recording carries on behind the response.
_FINISH_BUDGET_S = 20.0

# Recordings in flight on this worker, held so a task the route stopped
# waiting for is not collected before it ends. Execution context only.
_recording: set[asyncio.Task] = set()


def _detach(work, tool: str) -> asyncio.Task:
    task = asyncio.ensure_future(work)
    _recording.add(task)

    def _done(t: asyncio.Task) -> None:
        _recording.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logger.error(
                "[egress_meter] could not record a %s call", tool, exc_info=t.exception()
            )

    task.add_done_callback(_done)
    return task


# Waits between retries of a failed release. A hold left in place is charged
# at its estimate once stale (``STALE_HOLD_S``), which is sized past them.
_RELEASE_RETRY_S = (0.5, 2.0, 8.0, 30.0)

#: How old a hold is before a turn's start or the periodic sweep
#: (``services/paid_call_sweep.py``) charges it at its estimate.
#: It outlasts everything that may still settle or free it: the longest a call
#: runs (the longest built-in limit, counted from before its hold is written),
#: the route's wait for its recording, a free call's release retries, and a
#: minute for the writes behind them, which run past the route's wait bounded
#: only by the pool. Never under the five minutes it has been.
STALE_HOLD_S = max(
    300.0, MAX_RELAY_TIMEOUT_S + _FINISH_BUDGET_S + sum(_RELEASE_RETRY_S) + 60.0
)


async def _release_free(hold_id: int, tool: str) -> None:
    """Drop the hold of a call that cost nothing. One failed write would leave
    it for the sweep to charge at its estimate, so a failure is retried, on a
    task of its own so the route is not held up by the waits."""
    try:
        await release(hold_id)
    except Exception:  # noqa: BLE001 - retried below
        logger.warning(
            "[egress_meter] could not free hold %s; retrying", hold_id, exc_info=True
        )
        _detach(_retry_release(hold_id), tool)


async def _retry_release(hold_id: int) -> None:
    for delay in _RELEASE_RETRY_S:
        await asyncio.sleep(delay)
        try:
            await release(hold_id)
            return
        except Exception:  # noqa: BLE001 - tried again until the waits run out
            pass
    logger.error(
        "[egress_meter] could not free hold %s; the sweep charges it at its estimate",
        hold_id,
    )


@dataclass(frozen=True)
class _Read:
    """What a reply settles, read off the event loop."""

    settled: Settled
    result: Mapping[str, Any] | None = None
    charge: Charge | None = None
    job_ref: str | None = None
    sources: tuple[RelayedSource, ...] = ()
    #: The tool answered that it failed, which is how a vendor may report a
    #: key it no longer accepts.
    tool_error: bool = False


@dataclass
class MeteredCall:
    """One paid call from its hold to its charge. The route feeds it the
    reply's bytes as they pass and calls ``finish`` once, however the
    exchange ended."""

    meter: Meter
    prepared: PreparedRelay
    hold_id: int
    call_id: str | None
    thread_id: str | None
    catalog: Mapping[str, Any]
    #: What the call is held at, in vendor credits: its charge when no cost
    #: can be read.
    estimate: float
    #: The meter's price per unit in our credits, and the rate the platform
    #: returned at admission, which the hold stores and settle reuses.
    price: float
    rate: float = 1.0
    dispatch: Dispatch = field(default_factory=Dispatch)
    _chunks: list[bytes] = field(default_factory=list)
    _finished: bool = False

    @property
    def tool(self) -> str:
        return self.prepared.canonical.tool_name or ""

    @property
    def arguments(self) -> Mapping[str, Any]:
        return self.prepared.canonical.arguments or {}

    def ceiling_headers(self) -> dict[str, str]:
        """The header telling a vendor that enforces a ceiling the most this
        call may cost: its hold, in whole units. The relay sets it after the
        caller's headers are filtered, so the sandbox cannot set its own."""
        name = self.meter.ceiling_header
        if name is None:
            return {}
        return {name.lower(): str(max(1, math.floor(self.estimate)))}

    def observe(self, chunk: bytes) -> None:
        """Keep a chunk of the reply; the relay's response cap bounds them.
        Only a 200's: any other answer is free, so its body is never read."""
        if self.dispatch.status == 200:
            self._chunks.append(chunk)

    def _read(self, body: bytes, complete: bool) -> _Read:
        """Parse a 200's body and price what it returned. Synchronous and
        pure, so it runs in a thread: a reply is up to 16 MiB of JSON, parsed
        twice (the envelope, then the tool's text)."""
        # Read even when cut short: the sandbox got at most these bytes, so a
        # reply that still parses is one it could read whole.
        result = tool_result(body)
        if result is None:
            # A whole reply that does not read as a result is an error result
            # or a shape the meter cannot price, and is not charged: the user
            # pays for what a reply shows it returned. Cut short, it may have
            # been either, so it is held at its estimate.
            return _Read(
                Settled.FREE if complete else Settled.ESTIMATE, tool_error=is_tool_error(body)
            )
        del body
        charge = self.meter.charge(self.tool, self.arguments, result)
        if (
            charge is not None
            and charge.job_ref is None
            and self.meter.ceiling_header is not None
            and charge.credits > self.estimate
        ):
            # The vendor was sent the hold as its ceiling and the user was
            # admitted for it, so a report above it is billed at the hold.
            logger.error(
                "[egress_meter] %s reported %s for a %s call held at %s; billed at the hold",
                self.meter.vendor,
                charge.credits,
                self.tool,
                self.estimate,
            )
            charge = Charge(self.estimate)
        # A kept estimate still names the job its reply reports on, so a
        # later poll of that job nets its running total against it.
        job_ref = (
            charge.job_ref
            if charge is not None
            else self.meter.job_ref(self.tool, self.arguments, result)
        )
        sources: tuple[RelayedSource, ...] = ()
        if self.call_id is not None:
            # Each source carries its share of what the call is charged,
            # rounded up as the charge is: what the reply said, else the
            # estimate it is held at.
            cost = math.ceil(charge.credits if charge is not None else self.estimate)
            try:
                items, _ = self.meter.sources(
                    self.tool, self.arguments, result, catalog=self.catalog, call_cost=cost
                )
                sources = tuple(item.priced(self.price * self.rate) for item in items)
            except Exception:  # noqa: BLE001 - a lost source costs a Sources entry, never a charge
                logger.warning(
                    "[egress_meter] could not read the sources of a %s call",
                    self.tool,
                    exc_info=True,
                )
        return _Read(
            Settled.ESTIMATE if charge is None else Settled.REPORTED,
            result=result,
            charge=charge,
            job_ref=job_ref,
            sources=sources,
        )

    async def _settle(self, status: int | None, body: bytes | None, complete: bool) -> None:
        if status is None:
            status = self.dispatch.status
            if status is None and not self.dispatch.sent:
                await _release_free(self.hold_id, self.tool)
                return
        if status is None:
            read = _Read(Settled.ESTIMATE)
        elif status != 200 or (body is None and complete):
            read = _Read(Settled.FREE)
        elif body is None:
            # A 200 cut before its first byte (an SSE reply sends its headers
            # before the tool runs): the vendor took the call all the same.
            read = _Read(Settled.ESTIMATE)
        else:
            read = await asyncio.to_thread(self._read, body, complete)
            del body
        if read.tool_error and self.prepared.platform is not None:
            # Detached, so a key check never holds up the charge or the reply.
            _detach(
                self.prepared.platform.account.recheck_key(self.prepared.grant["user_id"]),
                self.tool,
            )
        if read.settled is Settled.FREE:
            await _release_free(self.hold_id, self.tool)
            return
        if read.job_ref is not None:
            # On the hold first, so a hold the sweep takes because its settle
            # never landed is still netted against the job's polls, at the
            # running total this reply reported.
            await mark_job(
                self.hold_id,
                read.job_ref,
                read.charge.credits if read.charge is not None else None,
            )
        if read.sources:
            # Before the charge, so a command that sees its calls settled
            # finds their sources held too.
            await self._stage_sources(read)
        if read.settled is Settled.ESTIMATE:
            logger.warning(
                "[egress_meter] %s reply for %s %s; charged at its estimate",
                self.meter.vendor,
                self.tool,
                "carried no readable cost"
                if read.result is not None
                else "was cut short"
                if status is not None
                else "never came after the request went out",
            )
        await settle_call(
            self.prepared.grant["user_id"],
            self.hold_id,
            credits=read.charge.credits if read.charge is not None else None,
            job_ref=read.job_ref,
            price=self.price,
            page_limit=page.limit if (page := self.prepared.claims.page) else None,
        )

    async def finish(self, status: int | None, *, complete: bool) -> None:
        """Charge what the reply settles. ``status`` None is an exchange the
        route gave up on before relaying a reply: the hold is released only
        if the request never started out (``dispatch``), and kept as the
        charge if it did and no answer came. Once only. Never raises: the
        call has already been delivered or refused, and a failure here is
        unbilled usage to log, not an error to hand the sandbox.

        The recording runs as a task of its own that nothing cancels, so no
        write is cut off midway (a free call's release, a transaction's
        rollback). The route waits for it at most ``_FINISH_BUDGET_S``; past
        that it finishes behind the response, bounded by the pool's own
        timeouts.
        """
        if self._finished:
            return
        self._finished = True
        body = b"".join(self._chunks) if self._chunks else None
        self._chunks.clear()
        task = _detach(self._settle(status, body, complete), self.tool)
        del body
        try:
            async with asyncio.timeout(_FINISH_BUDGET_S):
                await asyncio.shield(task)
        except TimeoutError:
            logger.error(
                "[egress_meter] recording a %s call took over %ss; it goes on behind "
                "the response (hold %s)",
                self.tool,
                _FINISH_BUDGET_S,
                self.hold_id,
            )
        except Exception:  # noqa: BLE001 - logged by the task itself
            pass

    async def _stage_sources(self, read: _Read) -> None:
        """Hold the reply's sources for the turn's provenance, under the
        grant's server. Apart from billing: a source lost here costs a
        Sources entry, never a charge."""
        grant = self.prepared.grant
        try:
            await stage(
                user_id=grant["user_id"],
                call_id=self.call_id,
                job_ref=read.job_ref,
                server=grant["server_name"],
                tool=self.tool,
                sources=read.sources,
            )
        except Exception:  # noqa: BLE001 - see docstring
            logger.warning(
                "[egress_meter] could not hold the sources of a %s call", self.tool, exc_info=True
            )


_UNAVAILABLE = "credit check unavailable"


def paid_meter(prepared: PreparedRelay) -> Meter | None:
    """The meter of a paid call, None for any call that is not one: a frame
    other than a tool call, or a tool the account's meter does not charge
    for. Raises the meter's refusal of a tool it will not run."""
    account = prepared.platform.account if prepared.platform is not None else None
    canonical = prepared.canonical
    if account is None or canonical.method != "tools/call":
        return None
    meter = account.meter
    tool, arguments = canonical.tool_name or "", canonical.arguments or {}
    if not meter.is_paid(tool):
        return None
    refusal = meter.refusal(tool, arguments)
    if refusal is not None:
        raise refusal
    return meter


# A model turn can take credits after the balance a hold is checked against
# was read and before the hold is written, and neither sees the other. A hold
# that leaves this many credits is not checked again: that is more than
# several turns at once take in the seconds a read is cached, though nothing
# bounds what they take. Below it the hold is checked against a fresh read
# (``_confirmed``), which costs one more read of the auth service per call.
CONFIRM_BELOW_CREDITS = 5000.0


async def _confirmed(
    reservation: Reservation, *, user_id: str, meter: Meter, price: float
) -> Reservation:
    """``reservation``'s hold checked again against a balance read after it
    was written (``confirm``): kept, shrunk to what is left, or dropped with
    a refusal. The auth service counts the hold once it is written, so a
    hold that does not fit is usually a denial, raised for the caller to
    free the hold. With no verdict the hold stands on the read it was
    admitted on."""
    assert reservation.hold_id is not None
    try:
        balance = await read_balance(user_id, fresh=True)
    except RelayRejection as e:
        if e.code is not RelayError.CREDIT_CHECK_UNAVAILABLE:
            raise
        logger.warning(
            "[egress_meter] no fresh balance for %s near its limit; the hold stands", user_id
        )
        return reservation
    if balance.allowed is None or balance.read_at is None:
        return reservation
    return await confirm(
        reservation.hold_id,
        user_id=user_id,
        vendor=meter.vendor,
        allowed=balance.allowed,
        price=price,
        shrink=meter.ceiling_header is not None,
        balance_read_at=balance.read_at,
        legacy_prices=unit_prices(),
    )


async def admit(
    prepared: PreparedRelay, headers: Mapping[str, str], meter: Meter | None
) -> MeteredCall | None:
    """Price a paid call before it is sent and hold that price while it runs;
    None when ``meter`` is None, the call not being paid (``paid_meter``).

    Admitted only if the price and everything the user has spent but not been
    charged for, on any vendor, fit what they can still spend: the turn's
    credit gate looks only between model steps, and one call can run ten
    catalog tools. The balance is the auth service's figure with the paid
    calls it counts added back (``Balance.allowed``), and the ledger's own
    live sum of them is subtracted under the user's lock instead, so calls
    made at once see each other's holds and none is counted twice. The price
    is the meter's per unit times the rate the platform returned, which the
    hold keeps for its settle. A meter whose vendor enforces a ceiling the
    relay sends (``Meter.ceiling_header``) is held at what the balance has
    left when that is under its estimate, and the hold becomes the call's
    estimate and the ceiling the vendor is sent. A hold that leaves the user
    under ``CONFIRM_BELOW_CREDITS`` is checked again against a fresh read
    before the call is sent (``_confirmed``). Once this returns a call, the
    route owns its hold and must ``finish`` it.
    """
    if meter is None:
        return None
    grant, canonical = prepared.grant, prepared.canonical
    tool, arguments = canonical.tool_name or "", canonical.arguments or {}
    unavailable = RelayRejection(
        503, RelayError.CREDIT_CHECK_UNAVAILABLE, _UNAVAILABLE, retry_after=30
    )
    # The catalog is kept for every user, so it is read naming no one.
    catalog_headers = without_caller(prepared.platform.config, prepared.credential.headers)
    # Unpriced, every call would be charged nothing and the balance would
    # bound nothing, while the vendor bills the deployment for each.
    per_unit = user_credits(meter, 1)
    if not per_unit > 0:
        logger.error(
            "[egress_meter] %s has no price per unit; paid calls are refused", meter.tracking
        )
        raise unavailable
    # Independent reads, run together. The balance's refusal comes first: a
    # user who cannot pay is told that, not that the call could not be priced.
    balance, catalog = await asyncio.gather(
        read_balance(grant["user_id"]),
        meter.load_catalog(
            tool, arguments, url=grant["destination_url"], headers=catalog_headers
        ),
        return_exceptions=True,
    )
    if isinstance(balance, BaseException):
        raise balance
    if isinstance(catalog, BaseException):
        if not isinstance(catalog, Exception):
            raise catalog
        logger.warning("[egress_meter] could not price a %s call: %s", tool, catalog)
        raise unavailable from catalog
    estimate = meter.estimate(tool, arguments, catalog)
    if not (math.isfinite(estimate) and estimate >= 0):
        logger.error("[egress_meter] %s priced a %s call at %r", meter.vendor, tool, estimate)
        raise unavailable
    allowed = balance.allowed
    # A page's call belongs to no command and no thread: its tag goes on the
    # ledger row alone, so nothing stages its reply as a turn's source.
    page = prepared.claims.page
    call_id = None if page else outcomes.valid_call_id(header(headers, CALL_HEADER))
    thread_id = await _thread_of(prepared.claims.computer_id, call_id)
    # The hold's id as soon as it is written, so a cancellation that lands
    # after its commit, before this returns a call to own it, can still free
    # it: nothing was sent.
    held: list[int] = []
    try:
        reservation = await reserve(
            user_id=grant["user_id"],
            computer_id=prepared.claims.computer_id,
            workspace_id=prepared.claims.workspace_id,
            call_id=page.tag if page else call_id,
            page_limit=page.limit if page else None,
            thread_id=thread_id,
            vendor=meter.vendor,
            tool=meter.listed_as(tool, arguments),
            estimate=estimate,
            owed_cap=meter.owed_cap,
            allowed=allowed,
            price=per_unit,
            rate=balance.rate,
            shrink=meter.ceiling_header is not None,
            balance_read_at=balance.read_at if allowed is not None else None,
            legacy_prices=unit_prices(),
            on_hold=held.append,
        )
        if (
            reservation.left is not None
            and reservation.left < CONFIRM_BELOW_CREDITS
            and reservation.units > 0
        ):
            reservation = await _confirmed(
                reservation, user_id=grant["user_id"], meter=meter, price=per_unit
            )
    except BaseException as e:
        if held:
            with anyio.CancelScope(shield=True):
                await _release_free(held[0], tool)
        if isinstance(e, RelayRejection):
            raise
        if isinstance(e, Exception):
            raise unavailable from e
        raise
    verdict = reservation.verdict
    if verdict == "page_limit":
        raise RelayRejection(
            402, RelayError.PAGE_LIMIT, "this page has reached its daily limit for paid data"
        )
    if verdict == "charges_pending":
        raise RelayRejection(
            402, RelayError.CHARGES_PENDING, "earlier paid calls are not charged yet"
        )
    if verdict == "exhausted":
        raise RelayRejection(
            402,
            RelayError.CREDITS_EXHAUSTED,
            "the user's credits are used up, counting paid calls not charged yet",
        )
    if verdict == "exceeds":
        cost = round(user_credits(meter, estimate) * balance.rate, 6)
        raise RelayRejection(
            402,
            RelayError.COST_EXCEEDS_BALANCE,
            f"this call would cost about {cost:g} credits,"
            + (
                " more than the user has left"
                if allowed is not None
                else " more than one call may run up before it is charged"
            ),
        )
    assert reservation.hold_id is not None
    return MeteredCall(
        meter=meter,
        prepared=prepared,
        hold_id=reservation.hold_id,
        call_id=call_id,
        thread_id=thread_id,
        catalog=catalog,
        estimate=reservation.units,
        price=per_unit,
        rate=balance.rate,
    )
