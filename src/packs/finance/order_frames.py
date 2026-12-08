"""The relay's order gate: one order frame, for one attempt that already took
its grant, sent once.

The relay authorises every other call from the grant row alone. An order tool
needs more: the execution token minted when the ledger handed out the
attempt's single execution, over arguments hashed again from the body about to
be forwarded, against a row that is already ``submitting``. The brokerage
family answers the relay's ``authorize_frame`` from here.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from harness.agent.provenance.types import hash_args
from src.config.env import EGRESS_RELAY_SECRET
from src.packs.finance.database.order_attempts import (
    claim_dispatch,
    fetch_attempt_status,
    reopen_dispatch,
)
from src.server.services.brokerage_orders import AttemptStatus
from src.server.pack_api.relay import RelayError, RelayRejection, header
from src.server.services.egress.execution_token import (
    EXECUTION_HEADER,
    ExecutionTokenError,
    parse_execution_token,
    verify_execution_token,
)

# The relay's own logger: these lines are the relay's audit of an order, and
# operators find them under its name whichever module writes them.
logger = logging.getLogger("src.server.services.egress.relay")


@dataclass(frozen=True)
class OrderFrame:
    """The attempt an order frame was authorized by, kept for the audit line."""

    attempt_id: str
    vendor: str
    tool: str
    user_id: str

    async def claim(self) -> None:
        """Take the one dispatch an order frame gets, right before it is sent.

        The token check reads the row; this writes it. A second copy of the
        same signed frame, a duplicate on the wire or a retry inside the
        token's lifetime, finds the claim taken and is refused here rather
        than executed twice. The relay's 401 retry re-sends under the claim
        already taken: a vendor that refused the bearer did not run the order.
        """
        if await claim_dispatch(self.attempt_id) is None:
            logger.warning(
                "[egress_relay] attempt %s: dispatch already claimed; a second "
                "frame for tool %r at %s was refused",
                self.attempt_id, self.tool, self.vendor,
            )
            raise RelayRejection(403, RelayError.EXECUTION_REQUIRED)

    async def reopen(self) -> None:
        """Hand the dispatch back: the vendor asked for input and ran nothing.

        A brokerage that confirms its own orders answers the first frame
        with a question, and runs the order only on the same call sent again
        with the answer. That second frame needs the dispatch this one took,
        unless what the order was approved under changed while this one was
        out: then the attempt is refused here and the continuation finds it so.
        """
        status = await reopen_dispatch(self.attempt_id)
        if status == "submitting":
            logger.info(
                "[egress_relay] attempt %s: %s at %s asked for input before "
                "running; its continuation may take the dispatch",
                self.attempt_id, self.tool, self.vendor,
            )
        elif status is not None:
            logger.info(
                "[egress_relay] attempt %s: %s at %s asked for input after its "
                "approval lapsed; refused rather than handed back",
                self.attempt_id, self.tool, self.vendor,
            )

    def audit(self, machine: str, status: int) -> None:
        """The relay's one audit line, written where the vendor's answer is known.

        The relay has never logged a success. An order is the one call where
        the absence of that line is the difference between an account we can
        explain and one we cannot.
        """
        logger.info(
            "[egress_relay] order attempt=%s vendor=%s tool=%s user=%s machine=%s status=%s",
            self.attempt_id, self.vendor, self.tool, self.user_id, machine, status,
        )


async def authorize_order_frame(
    vendor: str,
    *,
    tool: str,
    arguments: Mapping[str, Any],
    user_id: str,
    headers: Mapping[str, str] | None,
) -> OrderFrame:
    """Let one order frame through, for one attempt, once.

    Everything checked here is derived from the frame or from the row, never
    taken from the caller's word for it: the arguments are hashed from the body
    about to be forwarded, the call id comes from the ledger, and the row must
    already have handed out its single execution. A replayed frame therefore
    fails on the status, and a re-aimed token fails on the MAC.

    One refusal code for every failure. The caller is either the host, which
    knows exactly what it sent, or something that should not be here at all.
    Which check failed is therefore only ever in the log, so every arm logs
    before it raises; the two that did not sent an operator to the access line
    for a 403 with no reason beside it.
    """
    token = header(headers, EXECUTION_HEADER) or ""
    if not token:
        logger.warning(
            "[egress_relay] order frame refused: tool=%r vendor=%r user=%s "
            "(no execution header, so nothing authorized this call)",
            tool, vendor, user_id,
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    args_sha256 = (hash_args(arguments or {}) or {}).get("sha256") or ""
    try:
        attempt_id = parse_execution_token(token).attempt_id
    except ExecutionTokenError as e:
        logger.warning(
            "[egress_relay] order frame refused: tool=%r vendor=%r user=%s "
            "(execution header did not parse: %s)",
            tool, vendor, user_id, e,
        )
        raise RelayRejection(
            403, RelayError.EXECUTION_REQUIRED, "order not authorized"
        ) from None
    row = await fetch_attempt_status(attempt_id)
    if (
        row is None
        or row.get("user_id") != user_id
        or (row.get("vendor") or "") != vendor
        or (row.get("args_sha256") or "") != args_sha256
    ):
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (no matching attempt for these arguments)",
            attempt_id, tool, vendor, user_id,
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    try:
        verify_execution_token(
            EGRESS_RELAY_SECRET or "",
            token,
            tool_call_id=str(row.get("tool_call_id") or ""),
            tool=tool,
            args_sha256=args_sha256,
        )
    except ExecutionTokenError as e:
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (%s)",
            attempt_id, tool, vendor, user_id, e,
        )
        raise RelayRejection(
            403, RelayError.EXECUTION_REQUIRED, "order not authorized"
        ) from None
    if row.get("status") != AttemptStatus.SUBMITTING.value:
        # The row is the idempotency key: an approved attempt is ``submitting``
        # for exactly the one call it authorized, so anything else here is a
        # retry, a replay, or a call that never took its grant.
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (attempt is %s, not submitting)",
            attempt_id, tool, vendor, user_id, row.get("status"),
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    return OrderFrame(attempt_id=attempt_id, vendor=vendor, tool=tool, user_id=user_id)
