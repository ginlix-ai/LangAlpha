"""The server's half of order governance: rows, adapters and the grant.

``OrderGovernanceMiddleware`` knows that an order has an attempt, a verdict and
one execution. This knows which brokerage it is, how that brokerage spells an
order, and where the row lives. One is built per turn beside the direct MCP
binding and carries nothing but the ids that scope its writes.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import replace
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Mapping

from langchain_core.messages import ToolMessage
from psycopg.rows import dict_row

from src.packs.finance import order_rationale
from src.packs.finance.order_governance import (
    ExecutionGrant,
    Proposed,
    Refusal,
    Settled,
)
from harness.agent.provenance.types import (
    fingerprint_result,
    hash_args,
    redact_args,
)
from src.config.env import EGRESS_RELAY_SECRET
from src.packs.finance.database.order_attempts import (
    TRADING_DISABLED,
    complete_attempt,
    consume_attempt,
    decide_attempt,
    find_attempt_id,
    get_attempt,
    insert_attempt,
    latest_attempt_for_confirm_token,
    latest_attempt_for_vendor_order,
    refuse_attempt,
    trading_disabled,
)
from src.packs.finance.database.trading_permission import current_levels
from src.packs.finance.database.trading_plans import (
    Answer,
    Held,
    ask_plans,
    lock_order_approval,
    plan_left,
    plan_row,
)
from src.packs.finance.trading_plans import WITHDRAWING, left_words, miss_words
from src.packs.finance.database.order_reconciliation import refuse_cut_off_proposal
from src.server.models.orders import (
    attempt_row_to_response,
    order_summary,
    receipt_from_attempt,
)
from src.server.database.mcp_servers import get_catalog_server
from src.server.database.pool import get_db_connection
from src.server.services.brokerage_capabilities import OrderAction, OrderMode
from src.server.services.brokerage_orders import (
    REFUSAL_PREFIX,
    TERMINAL_STATUSES,
    AttemptStatus,
    BrokerOrder,
    Failure,
    OrderOutcome,
    adapter_for,
    argument_problem,
    pre_vendor_outcome,
)
from src.server.services.brokerage_orders.base import SubmissionStatus
from src.server.services.egress.execution_token import (
    ExecutionTokenError,
    mint_execution_token,
)

if TYPE_CHECKING:
    from src.server.services.orders.status_read import StatusReader
from src.server.services.tool_binding import inputs_from_row
from src.server.services.trading_permission import RationaleRule, level_of
from src.server.services.wakeups.placed import placed_note
from src.utils import refusals

logger = logging.getLogger(__name__)

__all__ = ["ORDER_WAKEUP_KEY", "OrderAttemptLedger"]

# The artifact key naming the order wakeup a placement set; read by the client.
ORDER_WAKEUP_KEY = "order_wakeup"

# How long an order waits on what the account holds before it asks the user.
_HOLDINGS_WAIT_S = 10


def _sha256_of(args: Mapping[str, Any] | None) -> str | None:
    return (hash_args(dict(args or {})) or {}).get("sha256")


def _argument_problem(
    vendor: str, stamp: Mapping[str, Any], args: Mapping[str, Any]
) -> str | None:
    """Why this call's arguments cannot be shown as the order they send,
    read with the vendor's adapter where there is one. The parameters come
    off the binder's stamp, which names the tool's declared ones."""
    parameters = stamp.get("parameters")
    declared = (
        [str(p) for p in parameters] if isinstance(parameters, (list, tuple)) else None
    )
    adapter = adapter_for(vendor)
    return argument_problem(
        dict(args or {}),
        parameters=declared,
        aliases=adapter.request_aliases if adapter else (),
    )


class OrderAttemptLedger:
    """One turn's writes into ``order_attempts``: the ``OrderLedger`` port.

    Holds ids only. Everything it decides it decides with a guarded statement,
    so two workers running the same turn's tail cannot both approve, both
    consume, or both complete an attempt.
    """

    def __init__(
        self,
        *,
        user_id: str,
        workspace_id: str | None = None,
        thread_id: str | None = None,
        run_id: str | None = None,
        turn_index: int | None = None,
        runs_in: str | None = None,
    ) -> None:
        self._user_id = user_id
        self._workspace_id = workspace_id
        self._thread_id = thread_id
        self._run_id = run_id
        self._turn_index = turn_index
        self._runs_in = runs_in

    @property
    def ids(self) -> dict[str, str | None]:
        """Who and where this turn's orders are written for."""
        return {
            "user_id": self._user_id,
            "workspace_id": self._workspace_id,
            "thread_id": self._thread_id,
            "run_id": self._run_id,
            "runs_in": self._runs_in,
        }

    # -- proposal ------------------------------------------------------------

    async def propose(
        self,
        message_id: str,
        tool_call_id: str,
        tool_name: str,
        stamp: Mapping[str, Any],
        args: Mapping[str, Any],
        rationale: Any = None,
    ) -> Proposed:
        vendor = str(stamp.get("vendor") or "")
        tool = str(stamp.get("tool") or tool_name)
        order = stamp.get("order") if isinstance(stamp.get("order"), Mapping) else {}
        approval_required = bool(stamp.get("approval"))
        parsed = self._parse_request(vendor, tool, args)
        problem = _argument_problem(vendor, stamp, args)
        problem_code = "unclear_order"
        action, mode = order.get("action"), order.get("mode")
        approval_mode = order.get("approval_mode")
        if approval_mode:
            if parsed is None or not parsed.action or not parsed.account_ref:
                problem = "Invalid order. Include the explicit account and action"
            else:
                action = parsed.action
                if not problem:
                    try:
                        mode, broker_label = await self._verified_account(
                            vendor, stamp.get("server"), parsed.account_ref
                        )
                        parsed = parsed.model_copy(update={"broker_label": broker_label})
                    except Exception:
                        logger.warning("[ORDERS] account mode unavailable for %s", vendor)
                        problem = "Could not verify the selected account's trading mode"
                        problem_code = "account_unverified"
                parsed = parsed.model_copy(
                    update={"mode": mode, "approval_mode": OrderMode(approval_mode)}
                )
        judged_as = approval_mode or mode
        parent = await self._parent_of(vendor, parsed, action)
        may_ask_plans = (
            problem is None and approval_required and bool(stamp.get("preapproval"))
        )
        asking = {
            "user_id": self._user_id,
            "workspace_id": self._workspace_id,
            "server": stamp.get("server"),
            "action": action,
            "order": parsed,
            "parent_id": parent,
        }
        kept, unkept = order_rationale.Kept(), None
        # Nothing holds back a withdrawal, so nothing is read for one.
        if problem is None and action not in WITHDRAWING:
            try:
                kept = await self._rationale(message_id, tool_call_id, rationale, judged_as)
            except order_rationale.Refused as e:
                unkept = str(e)
        # Read outside the transaction, as the files are: a brokerage's answer
        # can take seconds.
        held = await self._held(asking) if may_ask_plans and problem is None else None
        # One transaction from what the user has set to the attempt it lets
        # out: a level, a switch or a plan changed in between, or another
        # order taking the same room in a plan, waits for this one.
        async with get_db_connection() as conn, conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await lock_order_approval(cur, self._user_id)
                connection = await get_catalog_server(
                    self._user_id, stamp.get("server") or "", conn=conn
                )
                levels = level_of(connection)
                if problem is None and levels.of(judged_as).blocks:
                    if problem := trading_disabled(action):
                        problem_code = TRADING_DISABLED
                rule = levels.rationale_of(judged_as)
                # A call already recorded keeps the rationale of its first pass, and
                # was held to the rule then: the user may have approved it since.
                if rule is RationaleRule.OFF or await find_attempt_id(
                    self._user_id, message_id, tool_call_id, conn=conn
                ):
                    kept = order_rationale.Kept()
                elif problem is None and unkept:
                    problem = unkept
                    problem_code = "rationale_refused"
                elif (
                    problem is None
                    and rule is RationaleRule.REQUIRED
                    and not kept.reason
                    and action in order_rationale.NEW_ORDERS
                ):
                    problem = order_rationale.REASON_REQUIRED
                    problem_code = "reason_required"
                said: Answer | None = None
                if (
                    problem is None
                    and may_ask_plans
                    and judged_as in inputs_from_row(connection).preapproval
                ):
                    said = await ask_plans(cur, **asking, held=held)
                if said is not None and said.miss is None:
                    approval_required = False
                    if rule is not RationaleRule.OFF and action not in WITHDRAWING:
                        kept = await self._under(cur, said.plan_id, kept)
            row = await insert_attempt(
                user_id=self._user_id,
                message_id=message_id,
                tool_call_id=tool_call_id,
                vendor=vendor,
                workspace_id=self._workspace_id,
                thread_id=self._thread_id,
                conversation_response_id=self._run_id,
                turn_index=self._turn_index,
                server=stamp.get("server"),
                tool=tool,
                action=action,
                mode=mode,
                account_ref=parsed.account_ref if parsed else None,
                args=redact_args(dict(args or {})),
                args_sha256=_sha256_of(args),
                order=parsed.to_json() if parsed else None,
                approval_required=approval_required,
                status=(
                    AttemptStatus.PROPOSED
                    if approval_required or problem
                    else AttemptStatus.APPROVED
                ),
                parent_attempt_id=parent,
                plan_id=said.plan_id if said and said.miss is None else None,
                plan=said.to_json() if said else None,
                rationale=kept.to_json(),
                conn=conn,
            )
            # Written first and refused after, so the call still has the attempt
            # it is settled by: an order the card could show one way and the
            # vendor run another is never put to the user, and its execution
            # finds it refused. In the one transaction, so no replay meets it
            # waiting. A row a resume finds already decided is left alone.
            refused = problem and await refuse_attempt(
                str(row["attempt_id"]),
                f"{REFUSAL_PREFIX} {problem}. The order was not sent.",
                code=problem_code,
                conn=conn,
            )
        if refused:
            refusals.refused(
                logger, "orders.arguments",
                "[ORDERS] brokerage %s tool %r: attempt %s refused before approval: %s",
                vendor, tool, refused["attempt_id"], problem,
                key=(self._user_id, vendor, tool),
            )
        attempt = attempt_row_to_response(refused or row)
        return Proposed(
            attempt_id=attempt.attempt_id,
            # Off the row the insert returned, never a second read: the
            # conflict arm answers with the attempt already there, so a resume
            # sees whatever verdict the first pass wrote.
            awaiting_decision=(
                attempt.approval_required
                and attempt.status == AttemptStatus.PROPOSED
            ),
            summary=order_summary(attempt),
        )

    async def _rationale(
        self, message_id: str, tool_call_id: str, rationale: Any, mode: Any
    ) -> order_rationale.Kept:
        """What the order rests on, its files copied. Nothing is copied for a
        call already recorded, nor where the user turned rationales off."""
        sent = order_rationale.parse(rationale)
        if not (sent.files or sent.plan_id):
            return order_rationale.Kept(sent.reason)
        if (await current_levels(self._user_id)).rationale_of(mode) is RationaleRule.OFF:
            return order_rationale.Kept()
        if await self.find(message_id, tool_call_id):
            return order_rationale.Kept()
        return await order_rationale.keep(
            sent,
            user_id=self._user_id,
            workspace_id=self._workspace_id,
            runs_in=self._runs_in,
        )

    @staticmethod
    async def _under(cur, plan_id: str, kept: order_rationale.Kept) -> order_rationale.Kept:
        """``kept`` with the plan that let the order out, unless the agent
        named another: that one is why, and ``plan_id`` still says which let it."""
        if kept.plan and kept.plan["plan_id"] != plan_id:
            return kept
        row = await plan_row(cur, plan_id)
        return replace(kept, plan=order_rationale.of_plan(row)) if row else kept

    async def _held(self, asking: Mapping[str, Any]) -> Held | None:
        """What the account holds of what this order sells, read from the
        brokerage only where a plan covers the order in every other way. None
        where it cannot be told, which leaves the order to the user."""
        from src.server.services.orders.status_read import Unreachable, status_reader

        order, server = asking["order"], asking["server"]
        # A change does not name its side; what it changes does.
        if order is None or not server or (
            order.side != "sell" and asking["action"] != OrderAction.REPLACE
        ):
            return None
        async with get_db_connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                said = await ask_plans(cur, **asking)
                if said is None or said.sells is None:
                    return None
                await cur.execute("SELECT clock_timestamp() AS now")
                asked_at = (await cur.fetchone())["now"]
        try:
            reader = await status_reader(self._user_id, server, reader="holdings")
            if isinstance(reader, Unreachable) or reader.vendor != order.vendor:
                return None
            query = reader.adapter.holdings_query(said.sells)
            if query is None:
                return None
            # One that fails ends the other, which nobody is left to wait for.
            async with asyncio.timeout(_HOLDINGS_WAIT_S), asyncio.TaskGroup() as reads:
                body = reads.create_task(reader.read_body(query))
                resting = reads.create_task(self._resting(reader, order, said.sells))
            free = reader.adapter.free_to_sell(said.sells, body.result())
        except Exception:
            logger.warning(
                "[ORDERS] %s: could not read what the account holds", order.vendor,
                exc_info=True,
            )
            return None
        return None if free is None else Held(free, asked_at, resting.result())

    @staticmethod
    async def _resting(
        reader: StatusReader, order: BrokerOrder, stands: BrokerOrder
    ) -> Decimal | None:
        """The size of the order ``order`` changes, as the brokerage lists it
        open; None for one that changes nothing."""
        if not order.target_ref:
            return None
        query = reader.adapter.status_query(stands, vendor_order_id=order.target_ref)
        if query is None:
            return None
        async with reader.client() as client:
            listed = (await reader.read(client, query)).orders
        return next(
            (
                o.qty
                for o in listed
                if o.vendor_order_id == order.target_ref
                and o.outcome.status not in TERMINAL_STATUSES
            ),
            None,
        )

    async def _verified_account(
        self, vendor: str, server: str | None, account_ref: str
    ) -> tuple[OrderMode, str | None]:
        from src.server.services.orders.status_read import Unreachable, status_reader

        if not server:
            raise ValueError("Missing order connection")
        reader = await status_reader(self._user_id, server, reader="approval")
        if isinstance(reader, Unreachable) or reader.vendor != vendor:
            raise ValueError("Account connection unavailable")
        mode, broker_label = await reader.adapter.resolve_account(account_ref, reader.read_body)
        if mode not in (OrderMode.PAPER, OrderMode.LIVE):
            raise ValueError("Unsupported execution mode")
        return OrderMode(mode), broker_label

    async def _parent_of(
        self, vendor: str, parsed: BrokerOrder | None, action: Any
    ) -> str | None:
        """The attempt that placed the order this call acts on, if we placed it.

        A cancel, a replace or a confirm names a vendor order id; when that id
        belongs to one of this user's own attempts, the two rows are one
        order's history and the ledger says so. A confirm may instead name the
        confirmation a vendor asked for, which no order id carries: then the
        parent is the attempt whose answer raised it, resolved to the call that
        started the chain. Never fatal: an amend nobody can link is still a
        valid attempt.
        """
        target = (parsed.target_ref or "").strip() if parsed else ""
        if not parsed or not target:
            return None
        try:
            parent = await latest_attempt_for_vendor_order(
                self._user_id,
                vendor,
                target,
                account_ref=parsed.account_ref,
                # A confirm releases its parent, and the placement of an order
                # since changed has ended.
                follow_changes=action != OrderAction.CONFIRM,
            )
            if parent is None and action == OrderAction.CONFIRM:
                parent = await latest_attempt_for_confirm_token(
                    self._user_id, vendor, target, account_ref=parsed.account_ref
                )
            return parent
        except Exception:
            logger.warning(
                "[ORDERS] %s: could not look up the attempt behind %s",
                vendor,
                target,
                exc_info=True,
            )
            return None

    def _parse_request(
        self, vendor: str, tool: str, args: Mapping[str, Any]
    ) -> BrokerOrder | None:
        """The normalized order, or None. Never fatal.

        A vendor we have no adapter for, or a shape one has not met, still
        produces an attempt: the row's job is to authorize an execution, and it
        can do that with the arguments alone.
        """
        adapter = adapter_for(vendor)
        if adapter is None:
            return None
        try:
            return adapter.parse_request(tool, dict(args or {}))
        except Exception:
            logger.warning(
                "[ORDERS] %s/%s: could not parse the order request", vendor, tool,
                exc_info=True,
            )
            return None

    async def decide(
        self, attempt_id: str, decision: str, message: str | None
    ) -> dict[str, Any] | None:
        row = await decide_attempt(attempt_id, decision, message)
        if row is None:
            # Guarded out: another pass, or another worker, already answered.
            logger.info(
                "[ORDERS] attempt %s was already decided; %r ignored",
                attempt_id,
                decision,
            )
            return None
        return receipt_from_attempt(attempt_row_to_response(row))

    async def refuse(
        self, attempt_id: str, reason: str, *, code: str | None = None
    ) -> dict[str, Any] | None:
        row = await refuse_attempt(attempt_id, reason, code=code)
        if row is None:
            return None
        return receipt_from_attempt(attempt_row_to_response(row))

    async def abandon(self, message_id: str, tool_call_id: str) -> None:
        await refuse_cut_off_proposal(self._user_id, message_id, tool_call_id)

    # -- execution -----------------------------------------------------------

    async def find(self, message_id: str, tool_call_id: str) -> str | None:
        return await find_attempt_id(self._user_id, message_id, tool_call_id)

    async def consume(self, attempt_id: str) -> ExecutionGrant | Refusal:
        row = await consume_attempt(attempt_id)
        if row is None:
            found = await get_attempt(attempt_id)
            if found is None:
                return Refusal("this order has no attempt on record")
            failure = found.get("failure")
            if found.get("status") == AttemptStatus.REFUSED.value and isinstance(
                failure, Mapping
            ) and failure.get("message"):
                # Refused before anyone was asked: the reason is what the
                # model needs to send a call that can be shown. Stored with
                # the outcome's ``REFUSAL_PREFIX``, which the governance
                # layer writes itself in front of every reason.
                return Refusal(
                    str(failure["message"]).removeprefix(REFUSAL_PREFIX).strip(),
                    receipt_from_attempt(attempt_row_to_response(found)),
                )
            return Refusal(
                "this order is not approved for execution "
                f"(it is {found.get('status')}); a retry needs a new order",
                receipt_from_attempt(attempt_row_to_response(found)),
                user_replied=found.get("status") == AttemptStatus.REJECTED_BY_USER.value,
            )
        try:
            token = mint_execution_token(
                EGRESS_RELAY_SECRET or "",
                attempt_id=str(row["attempt_id"]),
                tool_call_id=str(row["tool_call_id"]),
                tool=str(row.get("tool") or ""),
                args_sha256=row.get("args_sha256"),
            )
        except ExecutionTokenError as e:
            refusals.refused(
                logger, "orders.execution_token",
                "[ORDERS] brokerage %s tool %r: attempt %s cannot be authorized "
                "for execution: %s; set EGRESS_RELAY_SECRET (at least 32 bytes)",
                row.get("vendor"), row.get("tool"), attempt_id, e,
                key="EGRESS_RELAY_SECRET",
            )
            # The attempt is spent either way: leaving it in ``submitting``
            # would make a call that never left the host look in flight.
            settled = await complete_attempt(
                attempt_id,
                OrderOutcome(
                    status=AttemptStatus.FAILED,
                    failure=Failure(
                        kind="transport", code="execution_unavailable", message=str(e)
                    ),
                ),
            )
            return Refusal(
                f"this order cannot be authorized for execution: {e}",
                None
                if settled is None
                else receipt_from_attempt(attempt_row_to_response(settled)),
            )
        return ExecutionGrant(token=token)

    async def complete(
        self, attempt_id: str, result: ToolMessage, declined: Sequence[str] = ()
    ) -> Settled:
        try:
            row = await get_attempt(attempt_id)
            if row is None:
                return Settled()
            outcome = (
                _declined_question(declined)
                if declined and getattr(result, "status", None) == "error"
                else self._outcome(row, result)
            )
            if _lost_after_dispatch(row, outcome):
                outcome = outcome.model_copy(
                    update={"status": AttemptStatus.UNKNOWN}
                )
            if outcome.status == AttemptStatus.FILLED and outcome.vendor_order_id:
                outcome = await self._immediate_fill(row, outcome)
            sha256, _, _ = fingerprint_result(result.content)
            settled = await complete_attempt(attempt_id, outcome, sha256)
            if settled is None:
                return Settled()
            # The settled row, not the answer: the completing write is what
            # merged this outcome with whatever a status read had already put
            # on the row, and only the vendor's own word for the state has no
            # column to come back from.
            receipt = receipt_from_attempt(
                attempt_row_to_response(settled), raw_status=outcome.raw_status
            )
        except Exception:
            # A row left in ``submitting`` is the honest state for an answer we
            # could not record; reconciliation settles it from the vendor.
            logger.warning(
                "[ORDERS] attempt %s: could not record the outcome",
                attempt_id,
                exc_info=True,
            )
            return Settled()
        note, wakeup = await self._placed(settled)
        note = "\n".join(line for line in (note, await self._plan_line(settled)) if line)
        if wakeup is not None:
            # Beside the receipt, so the client refreshes the conversation's
            # wakeups the way a schedule_wakeup result makes it.
            receipt[ORDER_WAKEUP_KEY] = {"short_id": wakeup.get("short_id")}
        return Settled(receipt, note or None)

    async def _plan_line(self, settled: Mapping[str, Any]) -> str | None:
        """What the user's plans had to do with an order that went out: the
        agent is not shown the card, so without this it cannot tell the user
        whether they were asked, or see what its plan has left."""
        plan = settled.get("plan")
        if not isinstance(plan, Mapping):
            return None
        name = plan.get("name")
        if miss := plan.get("miss"):
            return (
                f'Outside the trading plan "{name}" ({miss_words(miss)}), '
                "so the user approved it on its own."
            )
        left = None
        try:
            if found := await plan_left(str(settled["plan_id"])):
                left = left_words(*found)
        except Exception:
            logger.warning("[PLANS] could not total %s", settled["plan_id"], exc_info=True)
        return f'Sent under the trading plan "{name}"' + (f"; {left}." if left else ".")

    async def _immediate_fill(self, row: Mapping[str, Any], outcome: OrderOutcome) -> OrderOutcome:
        """Terminal replies will never enter the reconciliation sweep."""
        from src.server.services.orders.status_read import Unreachable, status_reader

        data = row.get("order_json") or {}
        if not data.get("submission_id") or not row.get("server"):
            return outcome
        try:
            async with asyncio.timeout(5):
                order = BrokerOrder.from_json(data)
                reader = await status_reader(self._user_id, row["server"], reader="reconcile")
                if isinstance(reader, Unreachable) or reader.vendor != row.get("vendor"):
                    return outcome
                query = reader.adapter.status_query(order, vendor_order_id=outcome.vendor_order_id)
                if query is None:
                    return outcome
                submission = SubmissionStatus(order.account_ref, order.submission_id, outcome)
                enriched = await reader.adapter.enrich_submission(query, submission, reader.read_body)
                if enriched.status == outcome.status and enriched.vendor_order_id == outcome.vendor_order_id:
                    return enriched
        except Exception:
            logger.warning("[ORDERS] immediate fill details unavailable", exc_info=True)
        return outcome

    async def _placed(
        self, settled: Mapping[str, Any]
    ) -> tuple[str | None, dict[str, Any] | None]:
        """The line a placement's result ends with, and the wakeup it set."""
        try:
            return await placed_note(
                settled, user_id=self._user_id, thread_id=self._thread_id
            )
        except Exception:
            # The order is recorded either way; a missing line only costs the
            # model the ledger's word for it.
            logger.warning(
                "[ORDERS] attempt %s: no placement note",
                settled.get("attempt_id"),
                exc_info=True,
            )
            return None, None

    @staticmethod
    def _outcome(row: Mapping[str, Any], result: ToolMessage) -> OrderOutcome:
        """The vendor's answer through its own adapter, or an honest unknown."""
        vendor = str(row.get("vendor") or "")
        tool = str(row.get("tool") or "")
        status = getattr(result, "status", "success") or "success"
        adapter = adapter_for(vendor)
        if adapter is None:
            settled = pre_vendor_outcome(result.content, tool_status=status)
            return settled or OrderOutcome(status=AttemptStatus.UNKNOWN)
        request = None
        order = row.get("order_json")
        if isinstance(order, Mapping):
            try:
                request = BrokerOrder.from_json(order)
            except Exception:
                request = None
        try:
            return adapter.parse_result(
                tool, result.content, tool_status=status, request=request
            )
        except Exception:
            logger.warning(
                "[ORDERS] %s/%s: could not parse the order result",
                vendor,
                tool,
                exc_info=True,
            )
            return OrderOutcome(status=AttemptStatus.UNKNOWN)


def _declined_question(declined: Sequence[str]) -> OrderOutcome:
    """A call the vendor refused after asking something it was told no to.

    The vendor runs nothing it is told no about, so the order did not reach
    the market, and filing it as unknown would hand the sweep a row it can
    only match against an order the user placed themselves.
    """
    return OrderOutcome(
        status=AttemptStatus.REFUSED,
        failure=Failure(
            kind="policy",
            code="vendor_question_declined",
            message=(
                "the brokerage asked something mid-order that the user's approval "
                f"did not cover ({declined[0]!r}); it was answered no, so the order "
                "was not placed. Ask the user how to proceed."
            ),
        ),
    )


def _lost_after_dispatch(row: Mapping[str, Any], outcome: OrderOutcome) -> bool:
    """A transport failure on a frame the relay had already let out.

    ``failed`` is terminal and says the order never reached the vendor. A
    timeout or a dropped connection after the relay claimed the dispatch
    cannot say that: the vendor may hold the order. Such an answer is kept as
    the failure it was but filed under ``unknown``, which the reconciliation
    sweep resolves from the vendor's own list. A frame with no claim never
    left, so its failure stands.
    """
    failure = outcome.failure
    return (
        outcome.status is AttemptStatus.FAILED
        and failure is not None
        and failure.kind == "transport"
        and row.get("dispatched_at") is not None
    )
