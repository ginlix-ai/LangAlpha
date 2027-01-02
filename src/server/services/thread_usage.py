"""A thread's usage breakdown, and a bot's over all its threads, mapped from
the groups the database sums."""

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any, Optional

from src.config.env import USD_TO_CREDITS_RATE
from src.server.database import bots as bots_db
from src.server.database.computer_runs import get_thread_computer_time
from src.server.database.conversation.usage import (
    ThreadUsageBreakdown,
    get_thread_usage_breakdown,
)
from src.server.database.metered_vendor_calls import job_counts_of_threads
from src.server.models.thread_usage import (
    BOT_THREADS_DEFAULT,
    BotUsageConversation,
    BotUsageDeleted,
    BotUsageResponse,
    BotUsageSort,
    BotUsageThread,
    BotUsageWork,
    ThreadUsageComputer,
    ThreadUsageModel,
    ThreadUsageResponse,
    ThreadUsageService,
    ThreadUsageSubagent,
    ThreadUsageTokens,
    ThreadUsageTools,
    ThreadUsageVendor,
    ThreadUsageVendorCall,
    UsageShare,
    UsageTotals,
    WebCallKind,
)
from src.server.services.egress.platform_accounts import platform_accounts
from src.server.services.infrastructure_costs import service_name
from src.server.services.metered_charges import PAID_DATA_CALLS

#: A paid-data service name (what its rows count) -> (vendor, label).
VendorNames = Mapping[str, tuple[str, str]]


def shape_usage(
    breakdown: ThreadUsageBreakdown,
    job_counts: list[dict[str, Any]],
    computer_time: list[dict[str, Any]],
    credits_per_usd: float,
    vendors: VendorNames,
) -> UsageTotals:
    """``job_counts`` is the relay ledger's ``job_counts_of_threads``, and
    ``computer_time`` the run ledger's ``get_thread_computer_time``."""
    return UsageTotals(
        tokens=ThreadUsageTokens(**breakdown["tokens"]),
        charged_credits=breakdown["charged_credits"],
        model_credits=breakdown["model_credits"],
        list_value_usd=breakdown["list_value_usd"],
        credits_per_usd=credits_per_usd,
        models=[ThreadUsageModel(**m) for m in breakdown["models"]],
        tools=ThreadUsageTools(
            charged_credits=breakdown["tool_credits"],
            services=[
                ThreadUsageService(**s, kind=_web_call_kind(s["name"]))
                for s in breakdown["services"]
            ],
        ),
        data_calls=_data_calls(breakdown["paid_services"], job_counts, vendors),
        computers=[ThreadUsageComputer(**c) for c in computer_time],
    )


#: By the end of the service name a row counts (``<provider>_<capability>``).
_WEB_CALL_KINDS: dict[str, WebCallKind] = {
    "search": "search",
    "decide": "search",
    "images": "images",
    "fetch": "pages",
    "crawl": "pages",
    "map": "pages",
    "research": "research",
}


def _web_call_kind(service: str) -> WebCallKind:
    return _WEB_CALL_KINDS.get(service.rpartition("_")[2], "other")


def _data_calls(
    paid_services: list[dict[str, Any]],
    job_counts: list[dict[str, Any]],
    vendors: VendorNames,
) -> list[ThreadUsageVendor]:
    """Paid data calls by vendor: what their rows charged, keyed by the
    service each row counts, joined to the ledger's calls by vendor."""
    by_vendor: dict[str, ThreadUsageVendor] = {}

    def entry(vendor: str, label: str) -> ThreadUsageVendor:
        return by_vendor.setdefault(
            vendor,
            ThreadUsageVendor(vendor=vendor, label=label, units=0, charged_credits=0.0, calls=[]),
        )

    labels = dict(vendors.values())
    for s in paid_services:
        v = entry(*vendors.get(s["name"], (s["name"], s["name"])))
        v.units += s["units"]
        v.charged_credits = round(v.charged_credits + s["credits"], 6)
    for c in job_counts:
        site, dot, _ = c["tool"].partition(".")
        entry(c["vendor"], labels.get(c["vendor"], c["vendor"])).calls.append(
            ThreadUsageVendorCall(
                tool=c["tool"], site=site if dot else None, count=c["count"]
            )
        )
    return sorted(by_vendor.values(), key=lambda v: (-v.charged_credits, v.vendor))


def vendor_names() -> dict[str, tuple[str, str]]:
    """Each metered vendor by the service name its rows count its meter's
    tracking unit under."""
    return {
        service_name(a.meter.tracking): (a.meter.vendor, a.meter.label)
        for a in platform_accounts().values()
    }


async def _read(
    thread_ids: Sequence[str], caller: str
) -> tuple[UsageTotals, ThreadUsageBreakdown]:
    breakdown, job_counts, computer_time = await asyncio.gather(
        get_thread_usage_breakdown(thread_ids, caller=caller, paid_data_verb=PAID_DATA_CALLS),
        job_counts_of_threads(thread_ids, caller),
        get_thread_computer_time(thread_ids),
    )
    totals = shape_usage(
        breakdown, job_counts, computer_time, USD_TO_CREDITS_RATE, vendor_names()
    )
    return totals, breakdown


async def read_thread_usage(thread_id: str, caller: str) -> ThreadUsageResponse:
    """``caller``'s view of the thread: every member's tokens and
    computer time, and only their own costs, payers and tool and data calls."""
    totals, breakdown = await _read([thread_id], caller)
    return ThreadUsageResponse(
        **dict(totals),
        thread_id=thread_id,
        subagents=[ThreadUsageSubagent(**s) for s in breakdown["subagents"]],
    )


async def read_bot_usage(
    bot_id: str,
    owner: str,
    *,
    sort: BotUsageSort = "tokens",
    limit: int = BOT_THREADS_DEFAULT,
) -> Optional[BotUsageResponse]:
    """All the person's bot has used, over its conversation and the threads it
    handed work to; None when they have no such bot. The order and limit are of
    the threads named, and change none of the sums."""
    found = await bots_db.usage_threads(bot_id, owner)
    if found is None:
        return None
    totals, breakdown = await _read(
        [*(t["thread_id"] for t in found.threads), *found.deleted], owner
    )
    return shape_bot_usage(
        bot_id, found, totals, breakdown["threads"], sort=sort, limit=limit
    )


def shape_bot_usage(
    bot_id: str,
    found: bots_db.BotUsageThreads,
    totals: UsageTotals,
    shares: list[dict[str, Any]],
    *,
    sort: BotUsageSort,
    limit: int,
) -> BotUsageResponse:
    """``shares`` are what each of the threads ``found`` used, a thread with no
    usage yet left out."""
    name, threads, deleted_ids = found
    used = {s["thread_id"]: UsageShare(**s) for s in shares}
    last_at = {s["thread_id"]: s["last_at"] for s in shares}

    def share(thread_id: Optional[str]) -> dict[str, Any]:
        return dict(used.get(thread_id) or _sum([]))

    conversation = next((t["thread_id"] for t in threads if t["is_conversation"]), None)
    work = [
        BotUsageThread(
            thread_id=t["thread_id"], title=t["title"], created_at=t["created_at"],
            last_at=last_at.get(t["thread_id"]), can_open=t["can_open"],
            **share(t["thread_id"]),
        )
        for t in threads if not t["is_conversation"]
    ]
    deleted = BotUsageDeleted(
        **dict(_sum([used[i] for i in deleted_ids if i in used])), thread_count=len(deleted_ids)
    )
    if sort == "recent":
        work.sort(key=lambda t: t.last_at or t.created_at, reverse=True)
    else:
        work.sort(key=lambda t: (t.tokens, t.created_at), reverse=True)
    return BotUsageResponse(
        **dict(totals),
        bot_id=bot_id,
        name=name,
        conversation=BotUsageConversation(thread_id=conversation, **share(conversation)),
        handed_off=BotUsageWork(
            **dict(_sum([*work, deleted])),
            thread_count=len(work) + deleted.thread_count,
            threads=work[:limit],
            deleted=deleted,
        ),
    )


def _sum(shares: Sequence[UsageShare]) -> UsageShare:
    return UsageShare(
        tokens=sum(s.tokens for s in shares),
        charged_credits=round(sum(s.charged_credits for s in shares), 6),
        own_value_usd=round(sum(s.own_value_usd for s in shares), 6),
        billing_types=sorted({b for s in shares for b in s.billing_types}),
    )
