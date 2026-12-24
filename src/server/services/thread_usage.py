"""A thread's usage breakdown, mapped from the groups the database sums."""

import asyncio
from collections.abc import Mapping
from typing import Any

from src.config.env import USD_TO_CREDITS_RATE
from src.server.database.conversation.usage import (
    ThreadUsageBreakdown,
    get_thread_usage_breakdown,
)
from src.server.database.metered_vendor_calls import job_counts_of_thread
from src.server.models.thread_usage import (
    ThreadUsageModel,
    ThreadUsageResponse,
    ThreadUsageService,
    ThreadUsageSubagent,
    ThreadUsageTokens,
    ThreadUsageTools,
    ThreadUsageVendor,
    ThreadUsageVendorCall,
)
from src.server.services.egress.platform_accounts import platform_accounts
from src.server.services.infrastructure_costs import service_name
from src.server.services.metered_charges import PAID_DATA_CALLS

#: A paid-data service name (what its rows count) -> (vendor, label).
VendorNames = Mapping[str, tuple[str, str]]


def shape_thread_usage(
    thread_id: str,
    breakdown: ThreadUsageBreakdown,
    job_counts: list[dict[str, Any]],
    credits_per_usd: float,
    vendors: VendorNames,
) -> ThreadUsageResponse:
    """``job_counts`` is the relay ledger's ``job_counts_of_thread``."""
    return ThreadUsageResponse(
        thread_id=thread_id,
        tokens=ThreadUsageTokens(**breakdown["tokens"]),
        charged_credits=breakdown["charged_credits"],
        model_credits=breakdown["model_credits"],
        list_value_usd=breakdown["list_value_usd"],
        credits_per_usd=credits_per_usd,
        models=[ThreadUsageModel(**m) for m in breakdown["models"]],
        tools=ThreadUsageTools(
            charged_credits=breakdown["tool_credits"],
            services=[ThreadUsageService(**s) for s in breakdown["services"]],
        ),
        data_calls=_data_calls(breakdown["paid_services"], job_counts, vendors),
        subagents=[ThreadUsageSubagent(**s) for s in breakdown["subagents"]],
    )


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
        entry(c["vendor"], labels.get(c["vendor"], c["vendor"])).calls.append(
            ThreadUsageVendorCall(tool=c["tool"], count=c["count"])
        )
    return sorted(by_vendor.values(), key=lambda v: (-v.charged_credits, v.vendor))


def vendor_names() -> dict[str, tuple[str, str]]:
    """Each metered vendor by the service name its rows count its meter's
    tracking unit under."""
    return {
        service_name(a.meter.tracking): (a.meter.vendor, a.meter.label)
        for a in platform_accounts().values()
    }


async def read_thread_usage(thread_id: str, caller: str) -> ThreadUsageResponse:
    """``caller``'s view of the thread: every member's tokens, and only
    their own costs, payers and tool and data calls."""
    breakdown, job_counts = await asyncio.gather(
        get_thread_usage_breakdown(thread_id, caller=caller, paid_data_verb=PAID_DATA_CALLS),
        job_counts_of_thread(thread_id, caller),
    )
    return shape_thread_usage(
        thread_id, breakdown, job_counts, USD_TO_CREDITS_RATE, vendor_names()
    )
