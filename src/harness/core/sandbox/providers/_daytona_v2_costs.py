"""Daytona's bill for one sandbox, added up by the clock hour.

The bill has two lists: five-minute ``windows`` while the sandbox ran, and
hourly ``storage_periods`` while it was stopped, one for each way it was kept.
Amounts are US cents at list price, and CPU is in physical cores.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from harness.core.sandbox.providers.daytona_v2_runtime import VCPU_PER_CORE
from harness.core.sandbox.runtime import SandboxCostHour

# How a stopped sandbox is billed: with its memory, or its disk alone.
_KEPT = {"sandbox_paused": "paused", "sandbox_stopped": "stopped"}


def cost_hours(bill: Mapping[str, Any]) -> list[SandboxCostHour]:
    """The bill's hours that cost or used anything, oldest first."""
    hours: dict[datetime, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    unpriced: set[datetime] = set()

    for window in bill["windows"]:
        at = _hour(window["window_start"])
        used, cents, into = window["usage"], window["list_cents"], hours[at]
        into["running_seconds"] += used["duration_seconds"]
        into["vcpu_seconds"] += used["billable_cpu_core_seconds"] * VCPU_PER_CORE
        into["memory_gib_seconds"] += used["billable_mem_gib_seconds"]
        into["usd_cpu"] += cents["cpu"] / 100
        into["usd_memory"] += cents["mem"] / 100
        into["usd_disk"] += cents["disk"] / 100
        rest = cents["total"] - cents["cpu"] - cents["mem"] - cents["disk"]
        # Adding floats leaves a trace that is no charge.
        into["usd_other"] += rest / 100 if abs(rest) > 1e-9 else 0.0
        if not window["priced"]:
            unpriced.add(at)

    for period in bill["storage_periods"]:
        into, kept = hours[_hour(period["period_start"])], _KEPT.get(period["kind"])
        if kept is None:
            into["usd_other"] += period["list_cents"] / 100
        else:
            into[f"{kept}_gib_seconds"] += period["storage_gib_seconds"]
            into[f"usd_{kept}"] += period["list_cents"] / 100

    return [
        SandboxCostHour(hour=at, priced=at not in unpriced, **parts)
        for at, parts in sorted(hours.items())
        if any(parts.values())
    ]


def _hour(at: str) -> datetime:
    return datetime.fromisoformat(at).replace(minute=0, second=0, microsecond=0)
