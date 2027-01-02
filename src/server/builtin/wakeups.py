"""Wakeups: the later turns the agent sets itself, delivered when they
fire."""

from __future__ import annotations

from src.packs import Pack, ServerPart


def _deliveries() -> None:
    from src.server.services.wakeups import check_job, delivery

    delivery.register_wakeup_executors()
    check_job.register_check_executor()


PACK = Pack(name="server.wakeups", server=ServerPart(outbox_executors=(_deliveries,)))
