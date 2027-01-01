"""What a machine of the user's own says of itself (its system and hardware),
kept for its details."""

from __future__ import annotations

import logging
from typing import Any

from harness.core.sandbox.providers.ssh import MACHINE_FACTS_SCRIPT, read_machine
from src.server.database.computer import record_machine_facts
from src.server.ports.thread_lifecycle_feed import publish_user_event
from src.server.services.ssh_computers import machine_config
from src.server.services.ssh_tunnel_status import HEALTH_EVENT

logger = logging.getLogger(__name__)


async def read_machine_facts(computer_id: str, runtime: Any) -> None:
    """Read them again. Only the Computers dialog reads them, so a failure
    keeps the last reading. A new one is announced, as a page that read the
    computer at the start's own event has the old."""
    try:
        model, machine = read_machine(
            await runtime.run_on_machine(MACHINE_FACTS_SCRIPT, timeout=30)
        )
        if machine:
            owner = await record_machine_facts(computer_id, machine_config(model, machine))
            if owner:
                await publish_user_event(owner, {"type": HEALTH_EVENT})
    except Exception as e:  # noqa: BLE001 - display data, never worth what it follows
        logger.info(f"Could not read the machine facts of computer {computer_id}: {e}")
