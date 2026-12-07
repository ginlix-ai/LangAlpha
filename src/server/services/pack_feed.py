"""A pack's own events on a user's feed."""

from __future__ import annotations

from typing import Any

from src.packs import load_packs
from src.server.ports.thread_lifecycle_feed import build_pack_event, publish_user_event


async def publish_pack_event(user_id: str, pack: str, name: str, /, **fields: Any) -> None:
    """Publish the event ``<pack>.<name>`` with ``fields`` to ``user_id``'s
    open tabs.

    Best-effort, as the thread events are: a lost publish is logged and not
    raised, so the caller's change stands either way. Only a running pack
    publishes, so a type on the wire always has an owner the deployment runs.
    The parameters are positional, so a pack's field may share their names.
    """
    if pack not in {running.name for running in load_packs()}:
        raise ValueError(f"{pack!r} is not a pack this deployment runs")
    await publish_user_event(user_id, build_pack_event(pack, name, fields))
