"""Publishing the pack's own events on a user's feed, typed ``<pack>.<name>``."""

from src.server.services.pack_feed import publish_pack_event as publish_pack_event

__all__ = ["publish_pack_event"]
