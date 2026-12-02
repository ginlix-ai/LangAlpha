"""Taking what a handed-off command's job left in its outbox."""

from src.server.services.commands.outbox import CommandOutboxTaker as CommandOutboxTaker
from src.server.services.commands.outbox import OutboxStore as OutboxStore

__all__ = ["CommandOutboxTaker", "OutboxStore"]
