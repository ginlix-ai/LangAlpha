"""Background commands: Bash and code jobs handed off past the tool's wait,
followed to their end and reported back."""

from __future__ import annotations

from src.packs import Pack, ServerPart
from src.server.builtin._singleton import singleton


def _command_report_backs() -> None:
    from src.server.services.report_back import command

    command.register_outbox_executors()


PACK = Pack(
    name="server.commands",
    server=ServerPart(
        outbox_executors=(_command_report_backs,),
        services=(
            # Follows handed-off background commands to their end and keeps their
            # computers up while covered; claims on each command's row in Postgres
            # dedup it across workers.
            singleton("CommandWatcher", "src.server.services.commands.watcher"),
        ),
    ),
)
