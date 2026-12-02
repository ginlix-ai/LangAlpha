"""The chart layers a handed-off command's job published, as its finalize
stores them (``src.server.services.commands.outbox``)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

from src.tools.chart_annotation.layers import Staged, stage_outbox

if TYPE_CHECKING:
    from collections.abc import Sequence

    from harness.core.sandbox.jobs.protocol import Outbox
    from src.server.models.chart_layer import CommandOutbox, PublishedLayer
    from src.server.services.commands.outbox import OutboxStore


@dataclass(frozen=True)
class StagedLayers:
    """A job's layers validated (``staged``) and as the finalize stores them
    (``command_outbox``)."""

    staged: Staged
    command_outbox: CommandOutbox
    label: ClassVar[str] = "chart layers"

    @property
    def report(self) -> str | None:
        return self.command_outbox.report

    @property
    def entries(self) -> Sequence[PublishedLayer] | None:
        return self.command_outbox.layers

    @property
    def unsaved_report(self) -> str | None:
        return self.command_outbox.unsaved_report

    async def prepare(self) -> OutboxStore | None:
        from src.packs.finance.database.chart_annotation import encode_layers, insert_layers

        rows = await encode_layers(self.command_outbox.rows) if self.command_outbox.rows else []
        if not rows:
            return None

        async def store(conn: Any) -> None:
            await insert_layers(conn, rows)

        return store

    def emit(self) -> None:
        self.staged.emit()


class ChartLayerOutbox:
    async def stage(self, outbox: Outbox, workspace_id: str | None) -> StagedLayers | None:
        staged = await stage_outbox(outbox, workspace_id)
        held = staged.command_outbox()
        return None if held is None else StagedLayers(staged, held)
