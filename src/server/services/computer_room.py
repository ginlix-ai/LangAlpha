"""Whether a computer has the disk for the workspaces going to it.

Asked before a rebuild onto another disk and before a move. A restore places
what it can, so a computer too small for a workspace would drop files from it
without a word.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Optional

from src.server.database.computer import get_computer
from src.server.database.workspace_file import get_backed_up_sizes
from src.server.services.computer_disk import NOTICE_FREE_BYTES, disk_from_row
from src.server.services.persistence.transfer import PULL_MAX_INFLIGHT_BYTES

GIB = 1024**3

# Disk a restored workspace needs besides its own files, measured on fresh
# sandboxes of every tier. The image lives in read-only layers the tier's disk
# does not pay for, so the writable layer starts at a few MiB. A restore then
# stages up to PULL_MAX_INFLIGHT_BYTES of pack chunks beside the files it has
# already written, and the agent needs room to work once it runs. Each
# project restores lazily on its own first start, under its own lock, so two
# projects opened together stage at once: the machine's allowance carries one
# staging window per project.
_SANDBOX_BASELINE_BYTES = 16 * 1024**2
_WORKING_HEADROOM_BYTES = 512 * 1024**2
_DISK_SYSTEM_RESERVE_BYTES = (
    _SANDBOX_BASELINE_BYTES + PULL_MAX_INFLIGHT_BYTES + _WORKING_HEADROOM_BYTES
)


@dataclass(frozen=True)
class Room:
    needs_bytes: int
    has_bytes: int

    @property
    def short(self) -> bool:
        return self.needs_bytes > self.has_bytes


def disk_needed(sizes: Sequence[int]) -> int:
    """The disk a computer needs to hold projects of these backed-up sizes and
    work on: each project's restore stages at most its own size, never a whole
    window, and the base reserve already holds one window."""
    staged = sorted(min(PULL_MAX_INFLIGHT_BYTES, s) for s in sizes)
    return sum(sizes) + _DISK_SYSTEM_RESERVE_BYTES + sum(staged[:-1])


def disk_needed_beside(sizes: Sequence[int]) -> int:
    """The free disk a computer already in use needs to take projects of these
    sizes. They are laid one at a time, so one staging window is enough, and
    the computer is left out of its low-disk warning."""
    return sum(sizes) + min(PULL_MAX_INFLIGHT_BYTES, max(sizes, default=0)) + NOTICE_FREE_BYTES


async def room_on(
    computer_id: str, workspace_ids: Sequence[str]
) -> Optional[Room]:
    """The room on a computer that is there for these workspaces' backed-up
    files; None while its free disk is not known."""
    computer = await get_computer(computer_id)
    disk = disk_from_row(computer) if computer else None
    if disk is None:
        return None
    sizes = await get_backed_up_sizes(list(workspace_ids))
    return Room(disk_needed_beside(sizes), disk.free_bytes)
