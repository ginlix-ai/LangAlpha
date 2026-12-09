"""A disk with room for every copy a test makes.

A copy keeps a reserve free, a tenth of the disk (``room_for`` in
``tree_runtime``), and reads the disk it runs on to see whether it fits. On a
developer's laptop that is a large, mostly full disk: under a tenth free, every
copy refused and the tests went red on that machine alone. Here the disk is
100 GiB with 90 free; a case about running out of room says so itself.
"""

from __future__ import annotations

import inspect
import os


def _roomy_disk(statvfs):
    import os as _os

    def roomy(path):
        st = statvfs(path)
        total, free = (100 << 30) // st.f_frsize, (90 << 30) // st.f_frsize
        return _os.statvfs_result(st[:2] + (total, free, free) + st[5:])

    return roomy


def pin(monkeypatch) -> None:
    """Pin the roomy disk for this process."""
    monkeypatch.setattr(os, "statvfs", _roomy_disk(os.statvfs))


#: The same disk for a script run in a subprocess: source run ahead of it.
PREFIX = inspect.getsource(_roomy_disk) + "import os as _os\n_os.statvfs = _roomy_disk(_os.statvfs)\n"
