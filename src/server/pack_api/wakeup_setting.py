"""Arming a wakeup a turn sets: the row it writes, the limit on a thread's
pending ones, and the refusal a bad entry gets.

``list_pending`` returns rows keyed by the wakeups table's columns, which are
contract as ``wakeup_rows`` says.
"""

from src.server.database.wakeups.arm import WakeupSpec as WakeupSpec
from src.server.database.wakeups.read import list_pending as list_pending
from src.tools.wakeups.schedule import MAX_PENDING as MAX_PENDING
from src.tools.wakeups.schedule import Refused as Refused

__all__ = ["MAX_PENDING", "Refused", "WakeupSpec", "list_pending"]
