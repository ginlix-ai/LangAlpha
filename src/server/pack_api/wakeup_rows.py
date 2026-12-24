"""Reading and selecting rows of the wakeups table: its columns, the values a
row holds, and the condition that picks the pending ones.

The column names these give a pack's SQL (``WAKEUP_COLUMNS``, ``cols``,
``pending_sql``, and the keys ``normalize`` converts) are contract, as the
names are: a pack's statement that names a renamed column fails when it runs,
not when it imports.
"""

from src.server.database.wakeups.contract import WAKEUP_COLUMNS as WAKEUP_COLUMNS
from src.server.database.wakeups.contract import as_datetime as as_datetime
from src.server.database.wakeups.contract import as_float as as_float
from src.server.database.wakeups.contract import cols as cols
from src.server.database.wakeups.contract import normalize as normalize
from src.server.database.wakeups.contract import pending_sql as pending_sql
from src.server.database.wakeups.contract import uuids as uuids

__all__ = [
    "WAKEUP_COLUMNS",
    "as_datetime",
    "as_float",
    "cols",
    "normalize",
    "pending_sql",
    "uuids",
]
