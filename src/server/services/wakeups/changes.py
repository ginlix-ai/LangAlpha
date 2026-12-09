"""Tell the running kinds that a thread's wakeups changed.

Each pack kind that watches something per thread names a ``changed`` hook
(``src.tools.wakeups.kinds``); a kind whose pack does not run is told
nothing, since nothing here watches its rows. Best effort, as every such
hint is: a watcher's timed reload is what any change is guaranteed to reach,
and a fire on a row that is no longer armed is refused by its own guard.
"""

import logging

from src.tools.wakeups import kinds

logger = logging.getLogger(__name__)


async def wakeups_changed(thread_id: str) -> None:
    """Each running kind's hook once, a failure in one leaving the rest."""
    for hook in kinds.changed_hooks():
        try:
            await hook(thread_id)
        except Exception:
            logger.debug("[Wakeups] changed hint not sent thread_id=%s", thread_id, exc_info=True)
