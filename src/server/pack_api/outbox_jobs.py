"""The pack's own jobs on the hook outbox: the executor a job type runs, the
job written on the caller's transaction, and the wake once it commits.

A pack registers its executors from ``ServerPart.outbox_executors``, which the
server calls on every worker before the drainer starts. An executor may run a
job more than once, since its effect lands before the ack.
"""

from src.server.database.runs.hook_jobs import HookJob as HookJob
from src.server.database.runs.outbox import enqueue_hooks as enqueue_hooks
from src.server.ports.outbox import nudge as nudge
from src.server.ports.outbox import register_hook_executor as register_hook_executor

__all__ = ["HookJob", "enqueue_hooks", "nudge", "register_hook_executor"]
