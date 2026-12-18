"""The user's OK before a computer's token deletes, creates a workspace,
removes a computer, starts work on a computer other than its own, is given
a secret, publishes to or unpublishes from a knowledge base, or changes the
organization's skill catalog.

Agent code holds a computer's token, so what cannot be undone, what adds a
place for work to go, and what runs a turn on another computer (a message, a
retry, an automation created, edited or run there) waits for the user's
answer in the app. So does a request for a secret, which only the user
enters: the app's answer saves the value to the vault and then approves
(``app.cli_approvals``), so the value never rides the request or Redis, and
an approval taken says it is saved. The request itself waits: each such route calls its
surface here once, after its own checks and before its effect, and ``gate``
writes the request down (or finds it, when the same command asks again),
tells the app, and holds the request open for an answer, so an approval runs
the route in that same request and the agent sees the real result. A request
still unanswered when the hold ends is refused with ``approval_pending``, and
the CLI sends it again naming that request (``APPROVAL_HEADER``), which holds
on it again until it is answered or expires. A send naming a request that is
no longer waiting is refused with ``approval_expired`` and asks nothing.

A turn is held before its admission, so a declined or unanswered send leaves
no run behind. What a request is for is its intent (``core._ask``): the action,
the ids its path names, the query that changes what it does and its whole
body, so a different message asks anew and the same one sent again finds its
own request.

What could never happen is refused before anything is asked, so the user is
never asked to approve a request that then fails: the thread or the
workspace the command runs in, and what each route checks before it calls
its surface. A target the user does not have passes through unasked, since
the route answers its own 404 and does nothing, as does a turn's retransmit,
which its route answers as a duplicate.

The requester the app shows comes from the call's own report of the thread
it runs in, a label, never authority.

``core`` holds the hold itself; each other module holds the surfaces of one
kind of request. A surface reaches the hold as ``core.gate``, the one name a
test replaces to read what a surface asks.
"""

from __future__ import annotations

from src.server.dependencies.cli_approval.catalog import catalog_change
from src.server.dependencies.cli_approval.core import (
    APPROVAL_HEADER,
    PREVIEW_CHARS,
    Ask,
    Builder,
    gate,
    held_for_approval,
)
from src.server.dependencies.cli_approval.irreversible import (
    automation_delete,
    computer_remove,
    thread_delete,
    workspace_create,
    workspace_delete,
)
from src.server.dependencies.cli_approval.knowledge import (
    Checked,
    knowledge_publish,
    knowledge_unpublish,
)
from src.server.dependencies.cli_approval.turns import (
    admit_retry,
    admit_turn,
    automation_runs,
    refuse_shared,
)
from src.server.dependencies.cli_approval.vault import (
    secret_delete,
    secret_import,
    secret_request,
)

__all__ = [
    "APPROVAL_HEADER",
    "PREVIEW_CHARS",
    "Ask",
    "Builder",
    "Checked",
    "admit_retry",
    "admit_turn",
    "automation_delete",
    "automation_runs",
    "catalog_change",
    "computer_remove",
    "gate",
    "held_for_approval",
    "knowledge_publish",
    "knowledge_unpublish",
    "refuse_shared",
    "secret_delete",
    "secret_import",
    "secret_request",
    "thread_delete",
    "workspace_create",
    "workspace_delete",
]
