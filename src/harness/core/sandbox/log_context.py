"""Which computer, and which workspace, a sandbox log line is about.

A sandbox serves one computer, and its log lines name only the provider's
sandbox id, if anything, so an operator reading a slow or failed setup cannot
say whose it was. The ids ride structlog's context-local context (the
``merge_contextvars`` processor ``configure_structlog`` installs), bound for
the length of each call into a sandbox or session, so every line logged under
it, in the sandbox, its providers and any task it starts, carries
``computer=`` and, when one is known, ``workspace=``.

A task inherits the binding at creation. That is right for a sandbox's own
tasks, which work for its computer even after the call that started them
returns. Work shared by every computer in the process (the SSH pool, the
tunnel gateway) starts its tasks in ``context_without_computer()``, or the
first computer to touch it would be named on every later line.
"""

from __future__ import annotations

import contextlib
import contextvars
import functools
import inspect
from collections.abc import Callable, Coroutine, Iterator
from typing import Any, TypeVar

import structlog

from harness.core.project_context import current_project

__all__ = [
    "computer_log_scope",
    "context_without_computer",
    "logs_as_computer",
]

_T = TypeVar("_T", bound=type)

# What the running call is bound to (computer, workspace, and whether its
# caller named the workspace), kept apart from structlog's own vars so a
# nested call into the same computer costs a compare, not a rebind.
_scope: contextvars.ContextVar[tuple[str, str | None, bool] | None] = contextvars.ContextVar(
    "sandbox_log_scope", default=None
)


@contextlib.contextmanager
def computer_log_scope(
    computer_id: Any, workspace_id: str | None = None
) -> Iterator[None]:
    """Name ``computer_id`` on every log line in the block and the tasks it
    starts; a no-op without one.

    ``workspace_id`` defaults to the running turn's project. Pass it where the
    work names its folder by argument instead, as an asset sync does; the calls
    nested in it on the same computer keep it over the turn's.
    """
    if not computer_id:
        yield
        return
    running = _scope.get()
    if workspace_id is not None:
        named = True
    elif running is not None and running[0] == str(computer_id) and running[2]:
        # Nested in a call that named its workspace by argument (an asset
        # sync): that one holds, not the turn's project.
        _, workspace_id, named = running
    else:
        project = current_project()
        workspace_id = project.workspace_id if project is not None else None
        named = False
    wanted = (str(computer_id), workspace_id or None, named)
    if running == wanted:
        yield
        return
    token = _scope.set(wanted)
    # Ellipsis is structlog's own "unbound": a call for a computer with no
    # workspace must not keep the outer call's.
    bound = structlog.contextvars.bind_contextvars(
        computer=wanted[0], workspace=wanted[1] or ...
    )
    try:
        yield
    finally:
        structlog.contextvars.reset_contextvars(**bound)
        _scope.reset(token)


def _unbind() -> None:
    _scope.set(None)
    structlog.contextvars.bind_contextvars(computer=..., workspace=...)


def context_without_computer() -> contextvars.Context:
    """A copy of the running context bound to no computer, to start a task in
    that serves every computer in the process."""
    ctx = contextvars.copy_context()
    if ctx.get(_scope) is not None:
        ctx.run(_unbind)
    return ctx


def _scoped(
    method: Callable[..., Coroutine[Any, Any, Any]],
) -> Callable[..., Coroutine[Any, Any, Any]]:
    @functools.wraps(method)
    async def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        with computer_log_scope(self.computer_id):
            return await method(self, *args, **kwargs)

    return call


def logs_as_computer(cls: _T) -> _T:
    """Bind ``self.computer_id`` around every coroutine method ``cls`` defines.

    Every method rather than a chosen few, so a call that enters the class by
    a door added later is named too. The class must define ``computer_id``,
    None where it has none.
    """
    for name, attr in list(vars(cls).items()):
        if inspect.isfunction(attr) and inspect.iscoroutinefunction(attr):
            setattr(cls, name, _scoped(attr))
    return cls
