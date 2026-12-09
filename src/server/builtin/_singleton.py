"""A per-worker background singleton as a part's service."""

from __future__ import annotations

import importlib
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

# The boot's own logger, so these lines read as the rest of the boot's do.
logger = logging.getLogger("src.server.app.setup")


def singleton(name: str, module: str) -> Callable[[], AbstractAsyncContextManager[None]]:
    """The service that starts the class ``name`` of ``module`` on entry and
    stops it on exit, through its ``get_instance()``, sync ``start()`` and
    async ``stop()``.

    The module is imported only when the service is entered: these pull in
    Redis and service layers that must not load when a part is read. One that
    fails to start or stop says so, and the boot goes on.
    """

    def instance():
        return getattr(importlib.import_module(module), name).get_instance()

    @asynccontextmanager
    async def service() -> AsyncIterator[None]:
        try:
            instance().start()
            logger.info(f"{name} started")
        except Exception as e:
            logger.warning(f"Failed to start {name}: {e}")
        try:
            yield
        finally:
            try:
                await instance().stop()
            except Exception as e:
                logger.warning(f"Error stopping {name}: {e}")

    return service
