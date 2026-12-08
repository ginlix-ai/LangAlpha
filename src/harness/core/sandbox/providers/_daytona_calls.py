"""The bound on every Daytona SDK request that has no longer one of its own.

The generated clients hand an unset request timeout to aiohttp as an explicit
None, which disables even the connect limit, so a light call that is not
given this can hang without end. A call passes it as ``request_timeout`` where
the SDK takes one, and runs under ``asyncio.timeout`` where it takes none.
"""

CALL_TIMEOUT_S = 30
