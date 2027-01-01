"""A connection for the order ledger's statements, standing in for Postgres."""

from __future__ import annotations

from contextlib import asynccontextmanager


class LedgerConn:
    """Records each statement with its parameters and answers every read with *rows*."""

    def __init__(self, *rows) -> None:
        self.rows = list(rows)
        self.statements: list[tuple[str, tuple | dict]] = []

    @property
    def sql(self) -> str:
        return self.statements[-1][0]

    @property
    def params(self) -> tuple | dict:
        return self.statements[-1][1]

    @asynccontextmanager
    async def cursor(self, **_kwargs):
        yield self

    async def execute(self, sql, params=None):
        given = params if isinstance(params, dict) else tuple(params or ())
        self.statements.append((" ".join(sql.split()), given))

    async def fetchone(self):
        return self.rows[0]

    async def fetchall(self):
        return self.rows
