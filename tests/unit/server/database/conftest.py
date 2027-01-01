"""Shared fixtures for the database unit tests."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture
def artifacts_db(mock_connection, monkeypatch):
    """Every ``database/artifacts`` module reads through ``mock_connection``."""
    from src.server.database.artifacts import (
        comments,
        delivery,
        records,
        routing,
        versions,
    )

    @asynccontextmanager
    async def _get_db_connection(conn=None):
        yield mock_connection

    for module in (records, routing, versions, comments, delivery):
        monkeypatch.setattr(module, "get_db_connection", _get_db_connection)
    return mock_connection


@pytest.fixture
def no_steers_to_keep():
    """The fork's steer lift and the move fence read the cursor; tests of a
    fork's guards script it for the guards alone."""
    with (
        patch(
            "src.server.database.workspace.workspace_is_moving",
            new=AsyncMock(return_value=False),
        ),
        patch(
            "src.server.database.runs.lifecycle.lift_fork_steers",
            new=AsyncMock(return_value=([], None)),
        ),
        patch("src.server.database.runs.lifecycle.land_fork_steers", new=AsyncMock()),
    ):
        yield


@pytest.fixture
def statements(mock_connection, mock_cursor, monkeypatch):
    """The cursor behind the thread lists, which answers that they are empty."""
    from src.server.database.conversation import threads_read, viewer_threads

    @asynccontextmanager
    async def _get_db_connection(conn=None):
        yield conn if conn is not None else mock_connection

    for module in (threads_read, viewer_threads):
        monkeypatch.setattr(module.pool, "get_db_connection", _get_db_connection)
    mock_cursor.fetchone.return_value = {"total": 0}
    mock_cursor.fetchall.return_value = []
    return mock_cursor
