"""What the app's logging setup leaves of a credential in a request line."""

from __future__ import annotations

import logging

import pytest

from src.config import logging_config

_JWT = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ1MSJ9.c2lnbmF0dXJl"


@pytest.fixture
def root_handlers(monkeypatch) -> list[logging.Handler]:
    """Runs the setup without touching the root logger, uvicorn's loggers'
    filters or any level; returns the handlers it gave the root."""
    handlers: list[logging.Handler] = []
    monkeypatch.setattr(logging_config, "_logging_configured", False)
    monkeypatch.setattr(logging_config, "get_module_log_levels", lambda: {})
    monkeypatch.setattr(logging_config, "is_sse_event_log_enabled", lambda: False)
    monkeypatch.setattr(logging, "basicConfig", lambda **kw: handlers.extend(kw.get("handlers", [])))
    for name in ("uvicorn.access", "uvicorn.error"):
        logger = logging.getLogger(name)
        monkeypatch.setattr(logger, "filters", list(logger.filters))
    logging_config.configure_logging()
    return handlers


def test_the_websocket_handshake_line_loses_its_token(root_handlers):
    logger = logging.getLogger("uvicorn.error")
    record = logger.makeRecord(
        logger.name, logging.INFO, __file__, 1, '%s - "WebSocket %s" [accepted]',
        ("127.0.0.1:1", f"/ws/v1/market-data/aggregates/stock?interval=second&token={_JWT}"), None,
    )
    assert logger.filter(record)
    assert record.getMessage() == (
        '127.0.0.1:1 - "WebSocket /ws/v1/market-data/aggregates/stock?interval=second&token=***" [accepted]'
    )


def test_a_line_reaching_the_root_loses_its_key(root_handlers):
    (handler,) = root_handlers
    record = logging.LogRecord(
        "httpx", logging.INFO, __file__, 1, "HTTP Request: GET %s", ("https://v.example/q?symbol=AAPL&apikey=k1",), None
    )
    assert handler.filter(record)
    assert record.getMessage() == "HTTP Request: GET https://v.example/q?symbol=AAPL&apikey=***"
