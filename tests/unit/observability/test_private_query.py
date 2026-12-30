"""A subagent's name leaves the access line and the server span; a private query goes too.

A credential's value leaves every URL these records and an outbound request's
span keep, and the rest of the query stays.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import sys
import types

import pytest

from src.observability import otel
from src.observability.private_query import (
    AccessLogQueryFilter,
    CredentialLogFilter,
    drop_span_query,
    redact_client_span,
    redact_client_span_async,
    redact_credentials,
    redact_query,
)


def _logged(target: str) -> str:
    record = logging.LogRecord(
        "uvicorn.access", logging.INFO, __file__, 1, '%s - "%s %s HTTP/%s" %d',
        ("127.0.0.1:1", "PUT", target, "1.1", 200), None,
    )
    AccessLogQueryFilter().filter(record)
    return record.args[2]


@pytest.mark.parametrize(
    ("target", "logged"),
    [
        pytest.param("/api/v1/subagents/fb-rest", "/api/v1/subagents/{name}", id="name-folded"),
        pytest.param(
            "/api/v1/subagents/fb-rest?version=abc", "/api/v1/subagents/{name}?version=abc", id="query-kept-name-folded"
        ),
        pytest.param("/api/v1/subagents/team/research", "/api/v1/subagents/{name}", id="slashed-name-folded"),
        pytest.param("/api/v1/subagents", "/api/v1/subagents", id="list-unchanged"),
        pytest.param("/api/v1/livefs/write?path=a.md", "/api/v1/livefs/write", id="mount-query-dropped"),
        pytest.param(
            "/api/v1/workspaces/w1/files/read?path=.agents%2Fuser%2Fagents%2Fx.md",
            "/api/v1/workspaces/w1/files/read",
            id="subagent-file-query-dropped",
        ),
        pytest.param("/api/v1/threads?limit=5", "/api/v1/threads?limit=5", id="other-unchanged"),
    ],
)
def test_the_access_line_folds_a_subagent_name_out_of_the_path(target, logged):
    assert _logged(target) == logged


class _Span:
    def __init__(self, attributes: dict[str, str]) -> None:
        self.attributes = attributes

    def is_recording(self) -> bool:
        return True

    def set_attribute(self, key: str, value: str) -> None:
        self.attributes[key] = value


def test_a_subagent_requests_span_keeps_its_query_and_loses_the_name():
    span = _Span({
        "http.url": "http://test/api/v1/subagents/fb-rest?version=abc",
        "url.full": "http://test/api/v1/subagents/fb-rest?version=abc",
        "http.target": "/api/v1/subagents/fb-rest?version=abc",
        "url.path": "/api/v1/subagents/fb-rest",
        "url.query": "version=abc",
    })

    drop_span_query(span, {"path": "/api/v1/subagents/fb-rest", "query_string": b"version=abc"})

    assert span.attributes == {
        "http.url": "http://test/api/v1/subagents/{name}?version=abc",
        "url.full": "http://test/api/v1/subagents/{name}?version=abc",
        "http.target": "/api/v1/subagents/{name}?version=abc",
        "url.path": "/api/v1/subagents/{name}",
        "url.query": "version=abc",
    }


def test_a_span_of_the_subagent_list_is_left_as_it_was():
    sent = {"http.url": "http://test/api/v1/subagents", "url.path": "/api/v1/subagents"}
    span = _Span(dict(sent))

    drop_span_query(span, {"path": "/api/v1/subagents", "query_string": b""})

    assert span.attributes == sent


# -- a credential's value leaves every URL; the rest of the query stays --------

_JWT = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ1MSJ9.c2lnbmF0dXJl"


@pytest.mark.parametrize(
    ("text", "kept"),
    [
        pytest.param(
            f"/ws/v1/market-data/aggregates/stock?interval=second&token={_JWT}",
            "/ws/v1/market-data/aggregates/stock?interval=second&token=***",
            id="ws-session-token",
        ),
        pytest.param(
            "/cb?code=abc&state=xyz&next=%2Fhome", "/cb?code=***&state=***&next=%2Fhome", id="oauth-callback"
        ),
        pytest.param(
            "https://b.s3.amazonaws.com/o?X-Amz-Credential=AK%2F1&X-Amz-Signature=deadbeef&X-Amz-Expires=60",
            "https://b.s3.amazonaws.com/o?X-Amz-Credential=***&X-Amz-Signature=***&X-Amz-Expires=60",
            id="presigned",
        ),
        pytest.param(
            "GET https://v.example/q?symbol=AAPL&apikey=k1&api_key=k2&key=k3 200",
            "GET https://v.example/q?symbol=AAPL&apikey=***&api_key=***&key=*** 200",
            id="vendor-keys-in-a-line",
        ),
        pytest.param(
            "/x?access_token=a&refresh_token=b&id_token=c&client_secret=d&password=e&sig=f",
            "/x?access_token=***&refresh_token=***&id_token=***&client_secret=***&password=***&sig=***",
            id="every-name",
        ),
        pytest.param("/x?grant=g&ticket=t&limit=5", "/x?grant=***&ticket=***&limit=5", id="bearer-capabilities"),
        pytest.param("/auth/confirm?shell=1?token_hash=h", "/auth/confirm?shell=1?token_hash=***", id="inside-another-value"),
        pytest.param(
            "connecting to postgresql://svc:pw@db.example:5432/app", "connecting to postgresql://db.example:5432/app",
            id="userinfo-in-a-line",
        ),
        pytest.param("/api/v1/threads?limit=5&offset=10", "/api/v1/threads?limit=5&offset=10", id="no-credential"),
        pytest.param("token=abc outside a URL", "token=abc outside a URL", id="not-a-query"),
        pytest.param("/x?token=", "/x?token=", id="empty-value"),
    ],
)
def test_redact_credentials(text, kept):
    assert redact_credentials(text) == kept


def test_the_access_line_keeps_a_query_without_its_token():
    assert _logged(f"/ws/v1/market-data/aggregates/stock?interval=second&token={_JWT}") == (
        "/ws/v1/market-data/aggregates/stock?interval=second&token=***"
    )


@pytest.mark.parametrize("value", ["first'SECOND", 'first"SECOND', "first SECOND", "first'SECOND%27x"])
def test_a_credential_holding_a_character_text_ends_on_goes_whole_from_a_query(value):
    """A query delimits its values with ``&`` alone: the access line and the
    span's ``url.query`` lose the whole value, and the next parameter stays."""
    assert _logged(f"/api/v1/connectors/callback?code={value}&limit=5") == (
        "/api/v1/connectors/callback?code=***&limit=5"
    )
    assert redact_query(f"code={value}&limit=5") == "code=***&limit=5"


@pytest.mark.parametrize("name", ["%74oken", "Client-Secret", "X-Amz-Signature"])
def test_a_query_credential_is_found_by_its_decoded_name(name):
    assert redact_query(f"limit=5&{name}=a'b&page=2") == f"limit=5&{name}=***&page=2"


def test_a_query_keeps_a_value_that_is_not_a_credential_and_the_userinfo_it_names_goes():
    assert redact_query("next=https://user:pw@host.example/x&limit=5") == (
        "next=https://host.example/x&limit=5"
    )


def test_a_private_query_still_goes_whole():
    assert _logged("/api/v1/livefs/write?path=a.md&token=t") == "/api/v1/livefs/write"


def test_the_websocket_handshake_line_loses_its_token():
    record = logging.LogRecord(
        "uvicorn.error", logging.INFO, __file__, 1, '%s - "WebSocket %s" [accepted]',
        ("127.0.0.1:1", f"/ws/v1/market-data/aggregates/stock?token={_JWT}"), None,
    )
    AccessLogQueryFilter().filter(record)
    assert _JWT not in record.getMessage()
    assert "token=***" in record.getMessage()


@pytest.mark.parametrize("header", ["Authorization", "Cookie", "Sec-WebSocket-Protocol"])
def test_a_handshake_header_line_loses_a_credential(header):
    # The websockets library logs each handshake header this way at DEBUG.
    record = logging.LogRecord(
        "uvicorn.error", logging.DEBUG, __file__, 1, "< %s: %s", (header, f"Bearer {_JWT}"), None
    )
    AccessLogQueryFilter().filter(record)
    assert record.getMessage() == f"< {header}: ***"


def test_any_requests_span_keeps_its_query_without_a_credential():
    span = _Span({
        "http.url": f"http://test/ws/v1/market-data/aggregates/stock?interval=second&token={_JWT}",
        "http.target": "/ws/v1/market-data/aggregates/stock",
        "url.path": "/ws/v1/market-data/aggregates/stock",
        "url.query": f"interval=second&token={_JWT}",
    })

    drop_span_query(
        span,
        {"path": "/ws/v1/market-data/aggregates/stock", "query_string": f"interval=second&token={_JWT}".encode()},
    )

    assert span.attributes == {
        "http.url": "http://test/ws/v1/market-data/aggregates/stock?interval=second&token=***",
        "http.target": "/ws/v1/market-data/aggregates/stock",
        "url.path": "/ws/v1/market-data/aggregates/stock",
        "url.query": "interval=second&token=***",
    }


@pytest.mark.parametrize("escaped", ["%26", "%20", "%22"])
@pytest.mark.parametrize("semconv", ["DEFAULT", "HTTP_DUP"])
def test_a_credential_holding_an_escaped_separator_leaves_the_server_span_whole(escaped, semconv):
    """The instrumentation writes the URL's query decoded; the value is masked
    as the raw query delimits it."""
    pytest.importorskip(
        "opentelemetry.instrumentation.asgi", reason="observability extra not installed"
    )
    from opentelemetry.instrumentation._semconv import _StabilityMode
    from opentelemetry.instrumentation.asgi import collect_request_attributes

    mode = _StabilityMode[semconv]
    scope = {
        "type": "http",
        "scheme": "http",
        "server": ("test", 80),
        "path": "/api/v1/connectors/callback",
        "query_string": f"client_secret=first{escaped}SECOND&limit=5".encode(),
        "headers": [],
    }
    span = _Span(dict(collect_request_attributes(scope, mode)))
    assert any("SECOND" in str(value) for value in span.attributes.values())

    drop_span_query(span, scope)

    assert not any("SECOND" in str(value) for value in span.attributes.values()), span.attributes
    for key in ("http.url", "url.full"):
        if key in span.attributes:
            assert span.attributes[key] == (
                "http://test/api/v1/connectors/callback?client_secret=***&limit=5"
            )


@pytest.mark.parametrize("escaped", ["%26", "%20", "%22"])
def test_a_span_url_with_its_query_decoded_is_masked_as_the_raw_query_reads(escaped):
    """A server span's URL carries the query decoded, where an escaped
    separator reads as a real one; the value is masked as the raw query
    delimits it."""
    from urllib.parse import unquote

    raw = f"client_secret=first{escaped}SECOND&limit=5"
    decoded = "http://test/api/v1/connectors/callback?" + unquote(raw)
    span = _Span({"http.url": decoded, "url.full": decoded})

    drop_span_query(span, {"path": "/api/v1/connectors/callback", "query_string": raw.encode()})

    masked = "http://test/api/v1/connectors/callback?client_secret=***&limit=5"
    assert span.attributes == {"http.url": masked, "url.full": masked}


def test_a_private_requests_span_still_loses_its_whole_query():
    span = _Span({
        "http.url": "http://test/api/v1/livefs/read?path=a.md&token=t",
        "url.query": "path=a.md&token=t",
    })

    drop_span_query(span, {"path": "/api/v1/livefs/read", "query_string": b"path=a.md&token=t"})

    assert span.attributes == {"http.url": "http://test/api/v1/livefs/read", "url.query": ""}


def _filtered(msg, args) -> logging.LogRecord:
    record = logging.LogRecord("httpx", logging.INFO, __file__, 1, msg, args, None)
    CredentialLogFilter().filter(record)
    return record


def test_a_line_naming_a_url_object_loses_its_key():
    import httpx

    record = _filtered(
        'HTTP Request: %s %s "%s %d %s"',
        ("GET", httpx.URL("https://v.example/q?symbol=AAPL&apikey=k1"), "HTTP/1.1", 200, "OK"),
    )
    assert record.getMessage() == 'HTTP Request: GET https://v.example/q?symbol=AAPL&apikey=*** "HTTP/1.1 200 OK"'


@pytest.mark.parametrize("value", ["first'SECOND", 'first"SECOND'])
def test_a_url_arg_loses_a_credential_value_whole_whatever_it_holds(value):
    """A URL arg is redacted on its parameters before it is rendered, where a
    quote in a value no longer ends it."""
    import httpx

    url = f"https://v.example/q?code={value}&limit=5"
    for arg in (httpx.URL(url), url):
        record = _filtered("HTTP Request: %s %s", ("GET", arg))
        assert record.getMessage() == "HTTP Request: GET https://v.example/q?code=***&limit=5"


def test_a_formatted_line_loses_its_token():
    record = _filtered(f"opening wss://h/ws?token={_JWT}", None)
    assert record.getMessage() == "opening wss://h/ws?token=***"


def test_a_line_with_no_credential_keeps_its_args():
    args = ("GET", "https://v.example/q?symbol=AAPL", 100.0)
    record = _filtered("%s %s took %.1f%%", args)
    assert record.msg == "%s %s took %.1f%%"
    assert record.args == args


# -- an outbound request's span keeps its URL without userinfo or a credential -


@pytest.mark.parametrize(
    ("url", "kept"),
    [
        pytest.param(
            "https://financialmodelingprep.com/stable/quote?symbol=AAPL&apikey=k1",
            "https://financialmodelingprep.com/stable/quote?symbol=AAPL&apikey=***",
            id="apikey",
        ),
        pytest.param(
            "https://api.example.com/v1/x?apiKey=k1&token=t&access_token=a&key=k",
            "https://api.example.com/v1/x?apiKey=***&token=***&access_token=***&key=***",
            id="mixed-case-names",
        ),
        pytest.param(
            "https://b.s3.amazonaws.com/o?X-Amz-Credential=AK%2F1&X-Amz-Security-Token=s"
            "&X-Amz-Signature=deadbeef&X-Amz-Expires=60",
            "https://b.s3.amazonaws.com/o?X-Amz-Credential=***&X-Amz-Security-Token=***"
            "&X-Amz-Signature=***&X-Amz-Expires=60",
            id="presigned",
        ),
        pytest.param(
            "https://v.example/cb?code=first'SECOND&limit=5",
            "https://v.example/cb?code=***&limit=5",
            id="quote-in-value",
        ),
        pytest.param(
            "https://v.example/cb#access_token=first'SECOND&type=x",
            "https://v.example/cb#access_token=***&type=x",
            id="quote-in-fragment",
        ),
        pytest.param("https://user:pass@db.example.com:8443/x", "https://db.example.com:8443/x", id="userinfo"),
        pytest.param(
            "https://REDACTED:REDACTED@h.example/x?signature=s",
            "https://h.example/x?signature=***",
            id="userinfo-already-masked",
        ),
        pytest.param("https://h.example/a@b?limit=5", "https://h.example/a@b?limit=5", id="at-in-path"),
        pytest.param("https://h.example/x?limit=5", "https://h.example/x?limit=5", id="no-credential"),
    ],
)
@pytest.mark.parametrize("key", ["http.url", "url.full"])
def test_the_client_span_url_loses_its_credentials(url, kept, key):
    span = _Span({key: url, "http.method": "GET"})
    redact_client_span(span, None)
    assert span.attributes == {key: kept, "http.method": "GET"}


def test_the_async_hook_is_a_coroutine_and_redacts_the_same():
    # The instrumentation drops an async hook that is not a coroutine function.
    assert asyncio.iscoroutinefunction(redact_client_span_async)
    span = _Span({"url.full": "https://h.example/x?token=t"})
    asyncio.run(redact_client_span_async(span, None))
    assert span.attributes["url.full"] == "https://h.example/x?token=***"


def test_both_httpx_lines_are_instrumented_with_both_hooks(monkeypatch):
    installed: dict = {}

    def _instrumentor(line):
        return lambda: types.SimpleNamespace(instrument=lambda **kwargs: installed.update({line: kwargs}))

    module = types.ModuleType("opentelemetry.instrumentation.httpx")
    module.HTTPXClientInstrumentor = _instrumentor("httpx")
    module.HTTPX2ClientInstrumentor = _instrumentor("httpx2")
    monkeypatch.setitem(sys.modules, "opentelemetry.instrumentation.httpx", module)

    otel._instrumentor_installers()["httpx"]()

    hooks = {"request_hook": redact_client_span, "async_request_hook": redact_client_span_async}
    assert installed == {"httpx": hooks, "httpx2": hooks}


@pytest.mark.parametrize("line", ["httpx", "httpx2"])
def test_a_real_client_span_records_no_key(line):
    instrumentation = pytest.importorskip(
        "opentelemetry.instrumentation.httpx", reason="observability extra not installed"
    )
    httpx = importlib.import_module(line)
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    instrumentor = getattr(instrumentation, f"{line.upper()}ClientInstrumentor")()
    instrumentor.instrument(
        tracer_provider=provider,
        request_hook=redact_client_span,
        async_request_hook=redact_client_span_async,
    )
    httpcore = importlib.import_module(line.replace("httpx", "httpcore"))

    # The instrumentation wraps the real transports; only their connection
    # pools are stood in for, so nothing leaves the machine.
    class _Pool:
        def handle_request(self, request):
            return httpcore.Response(200, content=b"")

        async def handle_async_request(self, request):
            return httpcore.Response(200, content=b"")

        def close(self):
            pass

        async def aclose(self):
            pass

    url = "https://u:p@vendor.example/q?symbol=AAPL&apikey=k1"
    try:
        sync_transport = httpx.HTTPTransport()
        sync_transport._pool = _Pool()
        client = httpx.Client(transport=sync_transport)
        client.get(url)
        client.close()

        async def fetch():
            async_transport = httpx.AsyncHTTPTransport()
            async_transport._pool = _Pool()
            client = httpx.AsyncClient(transport=async_transport)
            await client.get(url)
            await client.aclose()

        asyncio.run(fetch())
    finally:
        instrumentor.uninstrument()

    spans = exporter.get_finished_spans()
    assert len(spans) == 2
    for span in spans:
        recorded = [v for k, v in span.attributes.items() if k in ("http.url", "url.full")]
        assert recorded and all(v == "https://vendor.example/q?symbol=AAPL&apikey=***" for v in recorded)


def test_a_long_request_target_with_an_at_sign_is_filtered_in_linear_time():
    import time

    record = logging.LogRecord(
        "uvicorn.access", logging.INFO, __file__, 1, '%s - "%s %s HTTP/%s" %d',
        ("127.0.0.1:1", "GET", "/" + "a" * 64_000 + "@", "1.1", 200), None, None,
    )
    start = time.perf_counter()
    AccessLogQueryFilter().filter(record)
    assert time.perf_counter() - start < 0.5


_GRANT = "gr4nt.s3cretvalue"


@pytest.mark.parametrize(
    ("target", "logged"),
    [
        (f"/api/v1/wsfiles/g/{_GRANT}/notes/a.md", "/api/v1/wsfiles/g/***/notes/a.md"),
        (f"/api/v1/wsfiles/g/{_GRANT}/a.md?download=1", "/api/v1/wsfiles/g/***/a.md?download=1"),
        (f"/api/v1/artifacts/g/{_GRANT}/v/3/index.html", "/api/v1/artifacts/g/***/v/3/index.html"),
        (f"/api/v1/artifacts/g/{_GRANT}/v/3/a.js?token=t1", "/api/v1/artifacts/g/***/v/3/a.js?token=***"),
        (f"https://app.example/api/v1/wsfiles/g/{_GRANT}/a.md", "https://app.example/api/v1/wsfiles/g/***/a.md"),
        ("/api/v1/wsfiles/list?path=a.md", "/api/v1/wsfiles/list?path=a.md"),
    ],
)
def test_a_grant_in_the_path_is_masked_in_the_access_line(target, logged):
    assert _logged(target) == logged


def test_a_grant_in_the_path_is_masked_in_the_handshake_and_other_lines():
    record = logging.LogRecord(
        "uvicorn.error", logging.INFO, __file__, 1, '%s - "WebSocket %s" [accepted]',
        ("127.0.0.1:1", f"/api/v1/wsfiles/g/{_GRANT}/x"), None, None,
    )
    AccessLogQueryFilter().filter(record)
    assert _GRANT not in record.getMessage()
    assert _GRANT not in _filtered(f"GET /api/v1/artifacts/g/{_GRANT}/v/1/a", None).getMessage()


def test_a_grant_in_the_path_is_masked_in_the_span_attributes():
    path = f"/api/v1/wsfiles/g/{_GRANT}/a.md"
    span = _Span({
        "http.url": f"http://test{path}?x=1",
        "url.full": f"http://test{path}?x=1",
        "http.target": f"{path}?x=1",
        "url.path": path,
        "url.query": "x=1",
    })

    drop_span_query(span, {"path": path, "query_string": b"x=1"})

    assert _GRANT not in "".join(span.attributes.values())
    assert span.attributes["url.path"] == "/api/v1/wsfiles/g/***/a.md"
    assert span.attributes["http.url"] == "http://test/api/v1/wsfiles/g/***/a.md?x=1"


def test_a_client_spans_url_loses_a_grant_in_its_path():
    span = _Span({"http.url": f"https://host.example/api/v1/artifacts/g/{_GRANT}/v/1/a"})
    redact_client_span(span)
    assert _GRANT not in span.attributes["http.url"]
