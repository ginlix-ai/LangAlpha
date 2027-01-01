"""Bootstrap tests for ``init_otel()``.

Covers:
- No-op path when ``OTEL_EXPORTER_OTLP_ENDPOINT`` is unset.
- Init survives a broken contrib instrumentor (via try/except wrap).
"""

from __future__ import annotations

import sys

import pytest

pytest.importorskip("opentelemetry.sdk", reason="observability extra not installed")


def test_init_otel_noop_when_env_unset(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    from src.observability import otel

    # Force reinit by clearing the phase-1 singleton flag.
    otel._classpatches_installed = False
    enabled = otel.init_otel()
    assert enabled is False


def test_init_otel_survives_broken_instrumentor(monkeypatch):
    """If a contrib instrumentor raises during install, init_otel must NOT
    propagate the exception. The app continues with no spans rather than failing
    to start."""
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
    from src.observability import otel

    def boom():
        raise RuntimeError("simulated broken instrumentor")

    installed = []
    # None makes the import itself fail.
    monkeypatch.setitem(sys.modules, "opentelemetry.instrumentation.fastapi", None)
    monkeypatch.setattr(
        otel,
        "_instrumentor_installers",
        lambda: {"broken": boom, "working": lambda: installed.append("working")},
    )
    monkeypatch.setattr(otel, "_classpatches_installed", False)

    assert otel.init_otel() is True
    assert installed == ["working"]


@pytest.mark.asyncio
async def test_a_streamed_response_is_one_span_whatever_its_event_count():
    """A replay yields thousands of SSE events back to back; a span for each
    overflowed the batch queue and dropped other requests' spans with them."""
    fastapi_instrumentation = pytest.importorskip(
        "opentelemetry.instrumentation.fastapi", reason="observability extra not installed"
    )
    import httpx
    from fastapi import FastAPI
    from fastapi.responses import StreamingResponse
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.trace import SpanKind
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from src.observability.otel import FASTAPI_INSTRUMENT_KWARGS

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    app = FastAPI()

    @app.get("/replay")
    async def replay():
        async def events():
            for i in range(100):
                yield f"id: {i}\ndata: {{}}\n\n"

        return StreamingResponse(events(), media_type="text/event-stream")

    instrumentor = fastapi_instrumentation.FastAPIInstrumentor
    instrumentor.instrument_app(app, tracer_provider=provider, **FASTAPI_INSTRUMENT_KWARGS)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/replay")).status_code == 200
    finally:
        instrumentor.uninstrument_app(app)

    (span,) = exporter.get_finished_spans()
    assert span.kind is SpanKind.SERVER


@pytest.mark.asyncio
@pytest.mark.parametrize("sdk", ["anthropic", "openai"])
async def test_a_model_call_is_one_span(sdk, otel_capture, monkeypatch):
    """The Anthropic SDK opens a span of its own by default, over the request's."""
    import anthropic
    import httpx2
    import openai

    httpx_instrumentation = pytest.importorskip(
        "opentelemetry.instrumentation.httpx",
        reason="observability extra not installed",
    )
    from src.observability import otel

    # Set first, so undo removes what the installer leaves behind.
    monkeypatch.setenv("ANTHROPIC_OPEN_TELEMETRY", "")
    monkeypatch.delenv("ANTHROPIC_OPEN_TELEMETRY")

    async def refuse(self, request):
        raise httpx2.ConnectError("refused", request=request)

    # Under the instrumentor, which wraps whatever the class holds.
    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", refuse)
    client_args = {"api_key": "test", "base_url": "http://model.test", "max_retries": 0}
    call = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 1}
    otel._instrumentor_installers()["httpx"]()
    try:
        if sdk == "anthropic":
            with pytest.raises(anthropic.APIConnectionError):
                await anthropic.AsyncAnthropic(**client_args).messages.create(**call)
        else:
            with pytest.raises(openai.APIConnectionError):
                await openai.AsyncOpenAI(**client_args).chat.completions.create(**call)
    finally:
        httpx_instrumentation.HTTPXClientInstrumentor().uninstrument()
        httpx_instrumentation.HTTPX2ClientInstrumentor().uninstrument()

    (span,) = otel_capture.span_exporter.get_finished_spans()
    assert "httpx" in span.instrumentation_scope.name
