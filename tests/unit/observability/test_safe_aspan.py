"""``safe_aspan`` leaves recording to the span it opens."""

from __future__ import annotations

import pytest

pytest.importorskip("opentelemetry.sdk")

from opentelemetry.trace import StatusCode  # noqa: E402

from src.observability.tracing import safe_aspan  # noqa: E402


@pytest.mark.asyncio
async def test_an_exception_is_recorded_once_and_marks_the_span(otel_capture):
    with pytest.raises(ValueError, match="boom"):
        async with safe_aspan("lock", {"k": "v"}):
            raise ValueError("boom")

    (span,) = otel_capture.spans()
    assert [event.name for event in span.events] == ["exception"]
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["k"] == "v"
