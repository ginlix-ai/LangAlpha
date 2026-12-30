"""The route a browser posts its timings to: labels from closed sets only."""

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.observability import tracing
from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

_URL = "/api/v1/client-timings/thread-open"
_OPEN = {"duration_ms": 1234, "start": "in_app", "rebuild": "stale"}


@pytest.fixture
def recorded(monkeypatch):
    readings = []

    class Histogram:
        def record(self, value, attrs):
            readings.append((value, attrs))

    monkeypatch.setattr(tracing, "thread_open_duration_ms", Histogram())
    return readings


@pytest_asyncio.fixture
async def client():
    from src.server.app.client_timings import router

    async with AsyncClient(
        transport=ASGITransport(app=create_test_app(router)), base_url="http://test"
    ) as c:
        yield c


async def test_an_open_is_recorded_with_its_labels(client, recorded):
    resp = await client.post(_URL, json=_OPEN)

    assert resp.status_code == 204
    assert recorded == [(1234, {"start": "in_app", "rebuild": "stale"})]


@pytest.mark.parametrize(
    "bad",
    [
        {"duration_ms": -1},
        {"duration_ms": 10_000_000},
        {"start": "b0000001-0000-4000-8000-000000000001"},
        {"rebuild": "anything"},
    ],
)
async def test_a_label_outside_its_set_or_an_absurd_time_is_refused(client, recorded, bad):
    resp = await client.post(_URL, json=_OPEN | bad)

    assert resp.status_code == 422
    assert recorded == []
