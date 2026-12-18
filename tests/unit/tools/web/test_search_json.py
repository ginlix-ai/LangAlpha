"""``search_json`` at the HTTP boundary: every way a search call can fail
comes back as a normalized ``WebToolError`` the search service routes on."""

import httpx
import pytest

from src.tools.web.providers._shared import search_json
from src.tools.web.types import WebErrorType, WebToolError

URL = "https://api.vendor.example/search"


async def _call(**kwargs):
    return await search_json("POST", URL, provider="Vendor", json_body={"q": "x"}, **kwargs)


@pytest.mark.asyncio
async def test_a_json_object_is_returned(http):
    http(lambda request: httpx.Response(200, json={"results": []}))
    assert await _call() == {"results": []}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "status"),
    [
        pytest.param(httpx.Response(502, text="<html>bad gateway</html>"), 502, id="5xx"),
        pytest.param(httpx.Response(200, text="<html>maintenance</html>"), 200, id="not-json"),
        pytest.param(httpx.Response(200, json=[{"url": "x"}]), 200, id="json-array"),
    ],
)
async def test_a_failed_or_unreadable_answer_is_a_provider_error(http, response, status):
    http(lambda request: response)
    with pytest.raises(WebToolError) as raised:
        await _call()
    error = raised.value.error
    assert error.type is WebErrorType.PROVIDER_ERROR
    assert error.http_status == status
    assert error.retryable


@pytest.mark.asyncio
async def test_a_timeout_is_a_timeout(http):
    def slow(request):
        raise httpx.ReadTimeout("timed out", request=request)

    http(slow)
    with pytest.raises(WebToolError) as raised:
        await _call()
    assert raised.value.error.type is WebErrorType.TIMEOUT


@pytest.mark.asyncio
async def test_status_overrides_map_a_vendors_own_use_of_a_status(http):
    http(lambda request: httpx.Response(403, json={"msg": "balance"}))
    with pytest.raises(WebToolError) as raised:
        await _call(status_overrides={403: WebErrorType.BUDGET_EXCEEDED})
    error = raised.value.error
    assert error.type is WebErrorType.BUDGET_EXCEEDED
    # An empty account fails every call alike, so the breaker counts it.
    assert error.provider_fault
