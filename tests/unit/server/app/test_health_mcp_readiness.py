"""/health answers 503 when a built-in remote MCP server failed boot discovery.

Readiness probes read the status code, not the body, so a process serving
without a built-in server's tools has to say so in the code. A server the
operator marked optional, and one awaiting its first credential, do not fail
it: they are named in the body, never with the reason.
"""

import json
from types import SimpleNamespace

import pytest

import harness.core.mcp_registry as mcp_registry
from harness.config.core import MCPServerConfig
from src.server.app.utilities import health_check

pytestmark = pytest.mark.asyncio


def _install(
    monkeypatch,
    failed: dict[str, str] | None,
    *,
    awaiting: dict[str, str] | None = None,
    optional: tuple[str, ...] = (),
) -> None:
    registry = None
    if failed is not None:
        servers = [
            MCPServerConfig(
                name=name, transport="http", url=f"https://{name}.example.com/mcp",
                readiness="optional" if name in optional else "required",
            )
            for name in {*failed, *(awaiting or {})}
        ]
        registry = SimpleNamespace(
            failed_builtin_remote=failed,
            awaiting_credential=awaiting or {},
            config=SimpleNamespace(mcp=SimpleNamespace(servers=servers)),
        )
    monkeypatch.setattr(mcp_registry, "_GLOBAL_REGISTRY", registry)


def _body(response) -> dict:
    return json.loads(response.body) if hasattr(response, "body") else response


async def test_failed_builtin_remote_server_fails_the_check(monkeypatch):
    _install(monkeypatch, {"market": "server unavailable (HTTP 503)"})

    response = await health_check()

    assert response.status_code == 503
    body = response.body.decode()
    assert '"status":"unhealthy"' in body
    assert '"failed_servers":["market"]' in body
    # As it was before readiness or credentials were weighed.
    assert _body(response)["mcp"] == {"status": "degraded", "failed_servers": ["market"]}
    # The diagnosis can name internal addresses; it stays in the logs.
    assert "HTTP 503" not in body


@pytest.mark.parametrize("failed", [{}, None], ids=["all-connected", "no-global-registry"])
async def test_no_failed_builtin_keeps_the_plain_200_body(monkeypatch, failed):
    _install(monkeypatch, failed)

    result = await health_check()

    assert isinstance(result, dict)
    assert result["status"] == "healthy"
    assert "mcp" not in result


async def test_awaiting_a_credential_alone_stays_ready_and_names_it(monkeypatch):
    _install(monkeypatch, {}, awaiting={"ledger": "awaiting a credential: nobody yet"})

    result = await health_check()

    assert isinstance(result, dict)
    assert result["status"] == "healthy"
    assert result["mcp"] == {"status": "awaiting_credential", "awaiting_credential": ["ledger"]}
    assert "nobody yet" not in json.dumps(result)


async def test_an_optional_server_failing_is_degraded_not_unready(monkeypatch):
    _install(monkeypatch, {"warehouse": "address refused: 10.0.0.5"}, optional=("warehouse",))

    result = await health_check()

    assert isinstance(result, dict)
    assert result["status"] == "degraded"
    assert result["mcp"] == {"status": "degraded", "failed_servers": ["warehouse"]}
    assert "10.0.0.5" not in json.dumps(result)


async def test_a_required_server_failing_beside_the_others_keeps_the_503(monkeypatch):
    _install(
        monkeypatch,
        {"market": "server unavailable (HTTP 503)", "warehouse": "address refused: 10.0.0.5"},
        awaiting={"ledger": "awaiting a credential: nobody yet"},
        optional=("warehouse",),
    )

    response = await health_check()

    assert response.status_code == 503
    body = _body(response)
    assert body["status"] == "unhealthy"
    assert body["mcp"] == {
        "status": "degraded",
        "failed_servers": ["market", "warehouse"],
        "awaiting_credential": ["ledger"],
    }
    assert "HTTP 503" not in response.body.decode()
    assert "10.0.0.5" not in response.body.decode()
    assert "nobody yet" not in response.body.decode()


async def test_a_failed_server_the_config_no_longer_names_counts_as_required(monkeypatch):
    _install(monkeypatch, {"market": "down"})
    mcp_registry._GLOBAL_REGISTRY.config.mcp.servers = []

    assert (await health_check()).status_code == 503


@pytest.mark.parametrize("raises", [False, True])
async def test_checkpointer_error_text_stays_in_the_log(monkeypatch, raises, caplog):
    from src.server.utils import checkpointer

    monkeypatch.setattr("src.utils.refusals._seen", {})

    _install(monkeypatch, None)
    detail = "connection failed: host db.internal port 5432"

    async def _health(_):
        if raises:
            raise RuntimeError(detail)
        return {"status": "unhealthy", "pool_size": 1, "error": detail}

    monkeypatch.setattr(checkpointer, "get_checkpointer_health", _health)

    body = _body(await health_check())

    assert body["status"] == "degraded"
    assert "db.internal" not in json.dumps(body)
    assert any(
        r.getMessage().startswith("[guard:health.error_withheld]") and "db.internal" in r.getMessage()
        for r in caplog.records
    )
