"""Tests for relay-bound (OAuth) MCP server codegen in tool_generator.

Pins the egress-relay client contract: OAuth servers dial the relay with the
sandbox's relay JWT (never a vendor URL or token), and source='user' servers
get the untrusted vault-only treatment. The client itself is a static runtime
module; the security contract lives in the generated CONFIG epilogue.
"""

import ast
import json
import re

import pytest

from harness.config.core import MCPServerConfig
from harness.core.tool_generator import (
    MCP_CLIENT_CODEGEN_VERSION,
    ToolFunctionGenerator,
)


def _exec_client(code: str) -> dict:
    """Compile + exec generated client source, returning its namespace."""
    ast.parse(code)
    ns: dict = {}
    exec(compile(code, "gen_mcp_client", "exec"), ns)  # noqa: S102 - testing generated code
    return ns


def _oauth_server(name: str = "rh_srv") -> MCPServerConfig:
    return MCPServerConfig(
        name=name,
        transport="http",
        url="https://vendor.example.com/mcp",
        source="user",
        oauth_connection_id="conn-1",
    )


def _write_relay_creds(tmp_path, payload: dict) -> str:
    internal = tmp_path / "_internal"
    internal.mkdir(parents=True, exist_ok=True)
    (internal / ".egress_relay.json").write_text(json.dumps(payload))
    return str(tmp_path)


class TestCodegenVersion:
    def test_version_shape(self):
        # Warm sandboxes cache generated wrappers by this version. The hash
        # suffix tracks the static runtime file automatically; the major is a
        # deliberate wrapper/composition-logic bump ("5" = runtime extraction).
        assert re.fullmatch(r"5\.[0-9a-f]{12}", MCP_CLIENT_CODEGEN_VERSION)

    def test_emission_probe_matches_golden(self):
        # Emission drift must be a reviewed diff, not a silent hash move.
        # On an intentional emitter change, regenerate with:
        #   uv run python -c "from harness.core.tool_generator import \
        #     _emission_probe_text; import pathlib; pathlib.Path( \
        #     'tests/unit/core/emission_probe_golden.txt').write_text( \
        #     _emission_probe_text())"
        from pathlib import Path

        from harness.core.tool_generator import _emission_probe_text

        golden = (Path(__file__).parent / "emission_probe_golden.txt").read_text()
        assert _emission_probe_text() == golden

    def test_emitted_probe_modules_are_valid_python(self):
        # The golden once shipped `def probe_tool(..., class: str, ...)` — a
        # SyntaxError pinned only by text compare, because name sanitization
        # was gated on trust. Parsing the live emission is a golden guarantee:
        # the test above holds the golden byte-equal to it.
        from harness.core.tool_generator import (
            _EMISSION_PROBE_TOOL,
            _EMISSION_PROBE_TOOL_2,
        )

        gen = ToolFunctionGenerator()
        probes = [_EMISSION_PROBE_TOOL, _EMISSION_PROBE_TOOL_2]
        for untrusted in (False, True):
            ast.parse(gen.generate_tool_module("probe", probes, untrusted=untrusted))

    def test_version_derives_from_committed_emission(self):
        # Non-tautological version guard: the hash is recomputed from the
        # COMMITTED golden bytes, not the live probe — an emitter change fails
        # here (and above) until the golden is regenerated, at which point the
        # version moves and warm sandboxes resync. The runtime half still
        # tracks mcp_client_runtime.py directly.
        import hashlib
        from pathlib import Path

        from harness.core.tool_generator import client_runtime_source

        golden = (Path(__file__).parent / "emission_probe_golden.txt").read_text()
        expected = hashlib.sha256(
            (client_runtime_source() + golden).encode("utf-8")
        ).hexdigest()[:12]
        assert MCP_CLIENT_CODEGEN_VERSION == f"5.{expected}"

    def test_probe_covers_the_config_epilogue(self):
        # Trust flags, uv-path rewrites and relay binding are computed at
        # generation time in generate_client_config — a logic-only change
        # there must move the version, which it can only do if the probe
        # includes the emitted epilogue.
        from harness.core.tool_generator import _emission_probe_text

        probe = _emission_probe_text()
        assert "_apply_config_dict" in probe
        assert "relay_bound" in probe
        assert "untrusted" in probe
        assert "/probe/mcp_servers/probe_server.py" in probe


class TestRelayBoundEmission:
    def test_oauth_server_carries_no_vendor_url(self):
        gen = ToolFunctionGenerator()
        config = gen.generate_client_config([_oauth_server()], working_dir="/work")
        entry = config["servers"]["rh_srv"]
        # The vendor destination AND the grant id live host-side only: the
        # entry says "relay-bound", the credential file says which grant.
        assert entry == {
            "transport": "http",
            "untrusted": True,
            "relay_bound": True,
        }
        code = gen.generate_mcp_client_code([_oauth_server()], working_dir="/work")
        assert "vendor.example.com" not in code

    def test_relay_helpers_present(self):
        gen = ToolFunctionGenerator()
        code = gen.generate_mcp_client_code([_oauth_server()], working_dir="/work")
        for symbol in (
            "_EGRESS_RELAY_FILE",
            "_load_relay_credentials",
            "_resolve_relay",
            "_relay_error",
            "_RELAY_ERROR_HINTS",
        ):
            assert symbol in code, symbol
        # 401 recovery + typed reconnect errors read the machine-readable header.
        assert "x-relay-error" in code
        # A relayed send is budgeted above the relay's 55s wall and the 20 s it
        # may queue before sending; a direct one above the wall alone.
        assert "_RELAY_WALL_CLOCK_S + _RELAY_QUEUE_S + _RELAY_SETTLE_S + _RELAY_BUDGET_MARGIN" in code
        assert "_HTTP_CALL_BUDGET = _RELAY_WALL_CLOCK_S + _RELAY_BUDGET_MARGIN" in code
        assert "httpx.Client(timeout=_HTTP_CALL_BUDGET)" in code

    def test_client_config_has_no_url_or_headers_for_relay_builtin(self):
        gen = ToolFunctionGenerator()
        server = MCPServerConfig(
            name="warehouse",
            transport="http",
            url="http://10.0.0.5:9091/mcp",
            headers={"Authorization": "Bearer ${WAREHOUSE_TOKEN}"},
            relay=True,
        )
        entry = gen.generate_client_config([server])["servers"]["warehouse"]
        assert entry == {"transport": "http", "untrusted": False, "relay_bound": True}
        code = gen.generate_mcp_client_code([server], working_dir="/work")
        assert "10.0.0.5" not in code
        assert "WAREHOUSE_TOKEN" not in code

    def test_builtin_only_config_has_no_relay_binding(self):
        # The runtime module always ships the relay/vault helpers (static
        # file); what a builtin-only workspace must never get is a relay-bound
        # or untrusted CONFIG entry.
        gen = ToolFunctionGenerator()
        builtin = MCPServerConfig(
            name="data_srv", transport="stdio", command="node", args=["srv.js"]
        )
        config = gen.generate_client_config([builtin])
        entry = config["servers"]["data_srv"]
        assert "relay_bound" not in entry
        assert "source" not in entry
        assert "env" not in entry
        assert entry["untrusted"] is False


class TestDataTokenEmission:
    def test_builtin_http_entry_carries_auth_and_never_its_headers(self):
        gen = ToolFunctionGenerator()
        server = MCPServerConfig(
            name="data_srv",
            transport="http",
            url="https://data.example/mcp",
            auth="data_token",
            headers={"Authorization": "Bearer ${HOST_DISCOVERY_TOKEN}"},
        )
        entry = gen.generate_client_config([server])["servers"]["data_srv"]
        # The headers are the host's discovery credential; the sandbox
        # presents its own token instead.
        assert entry == {
            "transport": "http",
            "untrusted": False,
            "url": "https://data.example/mcp",
            "auth": "data_token",
        }
        assert "HOST_DISCOVERY_TOKEN" not in gen.generate_mcp_client_code([server])


class TestRelayResolution:
    def test_resolves_relay_url_and_bearer_from_credential_file(self, tmp_path):
        workdir = _write_relay_creds(
            tmp_path,
            {
                "relay_base_url": "https://app.example.test",
                "token": "relay-jwt-token",
                "grants": {"rh_srv": "grant-abc"},
            },
        )
        gen = ToolFunctionGenerator()
        ns = _exec_client(
            gen.generate_mcp_client_code([_oauth_server()], working_dir=workdir)
        )
        url, headers = ns["_resolve_relay"](ns["_SERVER_CONFIGS"]["rh_srv"])
        assert url == "https://app.example.test/v1/egress/grant-abc"
        assert headers["Authorization"] == "Bearer relay-jwt-token"

    def test_missing_credential_file_raises_actionable_error(self, tmp_path):
        # No .egress_relay.json written — binding must fail clearly with no
        # network attempt, not fall back to a vendor URL.
        workdir = str(tmp_path)
        gen = ToolFunctionGenerator()
        ns = _exec_client(
            gen.generate_mcp_client_code([_oauth_server()], working_dir=workdir)
        )
        try:
            ns["_resolve_relay"](ns["_SERVER_CONFIGS"]["rh_srv"])
        except Exception as e:
            assert "rh_srv" in str(e)
            # Refused before any request, so it reads as not run rather than
            # "may have run" for a call that could not have been charged.
            assert getattr(e, "reason", None) == "not_sent"
        else:  # pragma: no cover
            raise AssertionError("expected a binding error")
        with pytest.raises(RuntimeError, match=r"^rh_srv\.get_quote was not run: "):
            ns["_http_tools_call"]("rh_srv", "get_quote", {})

    def test_grant_absent_from_the_map_raises_rather_than_guessing(self, tmp_path):
        # The credential file is the ONLY grant channel: credentials present but
        # no entry for this server means the grant was retired, so the call must
        # fail actionably instead of dialing a stale id.
        workdir = _write_relay_creds(
            tmp_path,
            {
                "relay_base_url": "https://app.example.test",
                "token": "relay-jwt-token",
                "grants": {"other_srv": "grant-other"},
            },
        )
        gen = ToolFunctionGenerator()
        ns = _exec_client(
            gen.generate_mcp_client_code([_oauth_server()], working_dir=workdir)
        )
        with pytest.raises(RuntimeError, match="no relay credentials"):
            ns["_resolve_relay"](ns["_SERVER_CONFIGS"]["rh_srv"])


class TestUserSourceTreatment:
    def test_user_source_non_oauth_server_gets_vault_treatment(self, tmp_path):
        # A plain (non-OAuth) inherited server resolves headers vault-only,
        # exactly like a workspace server.
        internal = tmp_path / "_internal"
        internal.mkdir(parents=True, exist_ok=True)
        (internal / ".vault_secrets.json").write_text(json.dumps({"K": "sekret"}))
        srv = MCPServerConfig(
            name="plain_user_srv",
            transport="http",
            url="https://api.example.test/mcp",
            headers={"Authorization": "Bearer ${vault:K}"},
            source="user",
        )
        gen = ToolFunctionGenerator()
        config = gen.generate_client_config([srv], working_dir=str(tmp_path))
        assert config["servers"]["plain_user_srv"]["untrusted"] is True
        ns = _exec_client(
            gen.generate_mcp_client_code([srv], working_dir=str(tmp_path))
        )
        url, headers = ns["_resolve_http"](ns["_SERVER_CONFIGS"]["plain_user_srv"])
        assert url == "https://api.example.test/mcp"
        assert headers["Authorization"] == "Bearer sekret"


class TestBuiltinRemoteHash:
    """The hash of a remote built-in's entry sits in the computer's manifest,
    where code there can read it, so it carries nothing a guess could recover
    the address of a relayed server from."""

    @staticmethod
    def _hash(*servers):
        import types

        from harness.core.sandbox.assets import _compute_builtin_remote_config_hash

        return _compute_builtin_remote_config_hash(
            types.SimpleNamespace(_builtin_servers=lambda: list(servers))
        )

    def test_a_relayed_servers_address_is_not_in_it(self):
        def relayed(url):
            return MCPServerConfig(name="warehouse", transport="http", url=url, relay=True)

        assert self._hash(relayed("http://10.0.0.5:9091/mcp")) == self._hash(
            relayed("http://10.0.0.6:9092/mcp")
        )

    def test_turning_relay_on_moves_it_and_a_direct_servers_address_still_does(self):
        def direct(url):
            return MCPServerConfig(name="news", transport="http", url=url)

        assert self._hash(direct("https://a.example.com/mcp")) != self._hash(
            direct("https://b.example.com/mcp")
        )
        on = MCPServerConfig(
            name="news", transport="http", url="https://a.example.com/mcp", relay=True
        )
        assert self._hash(on) != self._hash(direct("https://a.example.com/mcp"))

    def test_a_time_limit_moves_it_and_its_absence_hashes_as_before(self):
        import hashlib

        def relayed(**fields):
            return MCPServerConfig(
                name="warehouse", transport="http", url="https://w.example.com/mcp",
                relay=True, **fields,
            )

        before = json.dumps(
            {"name": "warehouse", "transport": "http", "relay": True, "auth": None},
            sort_keys=True,
        )
        assert self._hash(relayed()) == hashlib.sha256(before.encode()).hexdigest()
        assert len({
            self._hash(relayed()),
            self._hash(relayed(timeout_seconds=120)),
            self._hash(relayed(timeout_seconds=180)),
        }) == 3


class TestRelayTimeLimit:
    """A relayed built-in's own limit rides its entry, and a call to it waits
    that limit plus the relay's queueing allowance and the fixed margin; every
    other entry and budget is what it was."""

    @staticmethod
    def _relayed(**overrides) -> MCPServerConfig:
        return MCPServerConfig(
            name="warehouse",
            transport="http",
            url="https://warehouse.example.com/mcp",
            relay=True,
            **overrides,
        )

    def test_the_entry_carries_the_limit(self):
        entry = ToolFunctionGenerator().generate_client_config(
            [self._relayed(timeout_seconds=180)]
        )["servers"]["warehouse"]

        assert entry == {
            "transport": "http",
            "untrusted": False,
            "relay_bound": True,
            "relay_timeout": 180.0,
        }

    def test_a_server_without_one_emits_what_it_did(self):
        gen = ToolFunctionGenerator()
        servers = [self._relayed(), _oauth_server()]

        config = gen.generate_client_config(servers)

        assert all("relay_timeout" not in e for e in config["servers"].values())
        assert config["servers"]["warehouse"] == {
            "transport": "http",
            "untrusted": False,
            "relay_bound": True,
        }

    def test_the_budget_is_the_limit_plus_the_fixed_margin(self):
        ns = _exec_client(
            ToolFunctionGenerator().generate_mcp_client_code(
                [self._relayed(timeout_seconds=180), _oauth_server()], working_dir="/work"
            )
        )
        configs = ns["_SERVER_CONFIGS"]

        # The limit, the relay's queueing and recording allowances and the margin.
        assert configs["warehouse"].call_budget == 230.0
        # The relay's 55 s, its allowance and the margin.
        assert configs["rh_srv"].call_budget == ns["_RELAY_CALL_BUDGET"] == 105.0
        assert ns["_HTTP_CALL_BUDGET"] == 65.0
        assert ns["_RELAY_QUEUE_S"] == 20.0
        assert ns["_RELAY_BUDGET_MARGIN"] == 10.0

    @pytest.mark.parametrize("written", [None, True, 0, -1, "180", float("nan")])
    def test_an_entry_with_no_usable_limit_keeps_the_fixed_budget(self, written):
        ns = _exec_client(ToolFunctionGenerator().generate_mcp_client_code([]))
        entry = {"transport": "http", "untrusted": False, "relay_bound": True}
        if written is not None:
            entry["relay_timeout"] = written

        assert ns["_normalize"]("warehouse", entry).call_budget == 105.0

    def test_a_call_waits_its_servers_budget(self):
        # The client's timeout and the deadline the send and the reply read
        # run under: a reply read on the fixed deadline would cut a 180 s
        # answer at 85 s on the computer.
        import contextlib
        import time

        ns = _exec_client(
            ToolFunctionGenerator().generate_mcp_client_code(
                [self._relayed(timeout_seconds=180)], working_dir="/work"
            )
        )
        seen: dict[str, float] = {}

        @contextlib.contextmanager
        def _client_for(cfg, timeout):
            seen["client"] = timeout
            yield object()

        class _Response:
            status_code = 200
            headers: dict = {}

            def raise_for_status(self):
                return None

        @contextlib.contextmanager
        def _post(client, cfg, url, body, headers, *, deadline):
            seen["send"] = deadline - time.monotonic()
            yield _Response()

        def _parse_http_reply(response, want_id, server_name, deadline=None):
            seen["read"] = deadline - time.monotonic()
            return {"jsonrpc": "2.0", "id": want_id, "result": {}}

        ns["_ensure_http_server"] = lambda name, discovery=False: {
            "mode": "legacy",
            "version": "2025-11-25",
        }
        ns["_resolve_http"] = lambda cfg, discovery=False: (
            "https://relay.example.com/v1/egress/grant-1",
            {},
        )
        ns["_client_for"] = _client_for
        ns["_post"] = _post
        ns["_parse_http_reply"] = _parse_http_reply

        ns["_http_tools_call"]("warehouse", "query", {})

        assert seen["client"] == 230.0
        assert 225.0 < seen["send"] <= 230.0
        assert 225.0 < seen["read"] <= 230.0


class TestNotRun:
    """A call the relay refused, or whose session never opened, reads the same
    in process as through the supervisor: ``<server>.<tool> was not run: ...``."""

    @staticmethod
    def _ns(relay_code: str | None = None, handshake_error: str | None = None):
        import contextlib

        import httpx

        ns = _exec_client(
            ToolFunctionGenerator().generate_mcp_client_code(
                [TestRelayTimeLimit._relayed()], working_dir="/work"
            )
        )

        def _ensure_http_server(name, discovery=False):
            if handshake_error:
                raise ns["_NotSent"](handshake_error)
            return {"mode": "legacy", "version": "2025-11-25"}

        @contextlib.contextmanager
        def _client_for(cfg, timeout):
            yield object()

        @contextlib.contextmanager
        def _post(client, cfg, url, body, headers, *, deadline):
            yield httpx.Response(402, headers={"x-relay-error": relay_code or ""})

        ns["_ensure_http_server"] = _ensure_http_server
        ns["_resolve_http"] = lambda cfg, discovery=False: (
            "https://relay.example.com/v1/egress/grant-1",
            {},
        )
        ns["_client_for"] = _client_for
        ns["_post"] = _post
        return ns

    def test_a_relay_refusal_names_the_call(self, capsys):
        ns = self._ns(relay_code="credits_exhausted")

        with pytest.raises(ns["_NotSent"]) as error:
            ns["_call_mcp_tool_http"]("warehouse", "query", {})

        hint = ns["_RELAY_ERROR_HINTS"]["credits_exhausted"]
        assert str(error.value) == (
            "warehouse.query was not run: MCP server warehouse: relay rejected "
            f"the call [credits_exhausted]: {hint}"
        )
        assert error.value.reason == "not_sent"
        # Nothing ran, so there is no failed call to dump.
        assert "Error Type" not in capsys.readouterr().err

    def test_a_session_that_never_opened_names_the_call(self):
        ns = self._ns(handshake_error="Failed to initialize remote MCP server warehouse: x")

        with pytest.raises(ns["_NotSent"]) as error:
            ns["_call_mcp_tool_http"]("warehouse", "query", {})

        assert str(error.value) == (
            "warehouse.query was not run: Failed to initialize remote MCP server "
            "warehouse: x"
        )

    def test_a_refusal_after_the_send_may_have_run(self):
        ns = self._ns(relay_code="wall_clock")

        with pytest.raises(RuntimeError) as error:
            ns["_call_mcp_tool_http"]("warehouse", "query", {})

        assert not isinstance(error.value, ns["_NotSent"])
        assert "was not run" not in str(error.value)
