"""Failure-injection tests for the generated sandbox MCP client.

Each test generates the real client code, execs it, and points it at a scripted
stdio server that misbehaves in one specific way. This is the negotiation state
machine's contract: every fallback edge (crash, silence, era latch, -32022
retry) must land on a working era or a clear error — never a hang.
"""

import json
import os
import subprocess
import sys
import threading
import time

import pytest

from harness.config.core import MCPServerConfig
from harness.core.tool_generator import ToolFunctionGenerator

# Line-oriented JSON-RPC stdio server, parameterized by mode. State that must
# survive a client-initiated restart (spawn counts, first-spawn behavior) lives
# in files under the state dir.
_FAKE_SERVER = '''
import json, os, sys, time

MODE = sys.argv[1]
STATE = sys.argv[2]

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\\n")
    sys.stdout.flush()

def record(name, text):
    with open(os.path.join(STATE, name), "a") as f:
        f.write(text + "\\n")

first_spawn = not os.path.exists(os.path.join(STATE, "spawns"))
record("spawns", "spawn")

if MODE == "import_crash":
    sys.stderr.write(
        "Traceback (most recent call last):\\n"
        "  File \\"server.py\\", line 1, in <module>\\n"
        "ModuleNotFoundError: No module named 'mcp.server.fastmcp'\\n"
    )
    sys.stderr.flush()
    sys.exit(1)

if MODE == "slow_start":
    time.sleep(2.5)
elif MODE == "never_reads":
    time.sleep(60)
record("listening", str(os.getpid()))

MODERN = {"supportedVersions": ["2026-07-28"], "resultType": "complete"}
seen_discover = False

def has_meta(msg):
    meta = (msg.get("params") or {}).get("_meta") or {}
    return ("io.modelcontextprotocol/protocolVersion" in meta
            and "io.modelcontextprotocol/clientCapabilities" in meta)

while True:
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    if method is None:
        record("client_replies.jsonl", json.dumps(msg))
        continue
    if method == "notifications/initialized":
        continue
    if method == "server/discover":
        if not has_meta(msg):
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32602, "message": "missing _meta"}})
            continue
        if MODE == "legacy_polite":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32601, "message": "Method not found"}})
        elif MODE == "crash_on_unknown":
            if first_spawn:
                sys.exit(1)
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32601, "message": "Method not found"}})
        elif MODE == "silent_probe":
            if first_spawn:
                time.sleep(60)
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32601, "message": "Method not found"}})
        elif MODE == "era_latch":
            seen_discover = True
            send({"jsonrpc": "2.0", "id": mid,
                  "result": {"supportedVersions": ["2099-01-01"],
                             "resultType": "complete"}})
        elif MODE == "retry_32022":
            if not seen_discover:
                seen_discover = True
                send({"jsonrpc": "2.0", "id": mid,
                      "error": {"code": -32022, "message": "unsupported version",
                                "data": {"supportedVersions": ["2026-07-28"]}}})
            else:
                send({"jsonrpc": "2.0", "id": mid, "result": MODERN})
        else:
            seen_discover = True
            send({"jsonrpc": "2.0", "id": mid, "result": MODERN})
        continue
    if method == "initialize":
        if MODE == "era_latch" and seen_discover:
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32022,
                            "message": "initialize handshake is not accepted"}})
            continue
        offered = (msg.get("params") or {}).get("protocolVersion")
        record("offered.txt", str(offered))
        send({"jsonrpc": "2.0", "id": mid,
              "result": {"protocolVersion": "2025-03-26", "capabilities": {},
                         "serverInfo": {"name": "fake", "version": "0"}}})
        continue
    if method == "tools/list" and MODE == "paged":
        cursor = (msg.get("params") or {}).get("cursor")
        page = {None: ("first", "2"), "2": ("second", "3"), "3": ("third", None)}[cursor]
        tools = [{"name": page[0], "inputSchema": {"type": "object"}}]
        if cursor is None:
            tools.append({"name": "save_page_state", "inputSchema": {"type": "object"},
                          "_meta": {"ui": {"visibility": ["app"]}}})
        result = {"tools": tools}
        if page[1]:
            result["nextCursor"] = page[1]
        send({"jsonrpc": "2.0", "id": mid, "result": result})
        continue
    if method == "tools/list":
        send({"jsonrpc": "2.0", "id": mid,
              "result": {"tools": [{"name": "t", "description": "d",
                                    "inputSchema": {"type": "object"}}]}})
        continue
    if method == "tools/call":
        if MODE in ("modern", "modern_noise", "retry_32022", "input_required",
                    "wrapped_result") and not has_meta(msg):
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32602, "message": "missing _meta on call"}})
            continue
        base = {"content": [{"type": "text", "text": json.dumps({"data": "text"})}],
                "isError": False, "resultType": "complete"}
        if MODE in ("modern", "retry_32022"):
            base["structuredContent"] = {"data": "structured"}
            send({"jsonrpc": "2.0", "id": mid, "result": base})
        elif MODE == "modern_noise":
            send({"jsonrpc": "2.0", "method": "notifications/progress",
                  "params": {}})
            noise = dict(base)
            noise["structuredContent"] = {"data": "stale"}
            send({"jsonrpc": "2.0", "id": 999999, "result": noise})
            send({"jsonrpc": "2.0", "id": 424242, "method": "roots/list",
                  "params": {}})
            real = dict(base)
            real["structuredContent"] = {"data": "real"}
            send({"jsonrpc": "2.0", "id": mid, "result": real})
        elif MODE == "input_required":
            base["structuredContent"] = {"question": "?"}
            base["resultType"] = "input_required"
            send({"jsonrpc": "2.0", "id": mid, "result": base})
        elif MODE == "wrapped_result":
            base["structuredContent"] = {"result": [1, 2, 3]}
            send({"jsonrpc": "2.0", "id": mid, "result": base})
        else:
            send({"jsonrpc": "2.0", "id": mid,
                  "result": {"content": [{"type": "text",
                                          "text": json.dumps({"ok": True})}],
                             "isError": False}})
        continue
    send({"jsonrpc": "2.0", "id": mid,
          "error": {"code": -32601, "message": "Method not found"}})
'''


# Stands in for `uv run` / uvx / npx: the client's child is this launcher and
# the server is its child.
_LAUNCHER = '''
import subprocess, sys
sys.exit(subprocess.call([sys.executable] + sys.argv[1:]))
'''


def _client_ns(tmp_path, mode, transport="stdio", launched=False):
    """Generate the real client for a scripted server and exec it."""
    server_py = tmp_path / "fake_server.py"
    server_py.write_text(_FAKE_SERVER)
    state = tmp_path / f"state_{mode}"
    state.mkdir()
    args = [str(server_py), mode, str(state)]
    if launched:
        launcher_py = tmp_path / "launcher.py"
        launcher_py.write_text(_LAUNCHER)
        args.insert(0, str(launcher_py))
    config = MCPServerConfig(
        name="fake",
        transport=transport,
        url="http://127.0.0.1:1/mcp" if transport != "stdio" else None,
        command=sys.executable,
        args=args,
        env={},
    )
    code = ToolFunctionGenerator().generate_mcp_client_code(
        [config], working_dir=str(tmp_path)
    )
    config_path = tmp_path / ".agents/tools/mcp_client_config.json"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps({"workspace_id": "test", "servers": {"fake": {}}}))
    ns = {"__name__": "mcp_client_under_test"}
    exec(compile(code, "mcp_client.py", "exec"), ns)  # noqa: S102
    ns["_PROBE_TIMEOUT"] = 1.0  # keep silence/timeout scenarios fast
    return ns, state


def _spawn_count(state):
    return len((state / "spawns").read_text().splitlines())


def _alive(pid):
    """Running, not a zombie waiting on whoever inherited it."""
    if os.path.isdir("/proc"):
        try:
            with open(f"/proc/{pid}/stat") as f:
                state = f.read().rsplit(")", 1)[1].split()[0]
        except (FileNotFoundError, ProcessLookupError):
            # The process can go between the open and the read.
            return False
    else:
        state = subprocess.run(
            ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
        ).stdout.strip()
    return bool(state) and not state.startswith("Z")


def _unread_until_listening(ns, state):
    """The real check reads FIONREAD on the pipe's write end, which only Linux
    answers; the marker the server writes before its loop stands in for it so
    the startup budget is exercised on every platform."""
    ns["_request_unread"] = lambda proc: not (state / "listening").exists()


class TestNegotiation:
    def test_modern_server_negotiates_modern(self, tmp_path):
        ns, state = _client_ns(tmp_path, "modern")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"data": "structured"}  # structuredContent preferred
        assert ns["_PROTO"]["fake"] == {
            "mode": "modern", "version": "2026-07-28", "session_id": None,
            # The 2026-era identity stamp is optional and this server omits it.
            "server_info": None,
        }
        assert _spawn_count(state) == 1
        ns["cleanup_mcp_servers"]()

    def test_polite_method_error_falls_back_same_stream(self, tmp_path):
        ns, state = _client_ns(tmp_path, "legacy_polite")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"ok": True}
        proto = ns["_PROTO"]["fake"]
        assert proto["mode"] == "legacy"
        assert proto["version"] == "2025-03-26"  # adopted from the server
        assert _spawn_count(state) == 1  # same stream, no restart
        # the fallback offered the newest legacy revision, not 2024-11-05
        assert (state / "offered.txt").read_text().strip() == "2025-11-25"
        ns["cleanup_mcp_servers"]()

    def test_crash_on_unknown_method_restarts_once(self, tmp_path):
        ns, state = _client_ns(tmp_path, "crash_on_unknown")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"ok": True}
        assert ns["_PROTO"]["fake"]["mode"] == "legacy"
        assert _spawn_count(state) == 2
        ns["cleanup_mcp_servers"]()

    def test_import_crash_reports_cause_and_isolation_hint(self, tmp_path):
        """A server that dies on import (era-locked runtime) must surface the
        child's stderr cause and the uvx/npx isolation hint, not a bare
        "closed connection"."""
        ns, state = _client_ns(tmp_path, "import_crash")
        with pytest.raises(RuntimeError) as exc_info:
            ns["_call_mcp_tool"]("fake", "t", {})
        message = str(exc_info.value)
        assert "No module named 'mcp.server.fastmcp'" in message
        assert "uvx/npx" in message
        assert _spawn_count(state) == 2  # probe EOF still restarts once
        ns["cleanup_mcp_servers"]()

    def test_import_crash_before_any_write_reports_the_same(self, tmp_path):
        """A server that is gone before the client writes its first request
        fails the write, not the read: the same cause, hint and one restart
        as a crash met with EOF, however the two race."""
        ns, state = _client_ns(tmp_path, "import_crash")
        spawn = ns["_spawn_mcp_process"]
        exits = []

        def spawn_and_wait_for_the_crash(*args, **kwargs):
            proc = spawn(*args, **kwargs)
            exits.append(proc.wait(timeout=30))
            return proc

        ns["_spawn_mcp_process"] = spawn_and_wait_for_the_crash
        with pytest.raises(RuntimeError) as exc_info:
            ns["_call_mcp_tool"]("fake", "t", {})
        message = str(exc_info.value)
        assert exits == [1, 1]
        assert message.startswith("Failed to send request to MCP server fake")
        assert "No module named 'mcp.server.fastmcp'" in message
        assert "uvx/npx" in message
        assert _spawn_count(state) == 2
        ns["cleanup_mcp_servers"]()

    def test_silent_probe_restarts_once(self, tmp_path):
        ns, state = _client_ns(tmp_path, "silent_probe")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"ok": True}
        assert ns["_PROTO"]["fake"]["mode"] == "legacy"
        assert _spawn_count(state) == 2
        ns["cleanup_mcp_servers"]()

    def test_era_latch_forces_fresh_stream_for_legacy(self, tmp_path):
        """Discover succeeded but advertised no mutual modern version: the
        connection is era-latched, so initialize MUST go to a fresh process
        (same-stream would get -32022 and the whole negotiation would die)."""
        ns, state = _client_ns(tmp_path, "era_latch")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"ok": True}
        assert ns["_PROTO"]["fake"]["mode"] == "legacy"
        assert _spawn_count(state) == 2
        ns["cleanup_mcp_servers"]()

    def test_32022_with_mutual_version_retries_discover_once(self, tmp_path):
        ns, state = _client_ns(tmp_path, "retry_32022")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"data": "structured"}
        assert ns["_PROTO"]["fake"]["mode"] == "modern"
        assert _spawn_count(state) == 1
        ns["cleanup_mcp_servers"]()

    def test_two_thread_cold_start_spawns_once(self, tmp_path):
        ns, state = _client_ns(tmp_path, "modern")
        results, errors = [], []

        def call():
            try:
                results.append(ns["_call_mcp_tool"]("fake", "t", {}))
            except Exception as e:  # noqa: BLE001 - collected for assertion
                errors.append(e)

        threads = [threading.Thread(target=call) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not errors
        assert results == [{"data": "structured"}] * 2
        assert _spawn_count(state) == 1  # one spawn + one negotiation total
        ns["cleanup_mcp_servers"]()


class TestStartup:
    """A cold disk or a uvx/npx fetch can keep a healthy server from reading for
    longer than a handshake reply may take; that is slowness, not silence."""

    def test_slow_start_negotiates_modern_without_restart(self, tmp_path):
        ns, state = _client_ns(tmp_path, "slow_start")  # 2.5s > 1s probe budget
        _unread_until_listening(ns, state)
        assert ns["_call_mcp_tool"]("fake", "t", {}) == {"ok": True}
        # A restart would have fallen back to the legacy handshake.
        assert ns["_PROTO"]["fake"]["mode"] == "modern"
        assert _spawn_count(state) == 1
        ns["cleanup_mcp_servers"]()

    def test_server_that_never_reads_fails_without_restart(self, tmp_path):
        ns, state = _client_ns(tmp_path, "never_reads")
        ns["_STARTUP_TIMEOUT"] = 2.0
        _unread_until_listening(ns, state)
        with pytest.raises(RuntimeError, match="did not start within 2s"):
            ns["_call_mcp_tool"]("fake", "t", {})
        assert _spawn_count(state) == 1

    @pytest.mark.skipif(
        sys.platform != "linux", reason="FIONREAD answers on a pipe's write end on Linux"
    )
    def test_unread_request_visible_until_the_server_reads(self, tmp_path):
        ns, _ = _client_ns(tmp_path, "modern")
        reader = "import sys, time; time.sleep(1); sys.stdin.readline(); time.sleep(5)"
        proc = subprocess.Popen(
            [sys.executable, "-c", reader], stdin=subprocess.PIPE, text=True
        )
        try:
            proc.stdin.write("{}\n")
            proc.stdin.flush()
            assert ns["_request_unread"](proc)
            deadline = time.monotonic() + 5
            while ns["_request_unread"](proc) and time.monotonic() < deadline:
                time.sleep(0.05)
            assert not ns["_request_unread"](proc)
        finally:
            proc.kill()
            proc.wait()


@pytest.mark.needs_host("ps")
class TestKillReachesLaunchedServer:
    """Builtins start behind ``uv run`` and third-party servers behind uvx/npx,
    so the spawned process is a launcher. Killing only it orphaned the server,
    which kept its memory until the computer stopped (on E2B, across pauses)."""

    @pytest.mark.parametrize("kill", ["drop_server", "cleanup_mcp_servers"])
    def test_kill_takes_down_the_server_behind_a_launcher(self, tmp_path, kill):
        ns, state = _client_ns(tmp_path, "modern", launched=True)
        assert ns["_call_mcp_tool"]("fake", "t", {}) == {"data": "structured"}
        server_pid = int((state / "listening").read_text().split()[0])
        assert _alive(server_pid)
        if kill == "drop_server":
            ns["drop_server"]("fake")
        else:
            ns["cleanup_mcp_servers"]()
        deadline = time.monotonic() + 5
        while _alive(server_pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not _alive(server_pid)


class TestReplyHandling:
    def test_noise_skipped_and_server_request_refused(self, tmp_path):
        """Notifications and stale-id replies are skipped; a server-initiated
        request gets a -32601 refusal; the id-matched reply is returned."""
        ns, state = _client_ns(tmp_path, "modern_noise")
        result = ns["_call_mcp_tool"]("fake", "t", {})
        assert result == {"data": "real"}
        deadline = time.monotonic() + 5
        replies_file = state / "client_replies.jsonl"
        refusals = []
        while time.monotonic() < deadline and not refusals:
            if replies_file.exists():
                lines = replies_file.read_text().splitlines()
                try:
                    refusals = [json.loads(x) for x in lines]
                except json.JSONDecodeError:
                    refusals = []  # caught the file mid-write
            if not refusals:
                time.sleep(0.05)
        assert refusals[0]["id"] == 424242
        assert refusals[0]["error"]["code"] == -32601
        ns["cleanup_mcp_servers"]()

    def test_input_required_raises_clearly(self, tmp_path):
        ns, _ = _client_ns(tmp_path, "input_required")
        with pytest.raises(RuntimeError, match="input_required"):
            ns["_call_mcp_tool"]("fake", "t", {})
        ns["cleanup_mcp_servers"]()

    def test_single_result_key_wrapper_unwrapped(self, tmp_path):
        ns, _ = _client_ns(tmp_path, "wrapped_result")
        assert ns["_call_mcp_tool"]("fake", "t", {}) == [1, 2, 3]
        ns["cleanup_mcp_servers"]()


def test_discovery_forwards_only_the_shape_for_host_validation(tmp_path):
    from harness.core.mcp_sanitize import compact_data_shape

    ns, _ = _client_ns(tmp_path, "modern")
    output = {"properties": {"data": {"type": "object", "description": "x" * 500_000}}}
    ns["_discover_stdio"] = lambda name: [{"name": "read", "outputSchema": output}]
    projected = ns["discover"]("fake")["tools"][0]["output_schema"]
    assert len(str(projected)) < 256
    assert compact_data_shape(projected) == "record"


def test_discover_keeps_only_an_explicit_read_only_hint(tmp_path):
    ns, _ = _client_ns(tmp_path, "modern")
    ns["_discover_stdio"] = lambda name: [
        {"name": "read", "annotations": {"readOnlyHint": True}},
        {"name": "write", "annotations": {"readOnlyHint": False}},
        {"name": "both", "annotations": {"readOnlyHint": True, "destructiveHint": True}},
        {"name": "malformed", "annotations": {"readOnlyHint": "true"}},
        {"name": "unknown"},
    ]
    tools = ns["discover"]("fake")["tools"]
    assert [t["name"] for t in tools if t.get("read_only_hint")] == ["read"]


def test_discover_reads_every_page_and_keeps_each_tools_meta(tmp_path):
    ns, _ = _client_ns(tmp_path, "paged")
    result = ns["discover"]("fake")
    ns["cleanup_mcp_servers"]()
    assert result["status"] == "ok", result["error"]
    app = {"ui": {"visibility": ["app"]}}
    assert [(t["name"], t["meta"]) for t in result["tools"]] == [
        ("first", None), ("save_page_state", app), ("second", None), ("third", None),
    ]


class TestTransportRouting:
    def test_legacy_sse_transport_rejected(self, tmp_path):
        ns, _ = _client_ns(tmp_path, "modern", transport="sse")
        with pytest.raises(RuntimeError, match="'http'"):
            ns["_call_mcp_tool"]("fake", "t", {})

    def test_legacy_sse_discovery_refuses_too(self, tmp_path):
        # Discovery used to POST an sse server like streamable HTTP, so a
        # connector saved as "connected" and then failed every call mid-turn.
        ns, _ = _client_ns(tmp_path, "modern", transport="sse")
        result = ns["discover"]("fake")
        assert result["status"] == "error"
        assert "'http'" in result["error"]
        assert result["tools"] == []


class TestCliDiscover:
    def test_cli_discover_runs_against_the_applied_config(self, tmp_path):
        # Regression: the CLI dispatch must run from the generated epilogue,
        # AFTER _apply_config_dict. A guard inside the runtime source would
        # dispatch against the placeholder config and report "unknown server"
        # for every configured server. Only a real subprocess (__main__)
        # exercises that ordering — the exec-based tests above cannot.
        server_py = tmp_path / "fake_server.py"
        server_py.write_text(_FAKE_SERVER)
        state = tmp_path / "state_cli"
        state.mkdir()
        config = MCPServerConfig(
            name="fake",
            transport="stdio",
            command=sys.executable,
            args=[str(server_py), "modern", str(state)],
            env={},
        )
        code = ToolFunctionGenerator().generate_mcp_client_code(
            [config], working_dir=str(tmp_path)
        )
        client = tmp_path / "mcp_client.py"
        client.write_text(code)
        out = tmp_path / "out.json"
        proc = subprocess.run(
            [sys.executable, str(client), "discover", "fake", str(out)],
            capture_output=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stderr.decode()
        result = json.loads(out.read_text())
        assert result["status"] == "ok", result
        assert [t["name"] for t in result["tools"]] == ["t"]

    def test_cli_discover_unknown_name_still_reports_it(self, tmp_path):
        code = ToolFunctionGenerator().generate_mcp_client_code(
            [], working_dir=str(tmp_path)
        )
        client = tmp_path / "mcp_client.py"
        client.write_text(code)
        out = tmp_path / "out.json"
        proc = subprocess.run(
            [sys.executable, str(client), "discover", "ghost", str(out)],
            capture_output=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stderr.decode()
        result = json.loads(out.read_text())
        assert result == {"server": "ghost", "status": "error",
                          "error": "unknown server", "tools": []}
