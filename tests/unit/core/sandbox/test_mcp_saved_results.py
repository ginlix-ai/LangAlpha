"""``save_results``: a copy of each successful reply, kept in the calling
thread's folder.

From the bundle's meta to the composed client's file write: a server whose
trusted config opts in leaves every successful reply on disk, an error reply
or an opted-out server leaves nothing, and a copy that cannot be written never
costs the call its value.
"""

import json
import os
import types

import pytest

from harness.config.core import MCPServerConfig
from harness.config.plugins import BUNDLES_DIR, ServerMeta, _server
from harness.core.paths import WorkspaceLayout
from harness.core.sandbox.assets import _compute_sandbox_manifest
from harness.core.tool_generator import ToolFunctionGenerator

ARGS = {"channel": "jobs.greenhouse", "inputs": {"board": "stripe", "limit": 5}}
OK = {
    "content": [{"type": "text", "text": '{"rows": [1, 2], "note": "café"}'}],
    "isError": False,
}


def _paid(**overrides) -> MCPServerConfig:
    return MCPServerConfig(
        name="monid",
        transport="http",
        url="http://127.0.0.1:7782/mcp",
        auth="monid_account",
        relay=True,
        **{"save_results": True, **overrides},
    )


def _free() -> MCPServerConfig:
    return MCPServerConfig(name="news", transport="http", url="https://n.example/mcp")


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    """A split computer: root ``tmp_path``, the turn's folder ``acme``, with
    the folder's tool view where the server points the client at it, and the
    cwd somewhere else entirely."""
    folder = tmp_path / "acme"
    view = folder / WorkspaceLayout.MCP_CLIENT_CONFIG_FILE
    view.parent.mkdir(parents=True)
    view.write_text(json.dumps({"servers": {"monid": {}, "news": {}}}))
    monkeypatch.setenv("LANGALPHA_WORKSPACE_CONFIG", str(view))
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    return folder


def _client(tmp_path, servers) -> dict:
    code = ToolFunctionGenerator().generate_mcp_client_code(
        servers, working_dir=str(tmp_path), fold_union=False
    )
    ns: dict = {}
    exec(compile(code, "mcp_client.py", "exec"), ns)  # noqa: S102 - generated client
    return ns


def _saved(folder, server="monid") -> list[str]:
    directory = folder / WorkspaceLayout.TOOL_RESULTS_DIR / server
    return sorted(os.listdir(directory)) if directory.exists() else []


THREAD = "abcd1234"


class TestPlumbing:
    def test_a_bundle_meta_reaches_the_server_config(self):
        on = _server(
            "monid",
            {"type": "streamable-http", "url": "http://x/mcp"},
            ServerMeta(save_results=True),
        )
        off = _server(
            "news", {"type": "streamable-http", "url": "http://x/mcp"}, ServerMeta()
        )
        assert on.save_results is True
        assert off.save_results is False

    def test_the_monid_server_opts_in(self):
        block = json.loads((BUNDLES_DIR / "alternative_data" / "plugin.json").read_text())
        meta = ServerMeta(**block["extensions"]["ai.langalpha"]["servers"]["monid"])
        assert meta.save_results is True

    def test_an_upload_cannot_set_it(self):
        from src.server.services.plugins.extension import _BUNDLE_ONLY

        assert "save_results" in _BUNDLE_ONLY

    def test_only_a_trusted_entry_carries_the_flag(self):
        user = MCPServerConfig(
            name="mine",
            transport="http",
            url="https://u.example/mcp",
            source="user",
            save_results=True,
        )
        servers = ToolFunctionGenerator().generate_client_config(
            [_paid(), _free(), user]
        )["servers"]
        assert servers["monid"]["save_results"] is True
        assert "save_results" not in servers["news"]
        assert "save_results" not in servers["mine"]

    def test_the_client_refuses_it_on_an_untrusted_entry(self, tmp_path):
        ns = _client(tmp_path, [])
        normalize = ns["_normalize"]
        assert normalize("a", {"untrusted": False, "save_results": True}).save_results
        assert not normalize(
            "a", {"untrusted": True, "save_results": True}
        ).save_results
        # A missing trust flag fails closed, so the copy does too.
        assert not normalize("a", {"save_results": True}).save_results
        assert not normalize(
            "a", {"untrusted": False, "save_results": "yes"}
        ).save_results

    @pytest.mark.asyncio
    async def test_turning_it_on_regenerates_the_client_and_nothing_else_moves(self):
        class _Provider:
            mounts_livefs = False

        async def version(*servers):
            sandbox = types.SimpleNamespace(
                config=types.SimpleNamespace(config_file_dir=None),
                provider=_Provider(),
                _builtin_servers=lambda: list(servers),
                _compute_tool_schema_hash=lambda: "",
                _compute_user_mcp_config_hash=lambda: "",
            )
            return (await _compute_sandbox_manifest(sandbox))["modules"]["tool_modules"]

        off = await version(_paid(save_results=False), _free())
        on = await version(_paid(), _free())
        assert "builtin_save_results" not in off["source_versions"]
        assert on["source_versions"]["builtin_save_results"] == "monid"
        assert on["version"] != off["version"]


class TestSave:
    def test_a_success_is_saved_and_the_reply_says_where(self, tmp_path, workspace):
        ns = _client(tmp_path, [_paid()])

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, OK)

        (name,) = _saved(workspace)
        assert name.endswith(".json") and "-run_channel-" in name
        rel = f"{WorkspaceLayout.TOOL_RESULTS_DIR}/monid/{name}"
        assert value == {"rows": [1, 2], "note": "café", "saved_to": rel}
        raw = (workspace / rel).read_text(encoding="utf-8")
        assert "café" in raw  # ensure_ascii=False
        record = json.loads(raw)
        assert record["server"] == "monid"
        assert record["tool"] == "run_channel"
        assert record["arguments"] == ARGS
        assert record["saved_at"].endswith("+00:00")
        # The reply as the server gave it, without the path added to it.
        assert record["result"] == {"rows": [1, 2], "note": "café"}
        # Written whole and renamed: no temp file is left beside it.
        assert all(not n.startswith(".") for n in _saved(workspace))

    def test_a_reply_that_is_not_an_object_is_saved_and_returned_as_is(
        self, tmp_path, workspace
    ):
        ns = _client(tmp_path, [_paid()])
        envelope = {"content": [{"type": "text", "text": "[1, 2, 3]"}]}

        assert ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, envelope) == [
            1,
            2,
            3,
        ]
        (name,) = _saved(workspace)
        record = json.loads(
            (workspace / WorkspaceLayout.TOOL_RESULTS_DIR / "monid" / name).read_text()
        )
        assert record["result"] == [1, 2, 3]

    @pytest.mark.parametrize(
        "envelope",
        [
            {"content": [{"type": "text", "text": "quota exhausted"}], "isError": True},
            {"content": [{"type": "text", "text": '{"error": "unknown channel"}'}]},
        ],
        ids=["isError", "error-field"],
    )
    def test_an_error_is_not_saved(self, tmp_path, workspace, envelope):
        ns = _client(tmp_path, [_paid()])

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, envelope)

        assert _saved(workspace) == []
        assert not (isinstance(value, dict) and "saved_to" in value)

    def test_an_opted_out_server_is_not_saved(self, tmp_path, workspace):
        ns = _client(tmp_path, [_paid(), _free()])

        value = ns["_finalize_mcp_result"]("news", "search", {"q": "x"}, OK)

        assert value == {"rows": [1, 2], "note": "café"}
        assert not (workspace / WorkspaceLayout.TOOL_RESULTS_DIR).exists()

    def test_the_oldest_go_past_the_cap_and_nothing_else(self, tmp_path, workspace):
        ns = _client(tmp_path, [_paid()])
        keep = ns["_SAVED_RESULTS_KEEP"]
        directory = workspace / WorkspaceLayout.TOOL_RESULTS_DIR / "monid"
        directory.mkdir(parents=True)
        old = [
            f"20200101T000000.{i:06d}Z-run_channel-0123abcd.json"
            for i in range(keep + 5)
        ]
        for name in old:
            (directory / name).write_text("{}")
        (directory / "notes.json").write_text("{}")  # the agent's own file
        stale = directory / ".x.json.1.deadbeef.tmp"
        stale.write_text("")
        os.utime(stale, (0, 0))

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, OK)

        left = set(os.listdir(directory))
        newest = value["saved_to"].rsplit("/", 1)[1]
        assert newest in left
        assert "notes.json" in left
        assert stale.name not in left
        kept = sorted(left - {"notes.json"})
        assert len(kept) == keep
        # The six oldest went: five over the cap, plus room for the new one.
        assert kept[0] == old[6]

    def test_a_failed_write_never_fails_the_call(self, tmp_path, workspace, capsys):
        ns = _client(tmp_path, [_paid()])
        # A file where the folder should be: the directory cannot be made.
        blocker = workspace / WorkspaceLayout.TOOL_RESULTS_DIR
        blocker.parent.mkdir(parents=True, exist_ok=True)
        blocker.write_text("")

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, OK)

        assert value == {"rows": [1, 2], "note": "café"}
        err = capsys.readouterr().err.strip().splitlines()
        assert len(err) == 1 and "monid.run_channel reply was not saved" in err[0]

    def test_a_call_in_a_thread_saves_into_that_threads_folder(
        self, tmp_path, workspace, monkeypatch
    ):
        folder = workspace / WorkspaceLayout.tool_results_subdir(THREAD)
        monkeypatch.setenv("LANGALPHA_TOOL_RESULTS_DIR", str(folder))
        ns = _client(tmp_path, [_paid()])

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, OK)

        (name,) = os.listdir(folder / "monid")
        assert value["saved_to"] == (
            f"{WorkspaceLayout.TOOL_RESULTS_DIR}/{THREAD}/monid/{name}"
        )
        # A shared workspace's file routes gate it as that thread's folder.
        from src.server.services.thread_folders import thread_folder_name

        assert thread_folder_name(value["saved_to"]) == THREAD
        assert _saved(workspace) == []

    def test_a_job_in_a_thread_is_told_its_folder(self):
        from harness.core.sandbox import execution
        from harness.core.sandbox._shared import TOOL_RESULTS_ENV
        from harness.core.sandbox.jobs.runner import JobContext

        folder = WorkspaceLayout("/home/workspace/acme")
        sandbox = types.SimpleNamespace(
            workspace=lambda: folder,
            layout=types.SimpleNamespace(cli_token="/tok"),
        )
        ref = types.SimpleNamespace(trace_path="/t", state_dir="/s")

        env = execution._job_env(sandbox, ref, JobContext(thread_id=THREAD))
        threadless = execution._job_env(sandbox, ref, JobContext())

        assert env[TOOL_RESULTS_ENV] == folder.join(
            WorkspaceLayout.tool_results_subdir(THREAD)
        )
        assert TOOL_RESULTS_ENV not in threadless

    def test_a_view_found_elsewhere_spells_the_path_absolute(
        self, tmp_path, monkeypatch
    ):
        view = tmp_path / "odd" / "view.json"
        view.parent.mkdir()
        view.write_text(json.dumps({"servers": {"monid": {}}}))
        monkeypatch.setenv("LANGALPHA_WORKSPACE_CONFIG", str(view))
        monkeypatch.chdir(tmp_path)
        ns = _client(tmp_path, [_paid()])

        value = ns["_finalize_mcp_result"]("monid", "run_channel", ARGS, OK)

        assert os.path.isabs(value["saved_to"])
        assert os.path.isfile(value["saved_to"])
