"""The network a Docker sandbox joins and the addresses its previews publish on.

On the default bridge a sandbox joins a network of its own that keeps
containers from reaching one another; a preview port publishes on loopback,
and on the bridge gateway too where the server dials it from a container.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import DockerConfig
from harness.core.sandbox.providers import _docker_network as docker_network
from harness.core.sandbox.providers import docker as docker_provider
from harness.core.sandbox.providers._docker_network import SANDBOX_NETWORK
from harness.core.sandbox.providers.docker import DockerProvider, DockerRuntime
from tests.unit.core.sandbox.docker_fakes import (
    Forwarders,
    make_mock_container,
    stub_sandbox_network,
)

_ensure_sandbox_network = docker_network._ensure_sandbox_network
_server_gateway = docker_network._server_gateway


@pytest.fixture(autouse=True)
def _sandbox_network_exists(monkeypatch):
    stub_sandbox_network(monkeypatch)


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


class TestDockerSandboxNetwork:
    def _client(self, *, existing=None, conflict=False):
        from aiodocker.exceptions import DockerError

        client = MagicMock()
        inspected = []

        async def query(path, *args, **kwargs):
            inspected.append(path)
            if existing is None or (conflict and len(inspected) == 1):
                raise DockerError(404, {"message": "not found"})
            return existing

        client._query_json = AsyncMock(side_effect=query)
        client.networks.create = AsyncMock(
            side_effect=DockerError(409, {"message": "exists"}) if conflict else None
        )
        return client

    @pytest.mark.asyncio
    async def test_a_missing_network_is_made_without_inter_container_traffic(self):
        client = self._client()
        assert await _ensure_sandbox_network(client) == SANDBOX_NETWORK
        config = client.networks.create.call_args.args[0]
        assert config["Name"] == SANDBOX_NETWORK
        assert config["Driver"] == "bridge"
        assert config["Options"] == {
            "com.docker.network.bridge.enable_icc": "false",
            # A fixed interface name, for the host firewall's rules to match.
            "com.docker.network.bridge.name": "br-langalpha",
        }
        assert len("br-langalpha") <= 15  # Linux's limit on an interface name

    @pytest.mark.asyncio
    async def test_one_another_worker_made_is_used(self):
        client = self._client(
            existing={"Options": {"com.docker.network.bridge.enable_icc": "false"}},
            conflict=True,
        )
        assert await _ensure_sandbox_network(client) == SANDBOX_NETWORK

    @pytest.mark.asyncio
    async def test_one_that_lets_containers_reach_each_other_is_refused(self):
        client = self._client(existing={"Options": {}})
        with pytest.raises(RuntimeError, match="reach one another"):
            await _ensure_sandbox_network(client)
        client.networks.create.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_refused_network_is_a_guard_line(self):
        from structlog.testing import capture_logs

        client = self._client(existing={"Options": {}})
        with capture_logs() as logs, pytest.raises(RuntimeError):
            await _ensure_sandbox_network(client)
        (line,) = [e for e in logs if e["log_level"] == "warning"]
        assert line["event"].startswith("[guard:sandbox.docker_network]")
        assert SANDBOX_NETWORK in line["event"]

    def _provider(self, **config):
        provider = DockerProvider(DockerConfig(**config), working_dir="/home/workspace")
        client = MagicMock()
        client.containers.create = AsyncMock(return_value=make_mock_container())
        client.images.inspect = AsyncMock()
        provider._client = client
        return provider, client

    @pytest.mark.asyncio
    async def test_bridge_joins_the_sandbox_network(self):
        provider, client = self._provider()
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert host_config["NetworkMode"] == SANDBOX_NETWORK
        # The host's gateway stays named, for the backend the sandbox calls.
        assert host_config["ExtraHosts"] == ["host.docker.internal:host-gateway"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["none", "host", "default", "my-net"])
    async def test_any_other_mode_is_passed_to_docker(self, mode):
        provider, client = self._provider(network_mode=mode)
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert host_config["NetworkMode"] == mode
        docker_provider._ensure_sandbox_network.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_configured_publish_address_is_used(self):
        provider, client = self._provider(
            preview_proxy_ports="13000-13000", publish_address="0.0.0.0"
        )
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert host_config["PortBindings"] == {
            "13000/tcp": [{"HostIp": "0.0.0.0", "HostPort": ""}]
        }


class TestPreviewPortsTheServerDials:
    """Where the server dials a published preview port: on Docker Desktop and
    on the host, the loopback binding; in a container on a native Linux
    daemon, a second binding on the bridge gateway it reaches the host by."""

    @staticmethod
    def _loop(resolved: str | None):
        loop = MagicMock()
        if resolved is None:
            loop.getaddrinfo = AsyncMock(side_effect=OSError("no such name"))
        else:
            loop.getaddrinfo = AsyncMock(return_value=[(2, 1, 6, "", (resolved, 0))])
        return loop

    @staticmethod
    def _networks_client(*gateways: str):
        client = MagicMock()
        client.networks.list = AsyncMock(
            return_value=[
                {"Name": f"net{i}", "IPAM": {"Config": [{"Gateway": g}]}}
                for i, g in enumerate(gateways)
            ]
        )
        return client

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("resolved", "gateways", "expected"),
        [
            # Native Linux: host-gateway is docker0's address.
            ("172.17.0.1", ("172.17.0.1", "172.18.0.1"), "172.17.0.1"),
            # Docker Desktop: the alias is the VM's host address, no bridge's.
            ("192.168.65.254", ("172.17.0.1",), None),
            # Not in a container.
            (None, ("172.17.0.1",), None),
            # A bridge gateway that is not private would be on the network.
            ("8.8.8.8", ("8.8.8.8",), None),
        ],
    )
    async def test_only_a_private_bridge_gateway_counts(self, resolved, gateways, expected):
        with patch("asyncio.get_running_loop", return_value=self._loop(resolved)):
            assert await _server_gateway(self._networks_client(*gateways)) == expected

    @pytest.mark.asyncio
    async def test_a_daemon_that_cannot_list_networks_is_not_read_as_no_gateway(self):
        client = MagicMock()
        client.networks.list = AsyncMock(side_effect=RuntimeError("refused"))
        with patch("asyncio.get_running_loop", return_value=self._loop("172.17.0.1")):
            with pytest.raises(RuntimeError):
                await _server_gateway(client)

    @pytest.mark.asyncio
    async def test_a_failed_gateway_lookup_is_asked_again(self, monkeypatch):
        monkeypatch.setattr(docker_provider, "multi_user", lambda: False)
        lookup = AsyncMock(side_effect=[RuntimeError("refused"), "172.17.0.1"])
        monkeypatch.setattr(docker_provider, "_server_gateway", lookup)
        provider = DockerProvider(DockerConfig(), working_dir="/home/workspace")

        assert await provider._server_address(MagicMock()) is None
        assert await provider._server_address(MagicMock()) == "172.17.0.1"
        # Found once, it holds for the process.
        assert await provider._server_address(MagicMock()) == "172.17.0.1"
        assert lookup.await_count == 2

    def test_ports_are_read_per_address(self):
        info = {
            "NetworkSettings": {
                "Ports": {
                    "13000/tcp": [
                        {"HostIp": "172.17.0.1", "HostPort": "41001"},
                        {"HostIp": "127.0.0.1", "HostPort": "41000"},
                    ]
                }
            }
        }
        port_maps = docker_network._port_maps
        assert port_maps(info, [13000], "172.17.0.1") == ({13000: 41000}, {13000: 41001})
        assert port_maps(info, [13000], "10.0.0.1") == ({13000: 41001}, {})
        assert port_maps(info, [13000], None) == ({13000: 41001}, {})

    def _provider(self, monkeypatch, gateway: str | None, **config):
        monkeypatch.setattr(docker_provider, "multi_user", lambda: False)
        monkeypatch.setattr(
            docker_provider, "_server_gateway", AsyncMock(return_value=gateway)
        )
        provider = DockerProvider(
            DockerConfig(preview_proxy_ports="13000-13000", **config),
            working_dir="/home/workspace",
        )
        container = make_mock_container()
        bindings = [{"HostIp": "127.0.0.1", "HostPort": "41000"}]
        if gateway:
            bindings.append({"HostIp": gateway, "HostPort": "41001"})
        container.show.return_value = {
            **container.show.return_value,
            "NetworkSettings": {"Ports": {"13000/tcp": bindings}},
        }
        container.exec = AsyncMock(side_effect=Forwarders().exec)
        client = MagicMock()
        client.containers.create = AsyncMock(return_value=container)
        client.containers.get = AsyncMock(return_value=container)
        client.images.inspect = AsyncMock()
        provider._client = client
        return provider, client

    @pytest.mark.asyncio
    async def test_linux_compose_publishes_on_the_gateway_too_and_dials_it(self, monkeypatch):
        provider, client = self._provider(monkeypatch, "172.17.0.1")
        runtime = await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert host_config["PortBindings"] == {
            "13000/tcp": [
                {"HostIp": "127.0.0.1", "HostPort": ""},
                {"HostIp": "172.17.0.1", "HostPort": ""},
            ]
        }
        # The browser keeps the loopback port; the server dials the gateway's.
        assert (await runtime.get_preview_url(8080)).url == "http://localhost:41000"
        assert (await runtime.get_preview_link(8080)).url == "http://172.17.0.1:41001"

    @pytest.mark.asyncio
    async def test_a_found_container_and_a_restart_keep_the_gateway_port(self, monkeypatch):
        provider, _ = self._provider(monkeypatch, "172.17.0.1")
        runtime = await provider.get("docker-abc")
        await runtime.start()
        assert (await runtime.get_preview_link(8080)).url == "http://172.17.0.1:41001"
        assert (await runtime.get_preview_url(8080)).url == "http://localhost:41000"

    @pytest.mark.asyncio
    async def test_a_container_from_before_the_gateway_binding_dials_as_before(
        self, monkeypatch
    ):
        provider, client = self._provider(monkeypatch, None)
        # The daemon now has a gateway, but this container was made without it.
        monkeypatch.setattr(
            docker_provider, "_server_gateway", AsyncMock(return_value="172.17.0.1")
        )
        runtime = await provider.get("docker-abc")
        DockerRuntime._server_side_host = "http://host.docker.internal"
        try:
            link = await runtime.get_preview_link(8080)
        finally:
            DockerRuntime._server_side_host = None
        assert link.url == "http://host.docker.internal:41000"

    @pytest.mark.asyncio
    async def test_docker_desktop_and_the_host_publish_on_loopback_alone(self, monkeypatch):
        provider, client = self._provider(monkeypatch, None)
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert host_config["PortBindings"] == {
            "13000/tcp": [{"HostIp": "127.0.0.1", "HostPort": ""}]
        }

    @pytest.mark.asyncio
    async def test_a_multi_user_server_never_adds_the_gateway(self, monkeypatch):
        provider, client = self._provider(monkeypatch, "172.17.0.1")
        monkeypatch.setattr(docker_provider, "multi_user", lambda: True)
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert [b["HostIp"] for b in host_config["PortBindings"]["13000/tcp"]] == [
            "127.0.0.1"
        ]
        docker_provider._server_gateway.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_configured_address_that_is_not_loopback_needs_no_gateway(
        self, monkeypatch
    ):
        provider, client = self._provider(
            monkeypatch, "172.17.0.1", publish_address="0.0.0.0"
        )
        await provider.create()
        host_config = client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert [b["HostIp"] for b in host_config["PortBindings"]["13000/tcp"]] == [
            "0.0.0.0"
        ]
        docker_provider._server_gateway.assert_not_called()


class TestReattachedContainers:
    """A container made before the provider's own network and process limit
    gets them when it is looked up again; one whose working folder is a host
    folder other sandboxes share is reported, never changed."""

    @staticmethod
    def _info(
        networks, *, pids=0, ports=None, mounts=None, security=("no-new-privileges:true",)
    ):
        return {
            "Id": "c0ffee",
            "State": {"Status": "running"},
            "HostConfig": {"PidsLimit": pids, "SecurityOpt": list(security)},
            "Mounts": mounts or [],
            "NetworkSettings": {
                "Networks": {name: {} for name in networks},
                "Ports": ports or {},
            },
        }

    def _provider(self, monkeypatch, before, after=None, *, refuse=(), **config):
        monkeypatch.setattr(docker_provider, "multi_user", lambda: False)
        provider = DockerProvider(DockerConfig(**config), working_dir="/home/workspace")
        container = make_mock_container()
        container.show = AsyncMock(side_effect=[before, after or before])
        client = MagicMock()
        client.containers.get = AsyncMock(return_value=container)

        async def query(path, *args, **kwargs):
            if any(part in path for part in refuse):
                from aiodocker.exceptions import DockerError

                raise DockerError(403, {"message": "refused"})
            return {}

        client._query_json = AsyncMock(side_effect=query)
        provider._client = client
        return provider, client, container

    @staticmethod
    def _calls(client):
        return [
            (c.args[0], c.kwargs.get("data")) for c in client._query_json.call_args_list
        ]

    @staticmethod
    def _warnings(logs):
        return [e for e in logs if e["log_level"] == "warning"]

    @pytest.mark.asyncio
    async def test_one_on_the_default_bridge_moves_to_the_sandbox_network(
        self, monkeypatch
    ):
        before = self._info(
            ["bridge"],
            pids=4096,
            ports={"13000/tcp": [{"HostIp": "127.0.0.1", "HostPort": "41000"}]},
        )
        # Leaving the default bridge gave the published port a new host port.
        after = self._info(
            [SANDBOX_NETWORK],
            pids=4096,
            ports={"13000/tcp": [{"HostIp": "127.0.0.1", "HostPort": "42000"}]},
        )
        provider, client, _ = self._provider(
            monkeypatch, before, after, preview_proxy_ports="13000-13000"
        )
        runtime = await provider.get("docker-abc")
        assert self._calls(client) == [
            (f"networks/{SANDBOX_NETWORK}/connect", {"Container": "c0ffee"}),
            ("networks/bridge/disconnect", {"Container": "c0ffee"}),
        ]
        assert runtime._host_port_map == {13000: 42000}

    @pytest.mark.asyncio
    async def test_one_left_on_both_networks_leaves_the_default_bridge(
        self, monkeypatch
    ):
        provider, client, _ = self._provider(
            monkeypatch, self._info(["bridge", SANDBOX_NETWORK], pids=4096)
        )
        await provider.get("docker-abc")
        assert self._calls(client) == [
            ("networks/bridge/disconnect", {"Container": "c0ffee"})
        ]

    @pytest.mark.asyncio
    async def test_one_already_isolated_is_left_alone(self, monkeypatch):
        provider, client, container = self._provider(
            monkeypatch, self._info([SANDBOX_NETWORK], pids=4096)
        )
        await provider.get("docker-abc")
        client._query_json.assert_not_called()
        assert container.show.await_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["default", "none", "host", "my-net"])
    async def test_another_configured_mode_moves_nothing(self, monkeypatch, mode):
        provider, client, _ = self._provider(
            monkeypatch, self._info(["bridge"], pids=4096), network_mode=mode
        )
        await provider.get("docker-abc")
        client._query_json.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_refused_move_is_one_warning_and_the_session_goes_on(
        self, monkeypatch
    ):
        from structlog.testing import capture_logs

        provider, client, _ = self._provider(
            monkeypatch, self._info(["bridge"], pids=4096), refuse=("/connect",)
        )
        with capture_logs() as logs:
            runtime = await provider.get("docker-abc")
        assert runtime.id == "docker-abc"
        # Never left without a network: no disconnect after a refused join.
        assert [path for path, _ in self._calls(client)] == [
            f"networks/{SANDBOX_NETWORK}/connect"
        ]
        warned = self._warnings(logs)
        assert len(warned) == 1
        assert warned[0]["event"].startswith("[guard:sandbox.docker_network]")
        assert "docker-abc" in warned[0]["event"]
        assert "default bridge" in warned[0]["event"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("unlimited", [0, -1, None])
    async def test_an_unlimited_process_count_gets_the_limit(
        self, monkeypatch, unlimited
    ):
        provider, client, _ = self._provider(
            monkeypatch, self._info([SANDBOX_NETWORK], pids=unlimited)
        )
        await provider.get("docker-abc")
        assert self._calls(client) == [
            ("containers/c0ffee/update", {"PidsLimit": docker_provider._PIDS_LIMIT})
        ]

    @pytest.mark.asyncio
    async def test_a_refused_process_limit_is_one_warning(self, monkeypatch):
        from structlog.testing import capture_logs

        provider, _, _ = self._provider(
            monkeypatch, self._info([SANDBOX_NETWORK], pids=0), refuse=("/update",)
        )
        with capture_logs() as logs:
            await provider.get("docker-abc")
        warned = self._warnings(logs)
        assert len(warned) == 1
        assert warned[0]["event"].startswith("[guard:sandbox.docker_isolation]")
        assert "process limit" in warned[0]["event"]

    @pytest.mark.asyncio
    async def test_one_made_without_no_new_privileges_is_a_guard_line(
        self, monkeypatch
    ):
        from structlog.testing import capture_logs

        provider, client, _ = self._provider(
            monkeypatch, self._info([SANDBOX_NETWORK], pids=4096, security=())
        )
        with capture_logs() as logs:
            runtime = await provider.get("docker-abc")
        assert runtime.id == "docker-abc"
        client._query_json.assert_not_called()
        (line,) = self._warnings(logs)
        assert line["event"].startswith("[guard:sandbox.docker_isolation]")
        assert "no-new-privileges" in line["event"]

    def _shared(self, monkeypatch, source, *, many_users=True):
        mounts = [{"Type": "bind", "Source": source, "Destination": "/home/workspace"}]
        info = self._info([SANDBOX_NETWORK], pids=4096, mounts=mounts)
        provider, _, container = self._provider(monkeypatch, info)
        container.show = AsyncMock(return_value=info)
        monkeypatch.setattr(docker_provider, "multi_user", lambda: many_users)
        monkeypatch.setattr(docker_provider, "_SHARED_WORK_DIR_TOLD", set())
        return provider

    @pytest.mark.asyncio
    async def test_a_shared_host_folder_on_a_multi_user_server_is_told_once(
        self, monkeypatch
    ):
        from structlog.testing import capture_logs

        provider = self._shared(monkeypatch, "/srv/sandbox-work")
        with capture_logs() as logs:
            runtime = await provider.get("docker-abc")
            await provider.get("docker-abc")
        warned = self._warnings(logs)
        assert len(warned) == 1
        assert warned[0]["event"].startswith("[guard:sandbox.docker_mount]")
        assert "recreate" in warned[0]["event"]
        assert "/srv/sandbox-work" in warned[0]["event"]
        # Used as it is, its files through the daemon.
        assert runtime._dev_mode is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("source", "many_users"),
        [("/srv/sandbox-work/docker-abc", True), ("/srv/sandbox-work", False)],
        ids=["a folder of its own", "a single-user server"],
    )
    async def test_otherwise_nothing_is_told(self, monkeypatch, source, many_users):
        from structlog.testing import capture_logs

        provider = self._shared(monkeypatch, source, many_users=many_users)
        with capture_logs() as logs:
            await provider.get("docker-abc")
        assert self._warnings(logs) == []
