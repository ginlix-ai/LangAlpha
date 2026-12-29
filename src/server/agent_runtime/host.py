"""The server as the host of the agents it builds.

Each service reads the server's tables when called, never when this module
loads, so loading the host imports nothing it lends.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Any

from harness.agent.host import Host, JobAddress
from harness.agent.provenance.trace import RelayBatch


class _CommandLedger:
    """The ``command_runs`` ledger, which the command watcher follows."""

    async def record_handoff(self, **row: Any) -> Any:
        from src.server.database.runs.command_runs import record_handoff
        from src.server.services.commands.watcher import CommandWatcher

        recorded = await record_handoff(**row)
        CommandWatcher.get_instance().nudge()
        return recorded

    async def command(
        self, thread_id: str, command_id: str, *, with_trace: bool = False
    ) -> Mapping[str, Any] | None:
        from src.server.database.runs.command_runs import get_thread_command

        return await get_thread_command(thread_id, command_id, with_trace=with_trace)

    async def spared_by_idle_sweep(self, computer_id: str) -> bool | None:
        from src.server.database.computer import get_computer
        from src.server.services.idle_policy import spared_by_idle_sweep

        computer = await get_computer(computer_id)
        if computer is None:
            return None
        try:
            return spared_by_idle_sweep(computer)
        except ValueError:
            # No provider knows its kind, so the sweep never stops it.
            return True


class _JobProgress:
    """Running jobs' live progress, followed one computer at a time by the
    worker holding its lease (``services.job_progress``)."""

    async def watch(self, address: JobAddress) -> None:
        from src.server.services.job_progress import registry
        from src.server.services.job_progress.manager import ProgressFollowers

        if await registry.follow(address):
            ProgressFollowers.get_instance().poke(address.computer_id)

    async def unwatch(self, address: JobAddress) -> None:
        from src.server.services.job_progress import end_job

        await end_job(address)


class _CommandOutputs:
    """A person's view of a command no result answers for: its log, read off
    the computer by the job address the registry keeps."""

    async def keep(self, address: JobAddress) -> None:
        from src.server.services.job_progress import registry

        await registry.keep_unanswered(address)


class _ProvenanceStore:
    """The provenance body store and the relay's held sources."""

    async def store_bodies(
        self, items: Sequence[tuple[str, str, int, str | None]]
    ) -> None:
        from src.server.database.provenance_bodies import store_result_bodies

        await store_result_bodies(items)

    def relay_metered(self) -> bool:
        from src.server.services.egress.platform_accounts import (
            platform_accounts_configured,
        )

        return platform_accounts_configured()

    async def collect_relayed(self, user_id: str, call_id: str) -> RelayBatch:
        from src.server.database.relayed_sources import collect

        return await collect(user_id, call_id)

    async def relay_settling(
        self, user_id: str, call_ids: Sequence[str]
    ) -> set[str]:
        from src.server.database.relayed_sources import settling
        from src.server.services.egress.relay import longest_wall_clock

        # A hold older than the relay's longest wall clock has no live reply
        # left to settle it; the sweep charges it.
        return await settling(user_id, call_ids, longest_wall_clock())


class _StoreLock:
    """The app pool's connections."""

    def connection(self) -> AbstractAsyncContextManager[Any]:
        from src.server.database.pool import get_db_connection

        return get_db_connection()


class _ReportsPending:
    """What ThreadStatus lists as set to report back."""

    async def first_pending(
        self,
        thread_id: str,
        user_id: str | None,
        *,
        analysts: bool,
        kinds: Collection[str],
        since: datetime | None,
        ended_since: datetime | None,
    ) -> str | None:
        from src.tools.thread_status.tool import pending_work

        return await pending_work(
            thread_id,
            user_id,
            analysts=analysts,
            kinds=kinds,
            since=since,
            ended_since=ended_since,
        )


class _UsageRecords:
    """The computer usage runs the sandbox meter keeps."""

    async def record_oom_kill(self, provider: str, sandbox_id: str) -> Any:
        from src.server.database.computer_runs import record_oom_kill

        return await record_oom_kill(provider, sandbox_id)


class _ArtifactRecords:
    """The artifact records comments on a workspace's files go by."""

    async def record_creator(
        self, *, workspace_id: str, path: str, thread_id: str
    ) -> Any:
        from src.server.database.artifacts import record_creator
        from src.server.services.served_paths import (
            is_always_hidden_path,
            may_be_artifact,
        )

        # A dependency unpacked under vendor/ or node_modules/ may go out with
        # a page that loads it, but it is not a file the agent made for anyone.
        if is_always_hidden_path(path) or not may_be_artifact(path):
            return None
        return await record_creator(
            workspace_id=workspace_id, path=path, thread_id=thread_id
        )


class _McpWords:
    """The credential kinds, argument sources, audience sources and caller
    values the server's own parts and the running packs declare
    (``src.server.services.egress.builtin_parts``)."""

    def refusal(self, field: str, word: str) -> str | None:
        from src.server.services.egress.builtin_parts import word_refusal

        return word_refusal(field, word)

    def declared_by_absent(self, field: str, word: str) -> bool:
        from src.server.services.egress.builtin_parts import declared_by_absent

        return declared_by_absent(field, word)

    def headers_refusal(self, word: str, header_names: list[str]) -> str | None:
        from src.server.services.egress.builtin_parts import headers_refusal

        return headers_refusal(word, header_names)

    def host_arguments_refusal(self, word: str, params: list[str]) -> str | None:
        from src.server.services.egress.builtin_parts import host_arguments_refusal

        return host_arguments_refusal(word, params)

    def identity_headers_refusal(self, word: str, header_names: list[str]) -> str | None:
        from src.server.services.egress.builtin_parts import identity_headers_refusal

        return identity_headers_refusal(word, header_names)


class _McpDiscovery:
    """What a built-in's credential kind lends for listing its tools
    (``CredentialKind.discovery_headers``)."""

    async def headers(self, config: Any) -> Mapping[str, str] | None:
        from src.server.services.egress.builtin_parts import discovery_headers_for

        return await discovery_headers_for(config)


HOST = Host(
    commands=_CommandLedger(),
    progress=_JobProgress(),
    provenance=_ProvenanceStore(),
    store_lock=_StoreLock(),
    reports_pending=_ReportsPending(),
    usage=_UsageRecords(),
    artifacts=_ArtifactRecords(),
    mcp_words=_McpWords(),
    mcp_discovery=_McpDiscovery(),
    outputs=_CommandOutputs(),
)
