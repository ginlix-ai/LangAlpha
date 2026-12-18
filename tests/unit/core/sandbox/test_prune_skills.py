"""Tests for the two paths in Sandbox that can delete a skill dir.

_prune_remote_skills never removes user-installed skills, removes stale
platform ones, and preserves everything when the lock is unavailable or has no
entry for a directory. _upload_skills' staged swap answers to the same
signal: a lock it could not read means it does not know what it is replacing.
"""

from __future__ import annotations

import io
import json
import os
import shlex
import tarfile
import tempfile
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxProvider,
    SandboxRuntime,
)
from tests.unit.sandbox_call_fakes import with_runtime_deadlines


def _make_config(**overrides) -> CoreConfig:
    defaults = dict(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    defaults.update(overrides)
    return CoreConfig(**defaults)


def _dir_entry(name: str, path: str) -> dict:
    return {"name": name, "path": path, "is_dir": True}


@pytest.fixture
def mock_runtime():
    runtime = with_runtime_deadlines(AsyncMock(spec=SandboxRuntime))
    runtime.id = "mock-runtime-1"
    runtime.working_dir = "/home/workspace"
    # The lock merge runs through an exec'd script whose stdout is parsed as
    # JSON; rm/mkdir ignore stdout, so one ok-payload default serves them all.
    runtime.exec = AsyncMock(
        return_value=ExecResult(
            json.dumps({"status": "ok", "skills": {}, "skipped": []}), "", 0
        )
    )
    runtime.get_state = AsyncMock(return_value=RuntimeState.RUNNING)
    runtime.list_files = AsyncMock(return_value=[])
    return runtime


@pytest.fixture
def mock_provider(mock_runtime):
    provider = AsyncMock(spec=SandboxProvider)
    provider.create = AsyncMock(return_value=mock_runtime)
    provider.get = AsyncMock(return_value=mock_runtime)
    provider.close = AsyncMock()
    provider.is_transient_error = MagicMock(return_value=False)
    return provider


SANDBOX_BASE = "/home/workspace/.agents/skills"


def _pruned(runtime) -> list[str]:
    """The names the one prune script call was asked to delete; the script
    itself runs for real in test_skill_two_tiers.py."""
    from harness.core.sandbox import skill_sync

    call = runtime.exec.call_args
    assert call[0][0] == skill_sync._COMMAND
    args = json.loads(call.kwargs["env"][skill_sync._ARGS_ENV])
    assert args["mode"] == "prune"
    return args["names"]


class TestPruneRemoteSkills:
    """Unit tests for Sandbox._prune_remote_skills()."""

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_prune_skips_user_owned_skill(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Skill not in platform list but owner='user' in lock -> survives."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        # Sandbox has a user-installed skill "my-custom-skill"
        mock_runtime.list_files = AsyncMock(
            return_value=[
                _dir_entry(
                    "my-custom-skill",
                    f"{SANDBOX_BASE}/my-custom-skill",
                ),
            ]
        )

        lock = {
            "my-custom-skill": {"owner": "user", "name": "my-custom-skill"},
        }

        # Platform set does NOT include "my-custom-skill"
        await sandbox._prune_remote_skills(
            local_skill_names=set(), existing_lock=lock
        )

        # rm -rf should NOT have been called
        mock_runtime.exec.assert_not_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_prune_removes_stale_platform_skill(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Skill not in platform list and owner='platform' -> pruned."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        mock_runtime.list_files = AsyncMock(
            return_value=[
                _dir_entry(
                    "old-platform-skill",
                    f"{SANDBOX_BASE}/old-platform-skill",
                ),
            ]
        )

        lock = {
            "old-platform-skill": {
                "owner": "platform",
                "name": "old-platform-skill",
            },
        }

        await sandbox._prune_remote_skills(
            local_skill_names=set(), existing_lock=lock
        )

        # The prune script SHOULD have been run for the stale platform skill
        mock_runtime.exec.assert_called_once()
        assert _pruned(mock_runtime) == ["old-platform-skill"]

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_prune_skips_unknown_skill_safe_default(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Skill dir not in lock at all -> preserved (safe default)."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        mock_runtime.list_files = AsyncMock(
            return_value=[
                _dir_entry(
                    "mystery-skill",
                    f"{SANDBOX_BASE}/mystery-skill",
                ),
            ]
        )

        # Lock exists but has no entry for "mystery-skill"
        lock = {
            "other-skill": {"owner": "platform", "name": "other-skill"},
        }

        await sandbox._prune_remote_skills(
            local_skill_names=set(), existing_lock=lock
        )

        # Unknown origin -> preserved; rm -rf should NOT be called
        mock_runtime.exec.assert_not_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_prune_skips_all_when_lock_unavailable(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Lock is None -> no skills pruned (safe default)."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        mock_runtime.list_files = AsyncMock(
            return_value=[
                _dir_entry(
                    "skill-a",
                    f"{SANDBOX_BASE}/skill-a",
                ),
                _dir_entry(
                    "skill-b",
                    f"{SANDBOX_BASE}/skill-b",
                ),
            ]
        )

        await sandbox._prune_remote_skills(
            local_skill_names=set(), existing_lock=None
        )

        # No lock -> everything preserved
        mock_runtime.exec.assert_not_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_prune_cleans_stale_lock_entries(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Only platform skills NOT in local_skill_names are pruned;
        user skills and current platform skills survive."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        mock_runtime.list_files = AsyncMock(
            return_value=[
                _dir_entry("current-skill", f"{SANDBOX_BASE}/current-skill"),
                _dir_entry("stale-skill", f"{SANDBOX_BASE}/stale-skill"),
                _dir_entry("user-skill", f"{SANDBOX_BASE}/user-skill"),
            ]
        )

        lock = {
            "current-skill": {"owner": "platform", "name": "current-skill"},
            "stale-skill": {"owner": "platform", "name": "stale-skill"},
            "user-skill": {"owner": "user", "name": "user-skill"},
        }

        # "current-skill" is still in the local platform set
        await sandbox._prune_remote_skills(
            local_skill_names={"current-skill"},
            existing_lock=lock,
        )

        # Only "stale-skill" should be pruned
        assert mock_runtime.exec.call_count == 1
        assert _pruned(mock_runtime) == ["stale-skill"]


def _local_skill_tree(tmpdir: str, name: str) -> str:
    skill_dir = os.path.join(tmpdir, name)
    os.makedirs(skill_dir)
    with open(os.path.join(skill_dir, "SKILL.md"), "w") as f:
        f.write(f"---\nname: {name}\ndescription: d\n---\n# {name}\n")
    return tmpdir


class TestUploadOwnershipGuard:
    """_upload_skills only writes a name it can prove it owns.

    Ownership is read from the lock, and `_download_skills_lock` returns None
    both for a fresh sandbox and for a failed read. On that signal every name
    already on disk is treated as someone else's: a fresh sandbox has no dirs
    and uploads everything, a failed read defers instead of clearing and
    rewriting an agent's files. Prune preserves everything on the same signal.
    """

    async def _upload(self, sandbox, tmpdir, *, existing_lock):
        return await sandbox._upload_skills(
            [tmpdir],
            manifest={"files": {"x": "y"}, "skills": {}},
            existing_lock=existing_lock,
        )

    def _writes(self, mock_runtime) -> list[str]:
        return [
            c[0][0]
            for c in mock_runtime.exec.call_args_list
            if c[0] and ("rm -rf" in c[0][0] or "mkdir -p" in c[0][0])
        ]

    def _archived_files(self, mock_runtime) -> list[str]:
        """The sandbox paths of the files in the one archive uploaded."""
        (call,) = [
            c for c in mock_runtime.upload_file.call_args_list
            if c.args[1].endswith(".tar.gz")
        ]
        with tarfile.open(fileobj=io.BytesIO(call[0][0]), mode="r:gz") as tar:
            return ["/" + m.name for m in tar.getmembers() if m.isfile()]

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_lock_unavailable_and_the_name_is_taken(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Nothing is removed, nothing is written, and the name is reported as
        a collision so the caller's version stamp retries it."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.list_files = AsyncMock(
            return_value=[_dir_entry("some-skill", f"{SANDBOX_BASE}/some-skill")]
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            _local_skill_tree(tmpdir, "some-skill")
            _, collisions = await self._upload(sandbox, tmpdir, existing_lock=None)

        assert collisions == {"some-skill"}
        assert self._writes(mock_runtime) == []
        mock_runtime.upload_file.assert_not_called()
        mock_runtime.upload_files.assert_not_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_fresh_sandbox_uploads_everything(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """No lock and no dirs is a fresh sandbox, not a failed read."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.list_files = AsyncMock(return_value=[])

        with tempfile.TemporaryDirectory() as tmpdir:
            _local_skill_tree(tmpdir, "some-skill")
            _, collisions = await self._upload(sandbox, tmpdir, existing_lock=None)

        assert collisions == set()
        # The whole tier goes up as one archive, never a request per file.
        mock_runtime.upload_files.assert_not_called()
        assert [p.rsplit("/", 2)[-2:] for p in self._archived_files(mock_runtime)] == [
            ["some-skill", "SKILL.md"]
        ]

    def _script_args(self, mock_runtime) -> list[dict]:
        """The ARGS of every skill-sync script exec, in call order."""
        from harness.core.sandbox import skill_sync

        return [
            json.loads(c.kwargs["env"][skill_sync._ARGS_ENV])
            for c in mock_runtime.exec.call_args_list
            if shlex.split(c.args[0])[:2] == ["python3", "-I"]
        ]

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_lock_read_succeeded_swaps_in_a_staged_copy(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """A readable lock proves ownership, so the dir is replaced even though
        it is already on disk: staged beside it and swapped in, never cleared
        first."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.list_files = AsyncMock(
            return_value=[_dir_entry("some-skill", f"{SANDBOX_BASE}/some-skill")]
        )

        lock = {"unrelated": {"owner": "platform", "name": "unrelated"}}
        with tempfile.TemporaryDirectory() as tmpdir:
            _local_skill_tree(tmpdir, "some-skill")
            _, collisions = await self._upload(sandbox, tmpdir, existing_lock=lock)

        assert collisions == set()
        assert not [w for w in self._writes(mock_runtime) if "rm -rf" in w]
        (install,) = self._script_args(mock_runtime)
        assert install["mode"] == "install"
        assert install["base"] == SANDBOX_BASE
        assert install["names"] == ["some-skill"]
        assert install["staging"].startswith(f"{SANDBOX_BASE}/.staging/sync-")
        assert self._archived_files(mock_runtime) == [
            f"{install['staging']}/some-skill/SKILL.md"
        ]

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_skills_land_under_the_computers_own_root(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """A computer whose root is not the default gets its skills under that
        root: the default is a folder its user may not be able to create."""
        from harness.core.sandbox.sandbox import Sandbox

        root = "/home/someone/langalpha"
        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(
            config=_make_config(filesystem=FilesystemConfig(working_directory=root))
        )
        sandbox.runtime = mock_runtime

        with tempfile.TemporaryDirectory() as tmpdir:
            _local_skill_tree(tmpdir, "some-skill")
            await self._upload(sandbox, tmpdir, existing_lock=None)

        (install,) = self._script_args(mock_runtime)
        assert install["base"] == f"{root}/.agents/skills"
        assert install["staging"].startswith(f"{root}/.agents/skills/.staging/")
        assert all(p.startswith(f"{root}/") for p in self._archived_files(mock_runtime))

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_lock_read_succeeded_still_skips_an_owned_name(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """The lock-based guard is unchanged: an agent-installed name is left
        alone even though the sandbox listing is never consulted here."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        lock = {"some-skill": {"owner": "user", "name": "some-skill"}}
        with tempfile.TemporaryDirectory() as tmpdir:
            _local_skill_tree(tmpdir, "some-skill")
            _, collisions = await self._upload(sandbox, tmpdir, existing_lock=lock)

        assert collisions == {"some-skill"}
        assert self._writes(mock_runtime) == []


class TestPruneOutcome:
    """What the host reads back from a prune, and what it sends with one."""

    @pytest.mark.asyncio
    @patch("harness.core.sandbox.sandbox.create_provider")
    async def test_a_held_name_comes_back_for_the_version_stamp(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.list_files = AsyncMock(
            return_value=[_dir_entry("stale", f"{SANDBOX_BASE}/stale")]
        )
        mock_runtime.exec = AsyncMock(
            return_value=ExecResult(
                json.dumps({"status": "ok", "removed": [], "held": ["stale"], "kept": 0}), "", 0
            )
        )
        baselines = {"stale": {"files": {"SKILL.md": "ab"}, "executable": []}}

        held = await sandbox._prune_remote_skills(
            set(), existing_lock={"stale": {"owner": "platform"}}, baselines=baselines
        )

        assert held == ["stale"]
        args = json.loads(mock_runtime.exec.call_args.kwargs["env"][_args_env()])
        assert args["delivered"] == baselines

    def test_baselines_cover_only_entries_without_a_record(self):
        from harness.core.sandbox.skill_delivery import _manifest_baselines

        manifest = {
            "modules": {
                "skills": {
                    "files": {"a/SKILL.md": "1", "a/run.sh": "2", "b/SKILL.md": "3"},
                    "executable": ["a/run.sh"],
                }
            }
        }
        lock = {"a": {"owner": "platform"}, "b": {"deliveredTreeHash": "t"}}
        assert _manifest_baselines(manifest, lock) == {
            "a": {"files": {"SKILL.md": "1", "run.sh": "2"}, "executable": ["run.sh"]}
        }
        assert _manifest_baselines(None, lock) == {}
        assert _manifest_baselines({"modules": {"skills": {"files": "junk"}}}, lock) == {}


def _args_env() -> str:
    from harness.core.sandbox import skill_sync

    return skill_sync._ARGS_ENV
