"""Shared dataclasses, constants, and module helpers for the sandbox package."""

import hashlib
import importlib.util
import json
import os
import posixpath
import secrets
import shlex
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Final

import structlog
from chartkit import protocol as chart_protocol

from harness.core.paths import SandboxLayout

from .browser_runtime import protocol as browser_protocol
from .livefs_runtime import protocol as livefs_protocol
from .vault_helper import VAULT_MODULE_SOURCE

if TYPE_CHECKING:
    from .runtime import SandboxProvider

logger = structlog.get_logger(__name__)

# Lock entry fields excluded from skills manifest hash — these timestamps
# change on every computation and would force needless re-uploads.
_LOCK_VOLATILE_KEYS: frozenset[str] = frozenset({"installedAt", "updatedAt"})

# Shared runtime modules the builtin MCP server files import as siblings
# (``import _bootstrap`` / ``from mcp_servers._envelope import ...``). They are
# not server entry points, so the per-server upload loop never sees them —
# ship and hash them explicitly whenever any builtin server file ships, or the
# servers crash on import in synced sandboxes (and prune would delete them).
_MCP_SHARED_RUNTIME_FILES: tuple[str, ...] = (
    "_bootstrap.py",
    "_browser.py",
    "_dates.py",
    "_envelope.py",
    "_extract.py",
    "_inputs.py",
    "_ownership.py",
    "_ownership_direct.py",
    "_ownership_tools.py",
    "_schemas.py",
    "_yf_common.py",
)

# Packages mirrored into the sandbox's ``_internal/src/`` so sandbox code and
# the builtin MCP servers can import them without the full repo. Each is keyed
# by its sandbox name and resolved from the module the backend itself imports,
# so the sandbox runs the same code as the server. Shipped and hashed as ONE
# manifest module (``internal_packages``) because the upload is all-or-nothing;
# every regular file ships so data seeds (e.g.
# ``market_protocol/instruments.yaml``) can never silently drop.
_SANDBOX_INTERNAL_PACKAGES: dict[str, str] = {
    "data_client": "src.data_client",
    "market_protocol": "market_protocol",
    # The chart layer library agent code imports. Its render page
    # (``chartkit/render/``, built from web/ by ``pnpm build:chart-render``)
    # ships with it; a checkout that never built it gets snapshots that say
    # they are unavailable.
    "chartkit": "chartkit",
    # What a job's code publishes records to the server through, by kind.
    "job_outbox": "harness.core.sandbox.jobs.job_outbox",
    # What a job's code shows its live progress through, read while it runs.
    "job_progress": "harness.core.sandbox.jobs.job_progress",
    # The EDGAR engine the fundamentals server's ownership tools read through
    # when no LangAlpha Data is configured (13F portfolios, Form 144 notices).
    "edgar_engine": "edgar_engine",
}


#: The chart render page the image built, kept outside ``libs/chartkit`` so the
#: dev stack's source mount cannot hide it. Used only when the chartkit being
#: shipped has no render page of its own (a checkout that never ran
#: ``pnpm build:chart-render``); a host build, when present, wins.
_CHART_RENDER_FALLBACK = os.environ.get("CHARTKIT_RENDER_DIR", "")


def _internal_package_dir(module: str) -> Path | None:
    """Where ``module`` sits on this host, or None when it or a package above
    it is not installed, as in a process that has the harness and not the
    data clients. A package that is there but fails to import still raises."""
    try:
        spec = importlib.util.find_spec(module)
    except ModuleNotFoundError as e:
        parents = module.split(".")
        if e.name not in {".".join(parents[:i]) for i in range(1, len(parents) + 1)}:
            raise
        return None
    if spec is None or spec.origin is None:
        return None
    return Path(spec.origin).resolve().parent


#: Backend-owned script that walks, hashes and moves workspace files inside the
#: sandbox. Lives beside this module on the host; ships to ``_internal/src/``.
TRANSFER_RUNTIME_SANDBOX_NAME = "wsfiles_transfer.py"
_TRANSFER_RUNTIME_SOURCE = Path(__file__).with_name("wsfiles_transfer_runtime.py")

#: The MCP supervisor, shipped as an importable package so the sandbox can run
#: it as ``python3 -m supervisor``. Rides ``internal_packages`` like the
#: transfer runtime, so a source edit is hashed and re-shipped rather than
#: silently staying at whatever version the sandbox booted with.
SUPERVISOR_SANDBOX_PACKAGE = "supervisor"
_SUPERVISOR_SOURCE_DIR = Path(__file__).with_name("supervisor_runtime")

#: The file mount daemon, shipped the same way and for the same reason: its
#: hash rides ``internal_packages``, and the daemon restarts itself when the
#: shipped code no longer matches what it runs.
LIVEFS_SANDBOX_PACKAGE = livefs_protocol.PACKAGE_NAME
_LIVEFS_SOURCE_DIR = Path(__file__).with_name("livefs_runtime")

#: ``site`` imports this by name at interpreter startup, which is how a turn's
#: Python lands in its own workspace folder without a prelude prepended to the
#: submitted source.
TURN_CWD_SANDBOX_NAME = "sitecustomize.py"
_TURN_CWD_SOURCE = Path(__file__).with_name("turn_cwd_sitecustomize.py")
#: The browser's runtime, shipped the same way, and its wrapper, which goes on
#: every command's PATH as ``agent-browser`` and runs it.
_BROWSER_SOURCE_DIR = Path(__file__).with_name("browser_runtime")
#: The toolset's runtime and its table of units, shipped the same way under
#: the folder's own name, and copied into every built image. The browser's
#: protocol reads the engine's pins from the table beside it.
TOOLSET_SOURCE_DIR = Path(__file__).with_name("toolset_runtime")
#: Where the `la` CLI's shim ships, relative to ``_internal/src/``; its
#: bundle (built by `cli/`, absent until it is) sits beside the directory.
_CLI_BIN = PurePosixPath(SandboxLayout.CLI_BIN_DIR).relative_to(
    SandboxLayout.INTERNAL_SRC_DIR
)
#: The names the CLI answers to on a computer's PATH.
CLI_NAMES = ("langalpha", "la")
#: Names the directory that ``sitecustomize.py`` chdirs into.
TURN_CWD_ENV = "LANGALPHA_TURN_CWD"
#: Names the file ``sitecustomize.py`` writes a code run's own unhandled
#: exception to, the only text a missing import is read from.
EXCEPTION_FILE_ENV = "LANGALPHA_EXCEPTION_FILE"
#: The workspace's ``mcp_client_config.json``, which the connector client
#: reads in place of searching for one.
WORKSPACE_CONFIG_ENV = "LANGALPHA_WORKSPACE_CONFIG"
#: The servers a subagent the user limited may call, which the connector
#: client checks on every call (``_require_enabled``; that file ships into the
#: sandbox and cannot import this). Set only for such a subagent: absent
#: means every server the workspace has.
ALLOWED_SERVERS_ENV = "LANGALPHA_ALLOWED_SERVERS"
#: The calling thread's folder of saved replies (``tool_results_subdir``),
#: absolute, where the connector client keeps a ``save_results`` server's
#: replies. Set only for a command run in a thread.
TOOL_RESULTS_ENV = "LANGALPHA_TOOL_RESULTS_DIR"

#: Each name a reader on a computer looks for first, and the earlier spelling
#: it falls back to; ``command_env`` sets only the earlier one in this release.
PREVIOUS_ENV_NAMES: Final[Mapping[str, str]] = {
    TURN_CWD_ENV: "PTC_TURN_CWD",
    EXCEPTION_FILE_ENV: "PTC_EXCEPTION_FILE",
    WORKSPACE_CONFIG_ENV: "PTC_WORKSPACE_CONFIG",
    ALLOWED_SERVERS_ENV: "PTC_ALLOWED_SERVERS",
    **chart_protocol.PREVIOUS_NAMES,
}


def command_env(env: Mapping[str, str]) -> dict[str, str]:
    """*env* as a command's environment carries it: each name in
    ``PREVIOUS_ENV_NAMES`` under its earlier spelling only.

    A computer's shipped files, and a workspace's generated client, of the
    previous release read and strip only the earlier spelling; one that set
    the name itself could reach a daemon that client starts. So a release may
    set both spellings only once every workspace's generated client is
    regenerated before a command runs there.
    """
    return {PREVIOUS_ENV_NAMES.get(name, name): value for name, value in env.items()}


# The ``failure`` of a code or bash call that hit its time limit, which a tool
# counts apart from a sandbox that raised.
SANDBOX_TIMEOUT: Final = "timeout"


@dataclass
class SyncResult:
    """Result of a unified sandbox asset sync operation.

    ``layout_version`` is what the sandbox's filesystem is at once the sync
    finished, which is how the host stamps its own record of it without
    booting the machine to ask.
    """

    refreshed_modules: list[str]
    forced: bool
    layout_version: int | None = None


@dataclass(frozen=True)
class SkillDelivery:
    """What an asset sync delivers of one user's own skills to the
    computer's shared tier, beside the deployment's built-ins."""

    #: Host cache view of the user's server-managed tier, delivered after the
    #: built-ins so it can never be overridden; its skills are ledgered as
    #: managed, the rest as the platform's.
    dir: str | None = None
    #: Built-ins this user disabled, which leave the computer. A user's own
    #: skill of that name stays, as the effective registry keeps it.
    disabled: frozenset[str] = frozenset()
    #: Unavailable to this user even when another skill requires them.
    withheld: frozenset[str] = frozenset()
    #: Skills of ``dir`` delivered read-only (the organization's), so an
    #: agent's write fails at once rather than being replaced unsaid.
    readonly: frozenset[str] = frozenset()

    @cached_property
    def left_out(self) -> frozenset[str]:
        """The built-ins that leave the computer: ``disabled`` as the sync
        reads it (one an enabled skill ``requires`` stays, so the dependent's
        mandated read finds a file), and every withheld one."""
        return _resolve_disabled_skills(self.disabled) | self.withheld


# Same-directory rename(2): atomic, and it fails rather than copying across a
# filesystem boundary the way ``mv`` would.
REPLACE_SCRIPT = "import os,sys; os.replace(sys.argv[1], sys.argv[2])"

# The token file is replaced only by a token minted no earlier: one written by
# a push that stalled across a newer one must not put the older, possibly
# revoked, token back. Ordered by the mint's ``iat_ms``, which the platform
# dates after any revocation standing at mint time, not by expiry, which a
# shorter configured lifetime would put out of order. A file without one (or
# none at all) loses. A discard exits nonzero, so the caller does not record
# as held a token the sandbox dropped.
REPLACE_UNLESS_NEWER_SCRIPT = (
    "import json,os,sys\n"
    "src, dst, issued = sys.argv[1], sys.argv[2], int(sys.argv[3])\n"
    "try:\n"
    "    held = int(json.load(open(dst)).get('iat_ms') or 0)\n"
    "except Exception:\n"
    "    held = 0\n"
    "if held > issued:\n"
    "    os.remove(src)\n"
    "    sys.exit('kept the newer token already held')\n"
    "os.replace(src, dst)\n"
)


async def publish_private_file(
    runtime: Any,
    path: str,
    payload: dict[str, Any],
    *,
    what: str,
    script: str = REPLACE_SCRIPT,
    args: tuple[str, ...] = (),
    exec_call: Callable[[str], Awaitable[Any]] | None = None,
    upload_call: Callable[[bytes, str], Awaitable[Any]] | None = None,
) -> bool:
    """Write a credential file the sandbox reads on every call, atomically
    and owner-only.

    The content goes to a per-write temp path, gets its 0600 mode, then
    replaces the target, so a reader sees the whole old file or the whole new
    one, and two workers writing at once each land whole. True only on a
    confirmed write: ``exec`` reports a failed replace as a nonzero exit, not
    an exception, so the exit code is checked, and a caller must not record a
    write it did not make. ``exec_call`` and ``upload_call`` stand in for
    the runtime's own, so a sandbox can run them under its retries.
    """
    run = exec_call or runtime.exec
    upload = upload_call or runtime.upload_file
    # 128-bit unique temp, so concurrent writers never share a staging file.
    tmp_path = f"{path}.{secrets.token_hex(16)}.tmp"
    published = False
    try:
        await upload(json.dumps(payload).encode("utf-8"), tmp_path)
        # chmod before the rename, so the file is 0600 the instant it appears
        # at the real path (uploads land 0644); argv keeps the paths out of
        # the shell.
        command = " ".join(
            [
                f"chmod 600 {shlex.quote(tmp_path)} && python3 -I -c",
                shlex.quote(script),
                shlex.quote(tmp_path),
                shlex.quote(path),
                *(shlex.quote(arg) for arg in args),
            ]
        )
        result = await run(command)
        if getattr(result, "exit_code", -1) != 0:
            # stdout carries both streams; stderr is set only when the
            # command could not run at all.
            output = getattr(result, "stderr", "") or getattr(result, "stdout", "")
            raise RuntimeError(
                f"publish exec exit={getattr(result, 'exit_code', '?')} "
                f"output={output[:200]}"
            )
        logger.debug(f"Uploaded {what}", path=path)
        published = True
        return True
    except Exception as e:
        logger.warning(f"Failed to upload {what}", error=str(e))
        return False
    finally:
        # A failed or cancelled write would otherwise orphan the staging
        # file, a world-readable copy of the credential until something
        # replaced it; a warm sandbox rewriting every few minutes must not
        # accumulate them either.
        if not published:
            try:
                await run(f"rm -f {shlex.quote(tmp_path)}")
            except Exception:
                pass


async def publish_token_file(
    runtime: Any,
    path: str,
    payload: dict[str, Any],
    *,
    exec_call: Callable[[str], Awaitable[Any]] | None = None,
    upload_call: Callable[[bytes, str], Awaitable[Any]] | None = None,
) -> bool:
    """Write a token file the server mints, its ``payload`` dated by
    ``iat_ms``: a file, not an env var, so a fresh token reaches running
    processes, which re-read it when it changes, and an older write never
    replaces a newer one. True only once the write is confirmed."""
    return await publish_private_file(
        runtime,
        path,
        payload,
        what=f"token file {posixpath.basename(path)}",
        script=REPLACE_UNLESS_NEWER_SCRIPT,
        args=(str(payload["iat_ms"]),),
        exec_call=exec_call,
        upload_call=upload_call,
    )


def _sha256_file(path: Path) -> str:
    """Return the hex SHA-256 digest of a file's contents."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _hash_dict(d: dict[str, str]) -> str:
    """Deterministic SHA-256 hash of a string→string dict."""
    payload = "\n".join(f"{k}:{v}" for k, v in sorted(d.items()))
    return hashlib.sha256(payload.encode()).hexdigest()


def package_files(folder: Path) -> list[Path]:
    """A runtime package's modules and data files, sorted.

    Flat and by suffix, so a host's bytecode and anything run beside the
    package (the browser's wrapper) are left to whoever ships them.
    """
    return sorted(p for p in folder.iterdir() if p.is_file() and p.suffix in (".py", ".json"))


def package_source_root(config_dir: Path | None) -> Path:
    return ((config_dir or Path.cwd()) / "src").resolve()


def _internal_package_uploads(
    src_dir: Path, provider: "type[SandboxProvider] | None" = None
) -> list[tuple[Path | bytes, Path, int | None]]:
    """``(local_path, path relative to src/, mode)`` for every internal-package
    file; ``mode`` is what the file is set to once uploaded, None for the
    upload's own (0644). ``local_path`` is the content itself for a file
    shipped as this process holds it: the vault helper, and the toolset's
    runtime with its table.

    Walks ``_SANDBOX_INTERNAL_PACKAGES`` with ``rglob("*")`` — every regular
    file except ``__pycache__`` ships, so data seeds can never silently drop
    out of the sync. Empty when ``src/__init__.py`` is missing. A *provider*
    whose computers never mount leaves out the file mount's daemon. Read off
    the class, so the upload and the manifest that gates it cannot be handed
    different sets.
    """
    livefs = provider is None or provider.mounts_livefs
    src_init = src_dir / "__init__.py"
    if not src_init.exists():
        return []
    files: list[tuple[Path | bytes, Path, int | None]] = [(src_init, Path("__init__.py"), None)]
    # The vault helper ships even with no secrets, so `from vault import get`
    # always imports.
    files.append((VAULT_MODULE_SOURCE.encode("utf-8"), Path("vault.py"), None))
    # The file-transfer runtime rides the same all-or-nothing module so it is
    # hashed into the manifest and re-shipped whenever it changes.
    files.append((_TRANSFER_RUNTIME_SOURCE, Path(TRANSFER_RUNTIME_SANDBOX_NAME), None))
    files.append((_TURN_CWD_SOURCE, Path(TURN_CWD_SANDBOX_NAME), None))
    for supervisor_file in sorted(_SUPERVISOR_SOURCE_DIR.glob("*.py")):
        files.append((
            supervisor_file,
            Path(SUPERVISOR_SANDBOX_PACKAGE) / supervisor_file.name,
            None,
        ))
    for livefs_file in sorted(_LIVEFS_SOURCE_DIR.glob("*.py")) if livefs else ():
        files.append((livefs_file, Path(LIVEFS_SANDBOX_PACKAGE) / livefs_file.name, None))
    # The engine's config file ships beside the modules: the wrapper points the
    # engine at it, and an engine handed a config path that is not there fails.
    for browser_file in package_files(_BROWSER_SOURCE_DIR):
        files.append((browser_file, Path(browser_protocol.PACKAGE_NAME) / browser_file.name, None))
    files.append((_BROWSER_SOURCE_DIR / "agent-browser", Path(_CLI_BIN, "agent-browser"), 0o755))
    # Run by Chrome from its PATH (``launch.APP_LINKS``), so executable.
    app_links = Path("app_links", "xdg-settings")
    files.append((_BROWSER_SOURCE_DIR / app_links, Path(browser_protocol.PACKAGE_NAME) / app_links, 0o755))
    # As root's package ships it, its table with the installed parts' wheels.
    from harness.core.sandbox import toolset_table

    for name, data in toolset_table.package():
        files.append((data, Path(TOOLSET_SOURCE_DIR.name) / name, None))
    cli_bundle = src_dir.parent / "cli" / "dist" / "la.mjs"
    if cli_bundle.is_file():
        files.append((cli_bundle, Path(_CLI_BIN.parent, "la.mjs"), None))
        # Run by name from PATH, so executable. `langalpha` is the CLI's name,
        # `la` its short one; one shim answers to both.
        shim = src_dir.parent / "cli" / "sandbox" / "shim"
        for name in CLI_NAMES:
            files.append((shim, Path(_CLI_BIN, name), 0o755))
    for pkg, module in _SANDBOX_INTERNAL_PACKAGES.items():
        pkg_dir = _internal_package_dir(module)
        if pkg_dir is None or not pkg_dir.exists():
            logger.warning(
                "Internal package not found - skipping",
                package=pkg,
                package_dir=str(pkg_dir),
            )
            continue
        for file_path in sorted(pkg_dir.rglob("*")):
            if not file_path.is_file() or "__pycache__" in file_path.parts:
                continue
            files.append((file_path, Path(pkg) / file_path.relative_to(pkg_dir), None))
        if pkg == "chartkit" and not (pkg_dir / "render" / "chart-render.html").is_file():
            fallback = Path(_CHART_RENDER_FALLBACK) if _CHART_RENDER_FALLBACK else None
            if fallback is not None and (fallback / "chart-render.html").is_file():
                for file_path in sorted(fallback.rglob("*")):
                    if file_path.is_file():
                        files.append((file_path, Path(pkg, "render") / file_path.relative_to(fallback), None))
    return files


def _internal_package_files(
    src_dir: Path, provider: "type[SandboxProvider] | None" = None
) -> list[tuple[Path | bytes, Path]]:
    """``(local_path, path relative to src/)`` for every file
    ``_internal_package_uploads`` ships."""
    return [(local, rel) for local, rel, _ in _internal_package_uploads(src_dir, provider)]


def _resolve_local_path(local_path: str, config_dir: Path | None) -> str | None:
    """Resolve a relative file path, trying *config_dir* first, then CWD."""
    p = Path(local_path)
    if not p.is_absolute() and config_dir:
        candidate = (config_dir / local_path).resolve()
        if candidate.exists():
            return str(candidate)
    if p.exists():
        return str(p)
    return None


def _entry_name(entry) -> str:
    """Extract name from a file entry — handles both dict and object forms."""
    if isinstance(entry, dict):
        return str(entry.get("name", entry))
    return str(getattr(entry, "name", entry))


def _entry_is_dir(entry) -> bool:
    """Extract is_dir from a file entry — handles both dict and object forms."""
    if isinstance(entry, dict):
        return bool(entry.get("is_dir", False))
    return bool(getattr(entry, "is_dir", False))


def _resolve_disabled_skills(disabled: frozenset[str]) -> frozenset[str]:
    """Disables as the sync must read them: a skill another enabled skill
    declares in ``requires`` keeps its files in the sandbox."""
    from harness.agent.middleware.skills import resolve_disabled_skills

    return resolve_disabled_skills(disabled)

