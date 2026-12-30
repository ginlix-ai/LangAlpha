"""The Python runtime an SSH computer's agent works with, installed without root.

Everything lands under ``~/.langalpha`` on the machine and nothing outside it
changes: a pinned uv, a uv-managed Python 3.12, a venv holding the sandbox's
default packages and a static ripgrep. Linux releases also offer a smaller
package set and opt-in reuse of system Python and verified local wheels.
No system package is installed.

No browser is downloaded: Chromium is about 600 MB on disk, and most machines
have a browser of their own. Where Playwright looks for its Chromium, the
install leaves a launcher that runs the machine's Chrome, Chromium, Edge or
Brave. On Linux a completed Chromium in the runtime or user cache is
also usable across Playwright revision changes. A machine with none says
so at launch.

One login may hold computers of several deployments at different versions, so
a runtime is a folder of its own, ``~/.langalpha/runtime/<id>/``, and each
computer names the one it uses in ``computers/<id>/runtime``, which its
``env.sh`` reads each time it is sourced. A runtime holds what a recipe pins:
uv and ripgrep (by version), the venv, Playwright's browsers and matplotlib's
font cache. Shared at the top are the stores their tools key by content and
lock themselves: uv's cache and the uv-managed Pythons, side by side.

Both are a contract between versions, since one version's collector runs for
another's computers on the same login: a record holds a bare runtime id on its
first line, a runtime is a direct child of ``runtime/``, and an id is the eight
letters and digits ``mktemp`` makes, prefixed with ``prep-`` for an online build.
Older collectors ignore that prefix and cannot delete a prepared environment
while its computer still names the old one. The collector recognizes both
forms and keeps any that a named runtime's
``.bootstrap.layers`` names as ``from=<path>``. A computer no start under this
layout has reached has no record.

A runtime's stamp (``.bootstrap``, the recipe hash) marks it ready. A start
can reuse a matching runtime without taking the lock. Linux also checks the
launcher layer. Under the lock it can replace forwarding scripts atomically
while the runtime stays usable. For recipe changes, remove the stamp before
modifying the runtime and take the first applicable path under the lock:

1. A complete runtime of the recipe exists: the computer joins it, so computers
   on one runtime stay on one across upgrades.
2. No other computer names its runtime: it is upgraded in place, redoing only
   the layers whose inputs changed (uv and ripgrep by their version, Python by
   the venv's interpreter, the packages and browsers by hashes in
   ``.bootstrap.layers``), so what the agent installed there stays.
3. A runtime no computer names exists (a create that failed part way, or one a
   removed computer left): the computer takes it up and the layered install
   finishes or upgrades it.
4. Otherwise a new one.

Wherever the computer moves, the packages its former venv held beyond the
recipe (the top-level one's for a computer older code started) are installed
again, only ever added: an install whose dry run would take out a package the
target holds, or replace it with another build, is refused. So a join
adds to a shared runtime as an agent's ``pip install`` would. A join carries
before it writes the record; elsewhere the record is written before the
install, naming the carry's source as ``from=`` in ``.bootstrap.layers``, so an
install cut short leaves a named runtime that the next start resumes in place,
and the collector keeps that source until the carry is done. Last, what no
computer names is collected (``GC_SH``).

A split Linux install builds privately before switching the active record.
It carries completed Playwright downloads even into a runtime with launchers,
skipping a live sibling if its launcher would need to move. When it fails, the
start goes on with the former runtime (``_ssh_hold``).

A deployment can pin a Linux archive. Its digest enters the recipe and the
packages layer. The script verifies it again under the lock and installs the
baseline from local wheels offline. User additions may still need a registry.

Without an archive the install asks uv's cache first and the package index only for what the
cache lacks, so a login that started before still starts with no reach to the
index when the recipe's packages did not change and its cache still holds them.
That includes the first start under this layout, which installs a runtime of
the computer's own: a login whose cache was cleared needs the index for it, and
until then its computers do not start. A new runtime copies uv and
ripgrep from its former one where their versions match, and Playwright's own
browsers, as hard links where it can, when the browsers layer is the same. A
venv is never copied: it holds absolute paths.

The runtime at the top of ``~/.langalpha`` (``bin``, ``venv``, ...) is the one
older code installs and its computers use, as does a computer no start under
this layout has reached. Nothing here installs into it, and only the removal of
the login's last computer takes it away, so a login keeps one stale copy until
then.

The script reports each phase as ``__phase <name> <epoch seconds>`` when it
begins, and ``__phase end`` when done, so the caller can time them.

A computer on the machine the server runs on may leave out what its owner does
not want (``INSTALL_GROUPS``). A changed selection reinstalls by the same layer
hashes, and ``uv pip install`` only adds: taking a group out of the selection
leaves its packages, and any Chromium, in place until the runtime is removed.
Naming no groups installs everything but Chromium, and hashes as it always has.
"""

from __future__ import annotations

from . import _ssh_launcher as launcher
from ._ssh_packages import GROUP_DISTRIBUTIONS as _GROUP_DISTRIBUTIONS, OPTIONS, runtime_probe
from ._ssh_carry import BROWSER_CARRY, carry_script, prior_source_script

import hashlib
import json
import re
import shlex
from collections.abc import Iterable
from dataclasses import dataclass

from src.config.ssh_release import RuntimeBundle
from ._ssh_unpack import done_with_bundle, unpack_bundle
from harness.core.sandbox._defaults import (
    DEFAULT_DEPENDENCIES,
    SANDBOX_PLAYWRIGHT_VERSION,
)

# Everything this module installs, relative to the login's home.
STATE_DIR = ".langalpha"
# Each computer's own folder, which names its runtime in ``RUNTIME_RECORD``.
COMPUTERS = f"{STATE_DIR}/computers"
RUNTIME_RECORD = "runtime"
# The runtimes, by id, each with its own ``STAMP_FILE`` and ``.layers``.
RUNTIMES = f"{STATE_DIR}/runtime"
STAMP_FILE = ".bootstrap"
CARRY_PENDING = ".carry-pending"
# A ``case`` pattern for a record that names no runtime in ``RUNTIMES``: none,
# or a name that would reach outside it.
NO_RUNTIME = '""|.*|*/*'
PHASE_MARK = "__phase "

UV_VERSION = "0.12.24"
RIPGREP_VERSION = "15.2.0"
PYTHON_VERSION = "3.12"
# By release target. Linux takes the musl builds, so they run on any glibc or
# none.
_UV_SHA256 = {
    "x86_64-unknown-linux-musl": "48170bd200a5430298c18f3b264485a1f3a8605f01088277daf6e37633edf0f5",
    "aarch64-unknown-linux-musl": "7f9ab4726d743b6a92e310477a7840c8a8a7b3938cb3c4657d541342fca75011",
    "x86_64-apple-darwin": "4fa82e37cb94767661f532b001e470b67a186c7260e305bd84ddb78fd545c0b6",
    "aarch64-apple-darwin": "0c4346de7abdb49495b393b9ec809fe387aa43e586be20fecb972216c1e71732",
}
_RIPGREP_SHA256 = {
    "x86_64-unknown-linux-musl": "33e15bcf1624b25cdd2a55813a47a2f95dbe126268203e76aa6a585d1e7b149c",
    "aarch64-unknown-linux-musl": "800b1e7206afe799dfb5a6901f23147cfaabe0e52210538100f61e86e1740915",
    "x86_64-apple-darwin": "af7825fcc69a2afc7a7aea55fc9af90e26421d8f20fe59df32e233c0b8a231c1",
    "aarch64-apple-darwin": "3750b2e93f37e0c692657da574d7019a101c0084da05a790c83fd335bad973e4",
}
# What the sandbox image's OS provides and a machine may not. uv's Python reads
# time zones from the OS's zoneinfo, which minimal images leave out, and
# zoneinfo falls back to this package.
_MACHINE_PACKAGES = ("tzdata",)
_PACKAGES = (*DEFAULT_DEPENDENCIES, *_MACHINE_PACKAGES)
MINIMAL_PACKAGES = (
    next(p for p in _PACKAGES if p.startswith("mcp==")),
    "httpx[http2]", "requests", "tzdata", "pyyaml", "aiohttp",
)
JOIN_MISSED = 76
MINIMAL_GROUPS = frozenset({"minimal"})

# What the owner of a computer on the server's own machine picks at setup.
# ``core`` is everything no group names, and its sizes count uv, ripgrep and
# Python. Sizes are what a Mac on Apple silicon measured, to show the owner the
# order of what they are choosing; Linux wheels differ.
INSTALL_GROUPS: dict[str, dict[str, bool | int]] = {
    "core": {"required": True, "default": True, "download_mb": 218, "disk_mb": 875},
    "browsing": {"required": False, "default": True, "download_mb": 117, "disk_mb": 410},
    "documents": {"required": False, "default": True, "download_mb": 55, "disk_mb": 170},
    # Playwright's own Chromium in place of the launcher below that runs the
    # machine's browser.
    "chromium": {"required": False, "default": False, "download_mb": 300, "disk_mb": 570},
}
_CHROMIUM_INSTALL = "playwright install chromium"

# What every script that changes the runtime holds while it does: an install,
# and an uninstall deleting it (``_ssh_shell.uninstall_script``). Each opens the
# file on descriptor 9 and then calls ``lock <seconds to wait>``.
LOCK_FILE = ".bootstrap.lock"
LOCK_SH = """lock() {
  if command -v flock >/dev/null 2>&1; then
    if flock --help 2>&1 | grep -q -- -w; then flock -w "$1" 9; return; fi
    # BusyBox flock has no -w: try again each second until the wait is up.
    _lock_end=$(( $(date +%s) + $1 ))
    until flock -n 9; do [ "$(date +%s)" -lt "$_lock_end" ] || return 1; sleep 1; done
    return
  fi
  # macOS has no flock(1). Perl takes the same flock(2) lock on descriptor 9,
  # and the lock stays with this shell's copy of it after perl exits.
  perl -MFcntl=:flock -e 'open(my $f, ">&=", 9) or exit 1; my $end = time + shift;
    until (flock($f, LOCK_EX | LOCK_NB)) { exit 1 if time >= $end; select(undef, undef, undef, 0.2) }' "$1"
}
"""


# Removing a few GB without holding the caller up: ``trash DIR`` makes a trash
# in DIR, on its disk, and ``drop PATH`` moves PATH into it, a rename, or
# deletes it in place where no trash could be made, setting ``f=1`` when it did
# not go. ``gone`` deletes, detached, every trash beside the last one made,
# one a killed delete left too, without the lock's descriptor 9, which would
# keep the lock held until the delete ends.
TRASH_SH = """trash() {
  t=$(mktemp -d "$1/.langalpha-removing.XXXXXX" 2>/dev/null) || t=
}
drop() {
  [ -e "$1" ] || [ -L "$1" ] || return 0
  if [ -n "$t" ]; then mv -- "$1" "$t"/ 2>/dev/null && return 0; fi
  rm -rf -- "$1" && return 0
  f=1; return 1
}
gone() {
  [ -n "$t" ] || return 0
  for _x in "${t%/*}"/.langalpha-removing.*; do
    [ -d "$_x" ] && { nohup rm -rf -- "$_x" >/dev/null 2>&1 9>&- & }
  done
  return 0
}
"""
# Run under the lock, with ``TRASH_SH``. ``la_ours PATH`` says whether PATH's
# name is a runtime id (see the module docstring); ``la_shared STATE ID ME``
# whether a computer but ME names runtime ID; ``la_held STATE ID [ME]`` whether
# any other computer names it or any pin or carry still needs it;
# ``la_gc STATE`` removes every runtime of ours none holds. One a computer
# names stays with nothing of it running, since the computer may start on it
# at any time without the lock. The runtime at the top of STATE is never
# collected: older code may install into it or point a computer's env back at
# it at any time.
_ID = "[[:alnum:]]" * 8
_PREPARED_ID = "prep-" + _ID
GC_SH = f"""la_ours() {{ case "${{1##*/}}" in {_ID}|{_PREPARED_ID}) return 0 ;; esac; return 1; }}
la_shared() {{
  for _d in "$1"/computers/*/; do
    _h=; {{ read -r _h < "${{_d}}{RUNTIME_RECORD}.full"; }} 2>/dev/null || :
    # A failed or abandoned preparation must not pin a runtime forever.
    if [ "$_h" = "$2" ] && [ -n "$(find "${{_d}}{RUNTIME_RECORD}.full" -mmin -1440 -print 2>/dev/null)" ]; then
      return 0
    fi
    _n=${{_d%/}}; _n=${{_n##*/}}; [ "$_n" = "$3" ] && continue
    _h=; {{ read -r _h < "${{_d}}{RUNTIME_RECORD}"; }} 2>/dev/null || :
    [ "$_h" = "$2" ] && return 0
  done
  return 1
}}
la_held() {{
  la_shared "$1" "$2" "${{3:-}}" && return 0
  for _l in "$1"/runtime/*/{STAMP_FILE}.layers; do
    grep -qxF "from=$1/runtime/$2" "$_l" 2>/dev/null || continue
    _l=${{_l%/*}}; la_shared "$1" "${{_l##*/}}" "" && return 0
  done
  return 1
}}
la_gc() {{
  trash "$1"
  for _r in "$1"/runtime/*/; do
    _r=${{_r%/}}; [ -d "$_r" ] && la_ours "$_r" || continue
    la_held "$1" "${{_r##*/}}" && continue
    drop "$_r" || :
  done
  rmdir -- "$1"/runtime 2>/dev/null || :
  gone
}}
"""


def default_groups() -> frozenset[str]:
    """The groups a computer installs when its owner picked none."""
    return frozenset(g for g, facts in INSTALL_GROUPS.items() if facts["default"])


def selected_groups(names: Iterable[str]) -> frozenset[str]:
    """*names* as what they install: required groups always, and Playwright
    wherever its Chromium is wanted.

    Raises:
        ValueError: A name is no group.
    """
    named = {name for name in names if name}
    unknown = sorted(named - INSTALL_GROUPS.keys())
    if unknown:
        raise ValueError(f"Unknown install group: {unknown[0]!r}")
    required = {g for g, facts in INSTALL_GROUPS.items() if facts["required"]}
    return frozenset(
        named | required | ({"browsing"} if "chromium" in named else set())
    )


def _distribution(requirement: str) -> str:
    return re.split(r"[\[=<>!~; ]", requirement, maxsplit=1)[0].lower()


LINUX_OPTIONS = {key: group.distributions for key, group in OPTIONS.items()}


def package_requirements(groups: frozenset[str] | None) -> tuple[str, ...]:
    if groups and "minimal" in groups:
        wanted = set().union(*(LINUX_OPTIONS[g] for g in groups - MINIMAL_GROUPS))
        return MINIMAL_PACKAGES + tuple(p for p in _PACKAGES if _distribution(p) in wanted)
    if groups is None:
        return _PACKAGES
    left_out = frozenset().union(
        *(d for g, d in _GROUP_DISTRIBUTIONS.items() if g not in groups)
    )
    return tuple(p for p in _PACKAGES if _distribution(p) not in left_out)


RECIPE_REVISION = 2


def recipe_hash(groups: frozenset[str] | None = None, *, bundle: str = "") -> str:
    """The archive and runtime contract. Forwarding scripts can refresh in place."""
    recipe = {
        "uv": [UV_VERSION, _UV_SHA256],
        "python": PYTHON_VERSION,
        "packages": package_requirements(groups),
        "ripgrep": [RIPGREP_VERSION, _RIPGREP_SHA256],
        "browsers": _browser_hash(groups),
        "revision": RECIPE_REVISION,
    }
    if bundle:
        recipe["bundle"] = bundle
    return hashlib.sha256(json.dumps(recipe, sort_keys=True).encode()).hexdigest()[:16]


def _hash(*parts: object) -> str:
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()[:16]


def package_layer(groups: frozenset[str] | None, bundle: str) -> str:
    return _hash(_hash(package_requirements(groups)), bundle)


def layer_hashes(groups: frozenset[str] | None = None) -> dict[str, str]:
    """What each stamped layer was installed from; a layer reinstalls when its
    hash changes. ``browsers`` is empty where there is no Playwright to set up."""
    return {
        "packages": _hash(package_requirements(groups)),
        "browsers": _browser_hash(groups),
    }


def _launcher_browser_layer(groups: frozenset[str] | None) -> str:
    """Only profiles with forwarding scripts need in-place launcher updates."""
    if groups is not None and ("browsing" not in groups or "chromium" in groups):
        return ""
    return _browser_hash(groups)


def _browser_hash(groups: frozenset[str] | None) -> str:
    # Both versions of a rolling deployment must be able to finish the same
    # helper candidate. Track in-place launcher edits outside that contract.
    if groups is not None and "browsing" not in groups:
        return ""
    if groups is not None and "chromium" in groups:
        return _hash(SANDBOX_PLAYWRIGHT_VERSION, _CHROMIUM_INSTALL)
    return _hash(SANDBOX_PLAYWRIGHT_VERSION, launcher.SYSTEM_LAUNCHER, launcher.MISSING_BROWSERS)


def phase_seconds(output: str) -> dict[str, float]:
    """How long each phase the script reported took, in order."""
    marks: list[tuple[str, float]] = []
    for line in output.splitlines():
        if line.startswith(PHASE_MARK):
            name, _, at = line[len(PHASE_MARK) :].partition(" ")
            try:
                marks.append((name, float(at)))
            except ValueError:
                continue
    return {
        name: round(max(0.0, marks[i + 1][1] - at), 1)
        for i, (name, at) in enumerate(marks[:-1])
    }


def last_phase(output: str) -> str | None:
    """The phase the script was in when it stopped."""
    for line in reversed(output.splitlines()):
        if line.startswith(PHASE_MARK):
            return line[len(PHASE_MARK) :].partition(" ")[0]
    return None


def failure_tail(output: str) -> str:
    """The end of a failed install's output, its phase marks taken out."""
    return "\n".join(
        line for line in output.splitlines() if not line.startswith(PHASE_MARK)
    ).strip()[-2000:]


@dataclass(frozen=True)
class RuntimePaths:
    """Where the installed pieces live, as the install script and ``env.sh``
    both name them, so the two cannot drift apart: ``root`` is the runtime's
    own folder, ``base`` holds the stores every runtime shares. Both are
    shell words, which each script sets."""

    base: str
    root: str
    bin: str
    venv: str
    venv_bin: str
    python: str
    cache: str
    uv_cache: str
    browsers: str
    matplotlib: str

    @classmethod
    def of(cls, base: str, root: str) -> RuntimePaths:
        return cls(
            base=base,
            root=root,
            bin=f"{root}/bin",
            venv=f"{root}/venv",
            venv_bin=f"{root}/venv/bin",
            python=f"{base}/python",
            cache=f"{base}/cache",
            uv_cache=f"{base}/cache/uv",
            browsers=f"{root}/ms-playwright",
            matplotlib=f"{root}/matplotlib",
        )


def _mac_exclusions_sh(base: str) -> str:
    """Shell keeping the runtime and caches under *base*, which a reinstall
    rebuilds, out of Time Machine and Spotlight on a Mac.

    Run at every stamp check as well as at an install, so a machine whose
    install is already current gets it too. Best effort, never failing either.
    The exclusion is marked done only once tmutil takes it, since over SSH it
    may need Full Disk Access the login gets later.
    """
    return (
        f'if [ -d "{base}" ] && [ "$(uname -s)" = Darwin ]; then\n'
        f'  [ -e "{base}/.metadata_never_index" ] || '
        f'touch "{base}/.metadata_never_index" 2>/dev/null || true\n'
        f'  [ -e "{base}/.tm-excluded" ] || {{ tmutil addexclusion "{base}" '
        f'>/dev/null 2>&1 && touch "{base}/.tm-excluded"; }} || true\n'
        "fi\n"
    )


def _chromium_steps(p: RuntimePaths, recorded: str) -> str:
    """Downloads Playwright's own Chromium, unstamped and not failing the
    install when the download does, as the launcher's steps are.

    A new runtime whose former one holds this same layer takes its browsers
    first, as hard links, else clones or a copy, and Playwright then finds
    them installed. Its browsers are never written in place: an upgrade
    installs another version beside them and unlinks the old one.
    """
    was = RuntimePaths.of(p.base, "$from").browsers
    return f"""  if [ -n "$from" ] && [ -z "$(ls -A "$B")" ] && [ -d "{was}" ] &&
    grep -qxF "browsers={recorded}" "$from/{STAMP_FILE}.layers" 2>/dev/null; then
    for c in "cp -al" "cp -Rpc" "cp -Rp"; do
      if $c "{was}/." "$B/" 2>/dev/null; then echo "Took the browsers ($c)"; break; fi
      rm -rf "$B"; mkdir -p "$B"
    done
  fi
  if PLAYWRIGHT_BROWSERS_PATH="$B" "{p.venv_bin}/python" -m {_CHROMIUM_INSTALL}; then
    record browsers {recorded}
  else
    echo "Playwright's Chromium was not downloaded." >&2
  fi
"""


_LAYER_RECORDS = f"""current() {{ grep -qxF "$1=$2" "$R/{STAMP_FILE}.layers" 2>/dev/null; }}
record() {{
  {{
    if [ -f "$R/{STAMP_FILE}.layers" ]; then
      grep -v "^$1=" "$R/{STAMP_FILE}.layers" || [ "$?" = 1 ] || return 1
    fi
    [ -z "$2" ] || echo "$1=$2"
  }} > "$R/{STAMP_FILE}.layers.new" || return 1
  mv "$R/{STAMP_FILE}.layers.new" "$R/{STAMP_FILE}.layers"
}}
"""


def _browsers_layer(
    p: RuntimePaths, groups: frozenset[str] | None, recorded: str, *, staged: bool = False
) -> str:
    if not recorded:
        return ""
    steps = (
        _chromium_steps(p, recorded)
        if groups is not None and "chromium" in groups
        else launcher.launcher_steps(p.venv_bin, recorded, _hash(launcher.LAUNCHER))
    )
    # An interrupted helper finalization can have recorded a launcher layer
    # without publishing the final stamp. Recreate its launchers on replay.
    setup = f"""  phase browsers
  B="{p.browsers}"
  record browsers ""
  mkdir -p "$B" || {{ echo "Could not create the browser directory." >&2; return 0; }}
  # Launchers from an earlier install go first, so the probe sees only
  # Playwright's own browsers. One that `playwright install` has since
  # replaced with the real build, marked complete, stays.
  for d in "$B"/*/; do
    if [ -f "$d.langalpha-launcher" ] && [ ! -f "${{d}}INSTALLATION_COMPLETE" ]; then rm -rf "$d"; fi
  done
{steps}"""
    if not staged:
        setup = f"""if ! current browsers {recorded}; then
  rm -f "$R/{STAMP_FILE}"
{setup}fi
"""
    return "installed_launcher=\n" + setup


def _stamp(want: str, browsers: str) -> str:
    write = (
        f'[ ! -d "$R/{STAMP_FILE}" ] && echo {want} > "$R/{STAMP_FILE}.new" && '
        f'mv "$R/{STAMP_FILE}.new" "$R/{STAMP_FILE}" || exit 1'
    )
    if not browsers:
        return write
    # A browsers layer that did not install leaves the stamp unwritten, so the
    # next start runs the script again and retries it.
    # Until the stamp lands, an older backend may replay setup and replace
    # our scripts. Only certify launchers installed by this invocation.
    return f"""if current browsers {browsers}; then
  {write}
  if [ -n "$installed_launcher" ]; then
    record launcher "$installed_launcher" || echo "Could not record the launcher update. Will retry on the next start." >&2
  fi
fi"""


def preparation_stamp(plan: RuntimeBundle) -> str:
    """The helper certifies Python packages before the backend sets up launchers."""
    if plan.groups and "browsing" in plan.groups:
        return _hash("python-only-v1", plan.fingerprint)
    return plan.fingerprint


def finish_launchers(
    computer: str, source: str, active: str, candidate: str, plan: RuntimeBundle, wait: int
) -> str:
    """Finish only the acknowledged pin. Ordinary starts never join a Python-only stamp."""
    assert plan.partial and plan.groups and "browsing" in plan.groups
    if not re.fullmatch(r"(prep-)?[a-zA-Z0-9]{8}", active) or not re.fullmatch(
        r"prep-[a-zA-Z0-9]{8}", candidate
    ):
        raise ValueError("Invalid runtime identity")
    p = RuntimePaths.of("$L", "$R")
    browsers = layer_hashes(plan.groups)["browsers"]
    return f"""set -euo pipefail
L="$HOME/{STATE_DIR}"; D="$HOME/{COMPUTERS}/"{shlex.quote(computer)}
R="$L/runtime/{candidate}"
exec 9>"$L/{LOCK_FILE}"
{LOCK_SH}lock {int(wait)} || exit 75
[ ! -e "$D/{REPAIR_REQUEST}" ] && [ ! -L "$R" ] && [ ! -e "$R/{CARRY_PENDING}" ] &&
  grep -qxF {active} "$D/{RUNTIME_RECORD}" &&
  grep -qxF {shlex.quote(source)} "$L/runtime/{active}/{STAMP_FILE}" &&
  grep -qxF {candidate} "$D/{RUNTIME_RECORD}.full" || exit 75
{_LAYER_RECORDS}current packages {package_layer(plan.groups, plan.digest)} || exit 75
# A sibling may have finished this same candidate between the two locks.
if grep -qxF {plan.fingerprint} "$R/{STAMP_FILE}"; then
  current browsers {browsers} || exit 75
else
  grep -qxF {preparation_stamp(plan)} "$R/{STAMP_FILE}" || exit 75
  phase() {{ :; }}
  setup_browsers() {{
    {_browsers_layer(p, plan.groups, browsers, staged=True)}
  }}
  setup_browsers
  current browsers {browsers} || exit 1
  {_stamp(plan.fingerprint, browsers)}
fi
# A ready recipe can still be unusable by this computer. Retry before
# stopping it if a sibling now owns a launcher we would have to replace.
{prior_source_script(STAMP_FILE)}{BROWSER_CARRY}
o="$L/runtime/{active}"
browsers check "$R" "$o" "$(prior_source "$o")" || exit 75
"""


def package_sources(home: str, computer_dir: str) -> str:
    """Read URLs as data. Never source a user-writable file as a script."""
    return f"""for __la_dir_src in {home} {computer_dir}; do
  for __la_kind in python-index npm-registry; do
    __la_src="$__la_dir_src/$__la_kind"
    [ -f "$__la_src" ] || continue
    __la_url=
    IFS= read -r __la_url < "$__la_src" || :
    case "$__la_url" in
      *[!a-zA-Z0-9.:_~/-]*|https:///*|https://) continue ;;
      https://*) ;;
      *) continue ;;
    esac
    case "$__la_kind" in
      python-index) export UV_DEFAULT_INDEX="$__la_url" PIP_INDEX_URL="$__la_url" ;;
      npm-registry) export npm_config_registry="$__la_url" ;;
    esac
  done
done
unset __la_dir_src __la_src __la_kind __la_url"""


# In the computer's folder. A request stays until a reinstall meets it.
REPAIR_REQUEST = ".repair-runtime"
REPAIR_ASSETS = ".repair-assets"
# The recipe that did not install and the repair it tried (``_ssh_hold``).
HELD_RECORD = "runtime.held"


def bootstrap_script(
    *,
    lock_wait_s: int,
    computer: str,
    groups: frozenset[str] | None = None,
    bundle: str = "",
    plan: RuntimeBundle | None = None,
    join_only: bool = False,
    prepare_only: bool = False,
    receipt: str = "",
) -> str:
    """Bash that makes *computer*'s runtime one of this recipe, installing
    only what it lacks, and collects what no computer names; safe to run again.

    Another install holding the lock is waited on for up to *lock_wait_s*, and
    usually leaves nothing to do.
    """
    if plan:
        if bundle or groups is not None:
            raise ValueError("The install plan already specifies its packages and digest")
        groups, bundle = plan.groups, plan.digest
    system = plan and plan.system_python
    interpreter = "/usr/bin/python3.12" if system else f"{PYTHON_VERSION} --python-preference only-managed"
    want = recipe_hash(groups, bundle=bundle)
    layers = layer_hashes(groups)
    browser_layer = _launcher_browser_layer(groups)
    refresh = launcher.refresh_steps(browser_layer, _hash(launcher.LAUNCHER)) if browser_layer else ":"
    uv_sha = " ".join(f"{a}={s}" for a, s in _UV_SHA256.items())
    rg_sha = " ".join(f"{a}={s}" for a, s in _RIPGREP_SHA256.items())
    if bundle:
        if not re.fullmatch("[0-9a-f]{64}", bundle):
            raise ValueError("Invalid runtime digest")
        layers["packages"] = package_layer(groups, bundle)
    packages = " ".join(shlex.quote(p) for p in package_requirements(groups))
    # The script names the shared stores under $L and the runtime's own
    # folders under $R, which it sets once it has chosen the runtime.
    p = RuntimePaths.of("$L", "$R")
    me = shlex.quote(computer)
    # Pin the candidate while env.sh still resolves the active installation.
    if prepare_only and (not plan or groups == MINIMAL_GROUPS):
        raise ValueError("Only upgrades can be prepared online")
    active = f'"$D"/{RUNTIME_RECORD}'
    record = active + ".full" if prepare_only else active
    clear_candidate = not prepare_only and plan and groups != MINIMAL_GROUPS
    publish = ""
    if prepare_only:
        publish = 'name "$R" || exit 1'
    elif plan:
        publish = f"""# Setup and verification can take long enough for another download.
if [ -n "$from" ]; then
  browsers verify "$R" "$from" "$prior" || copy_browsers "$R" "$from" "$prior" || exit 1
fi
name "$R" || exit 1
if [ -f "$D/{REPAIR_REQUEST}" ]; then mv -f "$D/{REPAIR_REQUEST}" "$D/{REPAIR_ASSETS}"; fi"""
    return f"""set -euo pipefail
L="$HOME/{STATE_DIR}"; D="$HOME/{COMPUTERS}/"{me}
now() {{ if [ -n "${{EPOCHREALTIME:-}}" ]; then echo "${{EPOCHREALTIME/,/.}}"; else date +%s; fi; }}
phase() {{ echo "{PHASE_MARK}$1 $(now)"; }}
mkdir -p "$L"
chmod 700 "$L"
{_mac_exclusions_sh("$L")}{LOCK_SH}{TRASH_SH}{GC_SH}{_LAYER_RECORDS}
{runtime_probe(minimal=bool(groups), options=(groups or set()) - MINIMAL_GROUPS, thorough=False) if plan else 'healthy() { [ -x "$1/venv/bin/python" ]; }'}
reusable() {{ {f'[ ! -f "$D/{REPAIR_REQUEST}" ] && ' if plan else ''}healthy "$1"; }}
stamped() {{ _s=; {{ read -r _s < "$1/{STAMP_FILE}"; }} 2>/dev/null || :; [ "$_s" = {want} ] && reusable "$1"; }}
read_active() {{
  r=; {{ read -r r < {active}; }} 2>/dev/null || :
  case "$r" in {NO_RUNTIME}) R= ;; *) R="$L/runtime/$r"; [ -d "$R" ] || R= ;; esac
}}
defer_refresh() {{
  # Optional launcher maintenance can wait. Changes to the runtime cannot.
  read_active
  if [ -n "$R" ] && {f"current browsers {browser_layer}" if browser_layer else "false"} && stamped "$R"; then phase end; exit 0; fi
}}
phase lock
# Open on the group. POSIX mode makes a failed open on exec fatal.
{{ exec 9>&8; }} 8>"$L/{LOCK_FILE}" || {{ defer_refresh; exit 1; }}
if ! lock 0; then
  defer_refresh
  lock {int(lock_wait_s)} || {{ echo "Another install of the runtime is still running." >&2; exit 75; }}
fi
# Under the lock, so a removal that held it may have taken them.
mkdir -p "{p.cache}" "$L/runtime"
# What an install or a carry left under a runtime is a dead one's: each runs
# under the lock, which this start now holds.
rm -rf "$L"/runtime/*/.install.*
{package_sources('"$L"', '"$D"')}
export UV_PYTHON_INSTALL_DIR="{p.python}" UV_CACHE_DIR="{p.uv_cache}" UV_NO_CONFIG=1
# uv from its cache first, and from the index only for what the cache lacks.
uvo() {{
  UV_OFFLINE=1 "$@" 2>/dev/null && return
  echo "Fetching what uv's cache does not hold"
  "$@"
}}
{carry_script(plan, STAMP_FILE)}name() {{
  [ ! -d {record} ] || {{ echo "The computer's runtime record is a folder: $D/{RUNTIME_RECORD}" >&2; exit 1; }}
  {{ echo "${{1##*/}}" > {record}.new && mv -f {record}.new {record}; }} ||
    {{ echo "The computer's folder is gone." >&2; exit 1; }}
  {f'rm -f {active}.full' if clear_candidate else ':'}
  {f'rm -f "$D/{HELD_RECORD}"' if plan and not prepare_only else ':'}
}}
{BROWSER_CARRY if plan else ""}
refresh_launchers() {{
  {refresh}
}}
setup_browsers() {{
  {_browsers_layer(p, groups, layers["browsers"]) or ":"}
}}
phase check
{'[ ! -f "$D/' + REPAIR_REQUEST + '" ] || exit 1' if prepare_only else ''}
read_active
if [ -n "$R" ] && stamped "$R"; then refresh_launchers; la_gc "$L" || :; phase end; exit 0; fi
# A verified split runtime can run without the optional browser. Retry
# only that layer, without rebuilding the venv or dropping user additions.
if [ -n "$R" ] && current pending_browser {want} && reusable "$R"; then
  setup_browsers
  {_stamp(want, layers["browsers"])}
  if stamped "$R"; then record pending_browser ""; fi
  phase end
  exit 0
fi
# The venv whose packages go along wherever the computer moves: its runtime's,
# or the top-level one's if older code started it.
o=$R
[ -n "$o$r" ] || [ ! -e "$D/env.sh" ] || o=$L
# The live source may still gain, lose or upgrade packages until cutover.
prior=$(prior_source "$o")
{"o=" if prepare_only else ""}
# 1. A complete runtime of this recipe. The carry goes first, so a join cut
# short leaves the computer on its former runtime, which then stays.
n=
# Prefer the candidate pinned by this computer. A verified Python install
# may still owe a browser launcher. Never accept another recipe's marker.
candidate=; {{ read -r candidate < {active}.full; }} 2>/dev/null || :
case "$candidate" in {_ID}|{_PREPARED_ID}) ;; *) candidate= ;; esac
for x in "$L/runtime/$candidate" "$L"/runtime/*/; do
  x=${{x%/}}
  la_ours "$x" || continue
  [ ! -e "$x/{CARRY_PENDING}" ] || continue
  {f'case "${{x##*/}}" in {_PREPARED_ID}) ;; *) continue ;; esac' if prepare_only else ""}
  if stamped "$x" || {{ [ "$x" = "$L/runtime/$candidate" ] &&
    grep -qxF pending_browser={want} "$x/{STAMP_FILE}.layers" 2>/dev/null && reusable "$x"; }}; then
    {'browsers check "$x" "${R:-$o}" "$prior" || continue' if plan else ":"}
    n=$x; break
  fi
done
if [ -n "$n" ]; then
  if [ -n "$o" ]; then
    phase carry
    # A split carry can add some packages before failing or losing its
    # connection. Until publication, exclude this target from future joins.
    # Existing users can still use it through their own runtime records.
    {'touch "$n/' + CARRY_PENDING + '"' if plan else ':'}
    if ! carry_packages "$o" "$n" "$prior"; then
      echo "The computer stays on its former runtime until its packages and browsers can go along." >&2
      exit 1
    fi
    # On a live runtime browser copies only add complete directories
    # atomically. A failed copy cannot invalidate the sibling's packages.
    # Keep private targets fenced while moving their launchers aside.
    {f'if browser_target_live "$n"; then rm -f "$n/{CARRY_PENDING}"; fi' if plan else ':'}
    {'copy_browsers "$n" "$o" "$prior" || exit 1' if plan else ':'}
  fi
  if [ -f "$n/{STAMP_FILE}" ]; then R="$n" refresh_launchers; fi
  name "$n"
  {'rm -f "$n/' + CARRY_PENDING + '"' if plan else ':'}
  la_gc "$L" || :; phase end; exit 0
fi
{f"exit {JOIN_MISSED}" if join_only else ""}
# 2. Its runtime, in place, when no other computer names it. Else 3. one no
# computer holds, or 4. a new one, either named before the install, so one cut
# short is resumed, with the carry's source, which the collector then keeps.
if {"true" if plan else "false"}; then
  # A failed carry disqualifies this candidate. Release only our pin before
  # allocating a replacement. Active records and other pins still protect it.
  if [ -n "$candidate" ] && [ -e "$L/runtime/$candidate/{CARRY_PENDING}" ]; then
    rm -f {active}.full
  fi
  # A killed installer cannot run its EXIT trap. Collect abandoned venvs
  # before allocating another, keeping every named runtime and carry source.
  la_gc "$L" || :
  mkdir -p "$L/runtime"
  # Keep the former record valid until the new venv passes verification.
  R=$(mktemp -d "$L/runtime/{"prep-" if prepare_only else ""}XXXXXXXX")
  if [ -n "$o" ]; then echo "from=$o" > "$R/{STAMP_FILE}.layers"; fi
elif [ -z "$R" ] || la_shared "$L" "$r" {me}; then
  R=
  for x in "$L"/runtime/*/; do
    x=${{x%/}}; if la_ours "$x" && ! la_held "$L" "${{x##*/}}"; then R=$x; break; fi
  done
  [ -n "$R" ] || R=$(mktemp -d "$L/runtime/XXXXXXXX")
  {{ grep -v "^from=" "$R/{STAMP_FILE}.layers" 2>/dev/null || :; [ -z "$o" ] || echo "from=$o"; }} > "$R/{STAMP_FILE}.layers.new"
  mv -f "$R/{STAMP_FILE}.layers.new" "$R/{STAMP_FILE}.layers"
  name "$R"
fi
# The stamp may say the runtime is complete no longer.
rm -f "$R/{STAMP_FILE}"
if grep -q "^pending_browser=" "$R/{STAMP_FILE}.layers" 2>/dev/null; then record pending_browser ""; fi
mkdir -p "{p.bin}"
case "$(uname -m)" in
  x86_64|amd64) a=x86_64 ;;
  aarch64|arm64) a=aarch64 ;;
  *) echo "Unsupported processor architecture: $(uname -m)" >&2; exit 2 ;;
esac
case "$(uname -s)" in
  Linux) a=$a-unknown-linux-musl ;;
  Darwin) a=$a-apple-darwin ;;
  *) echo "Unsupported operating system: $(uname -s)" >&2; exit 2 ;;
esac
sha_for() {{ for kv in $2; do [ "${{kv%%=*}}" = "$1" ] && echo "${{kv#*=}}"; done; }}
fetch() {{
  {'[ -f "$2" ] || exit 1; return 0' if bundle else ""}
  if command -v curl >/dev/null 2>&1; then curl -fsSL --retry 3 -o "$2" "$1"
  else wget -q -O "$2" "$1"; fi
}}
verify() {{
  if command -v sha256sum >/dev/null 2>&1; then h=$(sha256sum "$1"); else h=$(shasum -a 256 "$1"); fi
  [ "${{h%% *}}" = "$2" ] || {{ echo "${{1##*/}} does not match its pinned SHA-256." >&2; return 1; }}
}}
w=$(mktemp -d "$R/.install.XXXXXX")
cleanup_install() {{
  # A split install owns a fresh directory until it is published. Never
  # remove an existing runtime being repaired in place.
  {f'if ! grep -qxF "${{R##*/}}" {record} 2>/dev/null; then rm -rf "$R"; return; fi' if plan else ""}
  rm -rf "$w"
}}
trap cleanup_install EXIT
# The former runtime of a computer that moved here: its uv and ripgrep spare
# a download where their versions are right, and its packages go along below.
from=$(sed -n 's/^from=//p' "$R/{STAMP_FILE}.layers" 2>/dev/null) || from=
for b in uv uvx rg; do
  [ -z "$from" ] || [ -e "{p.bin}/$b" ] || [ ! -x "$from/bin/$b" ] || cp -p "$from/bin/$b" "{p.bin}/" || :
done

{unpack_bundle(bundle, plan)}
if [ "$("{p.bin}/uv" --version 2>/dev/null | cut -d" " -f2)" != {UV_VERSION} ] ||
   [ "$("{p.bin}/uvx" --version 2>/dev/null | cut -d" " -f2)" != {UV_VERSION} ]; then
  phase uv
  echo "Installing uv {UV_VERSION}"
  n="uv-$a"
  fetch "https://github.com/astral-sh/uv/releases/download/{UV_VERSION}/$n.tar.gz" "$w/uv.tgz"
  verify "$w/uv.tgz" "$(sha_for "$a" "{uv_sha}")"
  tar -xzf "$w/uv.tgz" -C "$w"
  install -m 0755 "$w/$n/uv" "$w/$n/uvx" "{p.bin}/"
fi

if [ "$("{p.bin}/rg" --version 2>/dev/null | head -1 | cut -d" " -f2)" != {RIPGREP_VERSION} ]; then
  phase ripgrep
  echo "Installing ripgrep {RIPGREP_VERSION}"
  n="ripgrep-{RIPGREP_VERSION}-$a"
  fetch "https://github.com/BurntSushi/ripgrep/releases/download/{RIPGREP_VERSION}/$n.tar.gz" "$w/rg.tgz"
  verify "$w/rg.tgz" "$(sha_for "$a" "{rg_sha}")"
  tar -xzf "$w/rg.tgz" -C "$w"
  install -m 0755 "$w/$n/rg" "{p.bin}/rg"
fi

# The venv is kept while its interpreter is the right Python and still runs.
if ! "{p.venv_bin}/python" -c "import sys; raise SystemExit('%d.%d' % sys.version_info[:2] != '{PYTHON_VERSION}')" 2>/dev/null; then
  phase python
  echo "Installing Python {PYTHON_VERSION}"
  # --no-bin: by default uv also links python3.X into ~/.local/bin, on the
  # owner's own PATH, where it would shadow theirs.
  {":" if system else f'uvo "{p.bin}/uv" python install --no-bin {PYTHON_VERSION}'}
  # The packages go with the venv they were installed in.
  record packages ""
  venv() {{ rm -rf "{p.venv}"; "{p.bin}/uv" venv --seed --python {interpreter} "{p.venv}"; }}
  uvo venv
fi

if ! current packages {layers["packages"]}; then
  phase packages
  echo "Installing packages"
  # A Mac has no build tools to count on, and a package's newest version may
  # have no wheel for its chip or macOS: take the newest that has one.
  build=; [ "$(uname -s)" != Darwin ] || build=--no-build
  uvo "{p.bin}/uv" pip install --python "{p.venv_bin}/python" $build --compile-bytecode {packages}
  {f'"{p.bin}/uv" pip list --python "{p.venv_bin}/python" --format json > "$R/.baseline.json"' if plan else ""}
  record packages {layers["packages"]}
fi

{done_with_bundle(bundle, p.uv_cache)}
if [ -n "$from" ]; then
  phase carry
  {"carry_packages" if plan else "carry"} "$from" "$R" "$prior" || exit 1
  {'copy_browsers "$R" "$from" "$prior" || exit 1' if plan else ':'}
  record from ""
fi

setup_browsers
if [ "$(uname -s)" = Darwin ]; then
  phase fonts
  # matplotlib 3.11 lists a Mac's fonts with system_profiler, which returns
  # none on macOS 27, and then cannot be imported. Its font cache, built here
  # from the font folders instead, spares it the call. Rebuilt every install,
  # so a new matplotlib never reads an older one's.
  rm -f "{p.matplotlib}"/fontlist-*.json
  MPLCONFIGDIR="{p.matplotlib}" "{p.venv_bin}/python" -c '
import subprocess
run = subprocess.check_output
def check_output(args, *a, **k):
    if list(args[:1]) == ["system_profiler"]:
        raise OSError("not used")
    return run(args, *a, **k)
subprocess.check_output = check_output
import matplotlib.font_manager' || echo "The matplotlib font cache was not built." >&2
fi

{f'"{p.bin}/uv" pip check --python "{p.venv_bin}/python" && healthy "$R" || exit 1' if plan else ""}
{receipt}
phase prune
"{p.bin}/uv" cache prune >/dev/null 2>&1 || true
{_stamp(want, layers["browsers"])}
{f'if ! current browsers {layers["browsers"]}; then record pending_browser {want}; fi' if plan and layers["browsers"] else ''}
{publish}
la_gc "$L" || :
phase end
echo "Runtime ready"
"""


def stamp_check_script(
    computer: str, groups: frozenset[str] | None = None, bundle: str = "", *,
    check_shared: bool = False, show_source: bool = False, held: str = ""
) -> str:
    """Prints ``current`` when *computer*'s record names a runtime stamped with
    this recipe. Read without the lock: a runtime a computer names is never
    removed, and its stamp goes before anything the recipe put in it changes
    (a join's carry only adds packages). *held* is shell that answers first for
    a start, of a repair and a recipe that lately failed."""
    want = recipe_hash(groups, bundle=bundle)
    record = f'"$HOME"/{COMPUTERS}/{shlex.quote(computer)}/{RUNTIME_RECORD}'
    # A join can miss under the lock. Keep the source for a subsequent prepare.
    identity = ' "$s" "$h" "$pin"' if show_source else ""
    # Only the helper depends on the active interpreter. Without its identity
    # the installer uses the staged bootstrap, including after a missed join.
    ready = ""
    if show_source:
        ready = f"""
pin=
case "$h" in
  {_ID}|{_PREPARED_ID})
    pin=$(timeout -k 1 5 "$HOME/{RUNTIMES}/$h/venv/bin/python" -ISB -c '
import fcntl, hashlib, importlib.metadata, json, os, shutil, ssl, subprocess, sys, tarfile, tempfile, venv
try:
    pin = os.stat(sys.argv[1])
except FileNotFoundError:
    print("-")
else:
    print(pin.st_ino, pin.st_mtime_ns, sep=":")
' {record}.full 2>/dev/null) || s= ;;
  *) s= ;;
esac
"""
    # A launcher update needs the lock, but no archive transfer.
    refresh = ""
    if browser_layer := _launcher_browser_layer(groups):
        refresh = (
            f'if ! grep -qxF launcher={_hash(launcher.LAUNCHER)} "$HOME/{RUNTIMES}/$h/{STAMP_FILE}.layers" 2>/dev/null '
            f'&& grep -qxF browsers={browser_layer} "$HOME/{RUNTIMES}/$h/{STAMP_FILE}.layers" 2>/dev/null '
            '&& [ "$(uname -s)" = Linux ]; then echo join; exit 0; fi; '
        )
    shared = ""
    probe = 'healthy() { [ -x "$1/venv/bin/python" ]; }\n'
    if check_shared:
        probe = runtime_probe(minimal=bool(groups), options=(groups or set()) - MINIMAL_GROUPS, thorough=False)
        held = held or f'if [ -f "$HOME"/{COMPUTERS}/{shlex.quote(computer)}/{REPAIR_REQUEST} ]; then echo repair; exit 0; fi\n'
        shared = f"""
if [ -n "$h" ] && grep -qxF pending_browser={want} "$HOME/{RUNTIMES}/$h/{STAMP_FILE}.layers" 2>/dev/null &&
  healthy "$HOME/{RUNTIMES}/$h"; then
  echo join{identity}; exit 0
fi
# A join rechecks health under the lock. Avoid importing Full twice
# during the switch, and skip the active record we already checked.
candidate=; {{ read -r candidate < {record}.full; }} 2>/dev/null || :
case "$candidate" in {_ID}|{_PREPARED_ID})
  if [ ! -e "$HOME/{RUNTIMES}/$candidate/{CARRY_PENDING}" ] &&
    grep -qxF pending_browser={want} "$HOME/{RUNTIMES}/$candidate/{STAMP_FILE}.layers" 2>/dev/null; then echo join{identity}; exit 0; fi ;;
esac
for x in "$HOME"/{RUNTIMES}/{_ID} "$HOME"/{RUNTIMES}/{_PREPARED_ID}; do
  if [ "${{x##*/}}" != "$h" ] && [ ! -e "$x/{CARRY_PENDING}" ] &&
    grep -qxF {want} "$x/{STAMP_FILE}" 2>/dev/null; then
    echo join{identity}; exit 0
  fi
done
"""
    return (
        _mac_exclusions_sh(f"$HOME/{STATE_DIR}")
        + probe
        + f"h=; s=; {{ read -r h < {record}; }} 2>/dev/null || :; "
        + f'case "$h" in {NO_RUNTIME}) h= ;; *) '
        + f'{{ read -r s < "$HOME/{RUNTIMES}/$h/{STAMP_FILE}"; }} 2>/dev/null || : ;; esac\n'
        + held
        + f'if [ "$s" = {want} ] && healthy "$HOME/{RUNTIMES}/$h"; then {refresh}echo current; exit 0; fi\n'
        + ready
        + shared
        + f"echo stale{identity}\n"
    )
