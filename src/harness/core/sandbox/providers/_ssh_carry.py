"""Carry user packages and downloaded browsers before publishing a replacement venv."""

import json
import shlex

from src.config.ssh_release import RuntimeBundle

_CARRIED = r"""import json, re, sys
from pathlib import Path
d = Path(sys.argv[1])
def key(name):
    return re.sub(r"[-_.]+", "-", name).lower()
have = {key(p["name"]) for p in json.loads((d / "is.json").read_text())}
baseline = set()
if len(sys.argv) > 2 and Path(sys.argv[2]).is_file():
    try:
        baseline = {key(p["name"]) for p in json.loads(Path(sys.argv[2]).read_text())}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        sys.exit(65)
elif len(sys.argv) > 3:
    baseline = {key(name) for name in json.loads(sys.argv[3])}
urls = {}
for line in (d / "was").read_text().splitlines():
    name, at, _ = line.partition(" @ ")
    if at:
        urls[key(name)] = line
for p in json.loads((d / "was.json").read_text()):
    k = key(p["name"])
    if k in have or k in baseline:
        continue
    where = p.get("editable_project_location")
    print("-e " + Path(where).as_uri() if where else urls.get(k) or p["name"] + "==" + p["version"])
"""


def prior_source_script(stamp: str) -> str:
    return f"""# Read once under the lock. A cut-short runtime can itself owe a carry.
prior_source() {{
  [ -n "$1" ] && sed -n 's/^from=//p' "$1/{stamp}.layers" 2>/dev/null || :
}}
"""


def carry_script(plan: RuntimeBundle | None, stamp: str) -> str:
    return f"""# carry FROM TO: what FROM's venv holds beyond TO's goes into TO's, at FROM's
# versions where they go with TO's packages, else at any, never moving or
# replacing one TO holds. Editable and direct-reference installs go too, from
# where they point.
# One by one when they do not go in together. A split release must keep
# the former runtime available for retry if any user packages are missing.
preserve_unreadable() {{
  echo "Not installed again from the former runtime: $1 could not be read." >&2
  if {"true" if plan else "false"} && [ "$1" != "$L" ] && [ -d "$1" ] && la_ours "$1"; then
    # After publication even an older collector can remove the source.
    # Keep a snapshot outside every collector's ID namespace first. A
    # sibling still using the original must keep its path and its own files.
    _backup=$(mktemp -d "$1.unreadable.XXXXXXXX") || return 1
    if ! cp -a "$1/." "$_backup/"; then
      rm -rf -- "$_backup"
      return 1
    fi
    echo "Saved the former runtime in $_backup" >&2
  fi
}}
carry() {{
  [ -n "$1" ] || return 0
  [ -x "$1/venv/bin/python" ] || {{
    [ "$1" = "$L" ] || preserve_unreadable "$1" || return 1
    return 0
  }}
  _u="$2/bin/uv"; _py="$2/venv/bin/python"; _k=; _off=
  # Under TO, where the next start clears what a killed one left. Every
  # distribution TO holds is pinned at its version, an editable or a URL one
  # too, which uv refuses as a requirement in a constraints file. Failing
  # here is a carry not done, which the caller tries again.
  _c=$(mktemp -d "$2/.install.carry.XXXXXX") &&
    "$_u" pip list -q --python "$_py" --format json > "$_c/is.json" &&
    "$_u" pip list -q --python "$_py" --format freeze > "$_c/pins" || {{
    echo "Could not read the packages of the runtime $2 to add those of $1 to it." >&2
    return 1
  }}
  # Only ever adds: an install whose dry run would take out anything TO
  # holds, another build of the same version too, is refused. Read without
  # color, which a login's FORCE_COLOR would otherwise put around the mark.
  _in() {{
    _o=$("$_u" pip install --python "$_py" -c "$_c/pins" --dry-run --color never "$@" 2>&1 </dev/null) || return 1
    case "
$_o" in *"
 - "*) return 1 ;; esac
    "$_u" pip install --python "$_py" -c "$_c/pins" "$@" </dev/null
  }}
  if "$_u" pip freeze -q --python "$1/venv/bin/python" > "$_c/was" &&
    "$_u" pip list -q --python "$1/venv/bin/python" --format json > "$_c/was.json"; then
    "$_py" -I -c {shlex.quote(_CARRIED)} "$_c" "$1/.baseline.json" {shlex.quote(json.dumps(plan.legacy_baseline if plan else []))} > "$_c/more" || {{
      _status=$?
      rm -rf "$_c"
      [ "$_status" = 65 ] || return 1
      preserve_unreadable "$1" || return 1
      return 0
    }}
    if [ -s "$_c/more" ] && ! uvo _in -r "$_c/more"; then
      _one() {{ if [ -n "$_off" ]; then UV_OFFLINE=1 _in "$@"; else _in "$@"; fi; }}
      # A direct reference goes whole: its URL may hold == too.
      _each() {{
        case "$1" in
          "-e "*) _one -e "${{1#-e }}" ;;
          *" @ "*) _one "$1" ;;
          *==*) _one "$1" || _one "${{1%%==*}}" ;;
          *) _one "$1" ;;
        esac
      }}
      # One by one, from the cache first; the index only within a minute in
      # all, since uv retries each failed fetch and an unreachable index
      # would otherwise hold the start for that long per package.
      _t=$(($(date +%s) + 60))
      while IFS= read -r _p; do
        _off=1; _each "$_p" 2>/dev/null && continue
        _off=
        if [ "$(date +%s)" -lt "$_t" ] && _each "$_p"; then continue; fi
        case "$_p" in "-e "*) _k="$_k $_p" ;; *) _p=${{_p%% @ *}}; _k="$_k ${{_p%%==*}}" ;; esac
      done < "$_c/more"
    fi
  else
    preserve_unreadable "$1" || return 1
  fi
  rm -rf "$_c"
  if [ -n "$_k" ]; then
    echo "Not installed again from the former runtime:$_k" >&2
    {"return 1" if plan else ":"}
  fi
}}
{prior_source_script(stamp)}carry_packages() {{
  if [ -n "$3" ] && [ "$3" != "$1" ] && [ "$3" != "$2" ]; then
    carry "$3" "$2" || return 1
  fi
  carry "$1" "$2"
}}
"""


# The source order and definition of a completed installation are the same
# at join selection and cutover. Only package installs use the older source first.
BROWSER_CARRY = r"""
copy_browsers() {
  # Playwright can finish another build while a large copy is in flight.
  # Catch up once, then leave the source selected if it is still changing.
  local attempt
  for attempt in 1 2; do
    browsers copy "$@" || break
    browsers verify "$@" && return 0
  done
  echo "Could not preserve the installed browser. Check disk space and permissions before retrying." >&2
  return 1
}

browser_target_live() {
  local record owner
  for record in "$L"/computers/*/runtime; do
    [ -e "$record" ] || continue
    owner=; read -r owner < "$record" || [ -n "$owner" ] || return 0
    [ "$owner" != "${1##*/}" ] || return 0
  done
  return 1
}

browsers() {
  local mode=$1 target=$2 source src dst stage live=0 link replace
  shift 2
  [ "$mode" != verify ] && browser_target_live "$target" && live=1
  for source in "$@"; do
    [ -n "$source" ] && [ "$source" != "$target" ] && [ -d "$source/ms-playwright" ] || continue
    # An unreadable glob looks empty. No other candidate can fix the source.
    if [ ! -r "$source/ms-playwright" ] || [ ! -x "$source/ms-playwright" ]; then
      echo "Cannot read $source/ms-playwright. Check permissions before retrying." >&2
      exit 1
    fi
    [ ! -L "$target/ms-playwright" ] || return 1
    link=
    for src in "$source"/ms-playwright/*/; do
      if [ -d "$src" ] && [ ! -x "$src" ]; then
        echo "Cannot inspect $src. Check permissions before retrying." >&2
        exit 1
      fi
      [ -f "${src}INSTALLATION_COMPLETE" ] || continue
      src=${src%/}
      dst="$target/ms-playwright/${src##*/}"
      [ ! -L "$src" ] && [ ! -L "$dst" ] || return 1
      [ ! -f "$dst/INSTALLATION_COMPLETE" ] || continue
      [ "$mode" != verify ] || return 1
      # Adding a missing directory is atomic. Never move an existing
      # launcher on a live sibling or replace an unknown entry.
      replace=0
      if [ -e "$dst" ]; then
        [ -f "$dst/.langalpha-launcher" ] && [ "$live" = 0 ] || return 1
        replace=1
      fi
      [ "$mode" = copy ] || continue
      # Stage only complete installs, never stale launchers, locks or .links.
      # The caller tests browsers, so Bash disables errexit throughout.
      mkdir -p "$target/ms-playwright" || return 1
      stage=$(mktemp -d "$target/.install.browser.XXXXXX") || return 1
      # Completed Playwright builds are immutable. When this switch
      # retires their sole owner, reuse the bytes even on a full disk.
      if [ -z "$link" ]; then
        link=0
        if [ "$live" = 0 ] && [ "$source" = "$o" ] && la_ours "$source" &&
           ! la_held "$L" "${source##*/}" "${D##*/}"; then link=1; fi
      fi
      if [ "$link" = 0 ] || ! cp -al "$src" "$stage/browser" 2>/dev/null; then
        rm -rf "$stage/browser" && cp -a "$src" "$stage/browser" || return 1
      fi
      # A sibling can download into a missing path while cp runs. Never
      # move its files aside. Versions of mv -n disagree on exit status.
      if [ "$replace" = 1 ] && [ ! -L "$dst" ] &&
         [ -f "$dst/.langalpha-launcher" ] && [ ! -f "$dst/INSTALLATION_COMPLETE" ]; then
        mv -T "$dst" "$stage/launcher" || return 1
      fi
      if [ ! -e "$dst" ]; then
        mv -Tn "$stage/browser" "$dst" || [ -e "$dst" ] || return 1
      fi
      [ ! -L "$dst" ] && [ -f "$dst/INSTALLATION_COMPLETE" ] || return 1
      rm -rf "$stage" || return 1
    done
  done
  return 0
}
"""
