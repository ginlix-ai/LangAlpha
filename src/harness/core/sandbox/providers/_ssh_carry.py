"""Carry user packages before publishing a replacement venv."""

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
# A cut-short install may itself owe packages from an earlier runtime.
# Take them before the immediate source, while its record protects both.
carry_all() {{
  _pending=$(sed -n 's/^from=//p' "$1/{stamp}.layers" 2>/dev/null) || _pending=
  if [ -n "$_pending" ] && [ "$_pending" != "$1" ] && [ "$_pending" != "$2" ]; then
    carry "$_pending" "$2" || return 1
  fi
  carry "$1" "$2"
}}
"""
