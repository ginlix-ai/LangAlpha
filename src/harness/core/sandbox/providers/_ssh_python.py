"""The uv-managed Python that every runtime on a login shares.

``uv python install`` accepts a Python that is there without running it, and
refuses one whose build settings it cannot read, each time it is asked. So the
interpreter itself is asked, the one at uv's link ``cpython-3.12-<platform>``
that venvs are made on, and only one that fails is replaced: not for uv failing
on files of its own, nor for a venv its owner broke.
"""

from __future__ import annotations

import shlex

# Printed when this login may not put a new copy in the folder or in a damaged
# one's place, and when the new one does not run either.
LOCKED_MARK = "__locked python"
BLOCKED_MARK = "__blocked python"


def _says(name: str, check: str) -> str:
    """Defines *name* PYTHON, whether that interpreter runs *check*. It has to
    print so: a shell runs an empty file as a command that succeeds."""
    return f"""{name}() {{ [ "$("$1" -IBc {shlex.quote(check + "; print('yes')")} 2>/dev/null)" = yes ]; }}
"""


# ``python_runs`` is what a computer needs. ``python_sound`` is what pip, uv and
# a new venv need besides, so it is worth a repair and never a failed start.
# ``shared_python RUNTIME`` is the interpreter behind its venv.
PYTHON_SH = f"""{_says("python_runs", "import ssl, venv")}{_says("python_sound", "import ssl, sysconfig, venv; sysconfig.get_config_vars()")}shared_python() {{
  case "$(readlink "$1/venv/bin/python" 2>/dev/null)" in
    /*) readlink "$1/venv/bin/python" ;;
    *) echo "$1/venv/bin/python" ;;
  esac
}}
"""

# Touched, under the login's folder, when a Python that runs but is not sound
# could not be replaced: a day goes by before a start tries again.
UNSOUND_MARK = "cache/.python-unsound"


def settled_probe(state: str) -> str:
    """Defines ``healthy RUNTIME``: nothing about its Python to see to today."""
    return f"""healthy() {{
  _p=$(shared_python "$1")
  python_sound "$_p" || {{ [ -n "$(find "{state}/{UNSOUND_MARK}" -mmin -1440 2>/dev/null)" ] && python_runs "$_p"; }}
}}
"""


# uv writes the folder it installed into in this one text file.
_REPOINT = """import sys, sysconfig
sysconfig.get_config_vars()
path = sys.modules[sysconfig._get_sysconfigdata_name()].__file__
with open(path, encoding="utf-8") as f: text = f.read()
with open(path, "w", encoding="utf-8") as f: f.write(text.replace(sys.argv[1], sys.argv[2]))"""


def ensure_python_script(version: str, archives: str) -> str:
    """Defines ``ensure_python UV [ANEW]``, which leaves a checked Python
    *version* in ``$UV_PYTHON_INSTALL_DIR``, a new copy when *ANEW* is given,
    since the check meets only some damage. Run under the install lock.

    A new copy is built and checked beside a damaged one, then renamed into
    place: ``uv python install --reinstall`` deletes the old one first, and
    other computers may be running on it. *archives* keeps the download until a
    copy passes, so a machine where none does fetches it once.
    """
    return f"""have_python() {{
  # Offline, uv only links a Python that is there. --no-bin: by default it also
  # links python3.X into ~/.local/bin, on the owner's PATH, shadowing theirs.
  UV_OFFLINE=1 "$1" python install --no-bin {version} >/dev/null 2>&1 || :
  for _x in "$UV_PYTHON_INSTALL_DIR"/cpython-{version}-*; do
    if python_sound "$_x/bin/python3"; then return 0; fi
  done
  return 1
}}
# 2 when uv built none, which says why itself, and 3 when its copy does not run.
fresh_python() {{
  _w=$(mktemp -d "$UV_PYTHON_INSTALL_DIR/.fresh.XXXXXX") || return 1
  UV_PYTHON_INSTALL_DIR="$_w" UV_PYTHON_CACHE_DIR="{archives}" "$1" python install --no-bin {version} || return 2
  for _new in "$_w"/cpython-{version}.*; do :; done
  _to="$UV_PYTHON_INSTALL_DIR/${{_new##*/}}"
  python_sound "$_new/bin/python3" || return 3
  "$_new/bin/python3" -IBc '{_REPOINT}' "$_new" "$_to" || return 1
  mkdir "$_w/old" || return 1
  if [ -e "$_to" ] || [ -L "$_to" ]; then mv "$_to" "$_w/old/" || return 1; fi
  mv "$_new" "$_to" || {{ restore_python; return 1; }}
  _x=${{_new##*/cpython-{version}.}}
  ln -sfn "$_to" "$UV_PYTHON_INSTALL_DIR/cpython-{version}-${{_x#*-}}" && have_python "$1"
}}
# One an install was moving aside when it stopped, since others still use it.
restore_python() {{
  for _x in "$UV_PYTHON_INSTALL_DIR"/.fresh.*/old/cpython-*; do
    if [ -e "$_x" ] && [ ! -e "$UV_PYTHON_INSTALL_DIR/${{_x##*/}}" ]; then mv "$_x" "$UV_PYTHON_INSTALL_DIR/"; fi
  done
}}
# What a killed install left, but not the one copy of a Python it had moved aside.
clear_fresh() {{
  for _w in "$UV_PYTHON_INSTALL_DIR"/.fresh.*; do
    for _x in "$_w"/old/cpython-*; do
      if [ -e "$_x" ] && [ ! -e "$UV_PYTHON_INSTALL_DIR/${{_x##*/}}" ]; then continue 2; fi
    done
    rm -rf "$_w"
  done
}}
ensure_python() {{
  restore_python
  clear_fresh
  if [ -z "${{2:-}}" ] && have_python "$1"; then return 0; fi
  _had=
  for _x in "$UV_PYTHON_INSTALL_DIR"/cpython-{version}.*; do if [ -e "$_x" ]; then _had=1; fi; done
  if [ -n "$_had" ]; then echo "Installing the shared Python {version} again."; fi
  mkdir -p "$UV_PYTHON_INSTALL_DIR"
  # uv never fetches a damaged archive again.
  if [ -n "${{2:-}}" ]; then rm -rf "{archives}"; fi
  for _x in "{archives}"/*; do
    if [ -f "$_x" ] && ! gzip -t "$_x" 2>/dev/null; then rm -f "$_x"; fi
  done
  _failed=0
  fresh_python "$1" || _failed=$?
  clear_fresh
  if [ "$_failed" = 0 ]; then rm -rf "{archives}"; return 0; fi
  _locked=$_had
  if [ ! -w "$UV_PYTHON_INSTALL_DIR" ]; then _locked=1; fi
  case "$_failed$_locked" in 11) echo "{LOCKED_MARK}" ;; 3*) echo "{BLOCKED_MARK}" ;; esac
  return 1
}}
"""
