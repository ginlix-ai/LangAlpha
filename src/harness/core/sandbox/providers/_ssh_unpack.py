"""Expand verified Linux runtime artifacts under the install lock."""

import shlex

from src.config.ssh_release import RuntimeBundle

from ._ssh_python import BLOCKED_MARK, LOCKED_MARK


def unpack_bundle(digest: str, plan: RuntimeBundle | None) -> str:
    """What the archives bring, uv's settings to install from them alone, and
    ``$bundled``, the Python they brought."""
    if not digest:
        return ""
    archives = [a.digest for a in plan.archives] if plan else [digest]
    parts = ["phase bundle", 'mkdir -p "$w/wheels"']
    reuse = plan is not None and plan.reuse
    for key in archives:
        wheels = plan.wheels.get(key) if plan else None
        extract = f"""archive="$L/downloads/{key}.tar.gz"
verify "$archive" {key}
tar -xzf "$archive" -C "$w"
"""
        if wheels:
            listing = "\n".join(
                f"{a.digest} {a.identity[1] if reuse and a.identity else '-'} {name}"
                for name, a in wheels.items()
            )
            members = " ".join(shlex.quote(f"wheels/{name}") for name in wheels)
            extract = f"""if verify "$L/downloads/{key}.tar.gz" {key} 2>/dev/null; then
  tar -xzf "$L/downloads/{key}.tar.gz" -C "$w" {members}
else
  while read -r hash rebuilt file; do
    if [ "$rebuilt" != - ] && verify "$L/downloads/$rebuilt.whl" "$rebuilt" 2>/dev/null; then
      hash=$rebuilt
    fi
    cp "$L/downloads/$hash.whl" "$w/wheels/$file"
    verify "$w/wheels/$file" "$hash"
  done <<'WHEELS'
{listing}
WHEELS
fi"""
        parts.append(extract)
    if not plan or not plan.system_python:
        # As ``fresh_python`` does: checked first, and the one it replaces kept
        # where ``restore_python`` puts it back should this be killed.
        parts.append(f"""mkdir -p "$UV_PYTHON_INSTALL_DIR"
clear_fresh
for py in "$w"/python/cpython-*; do
  [ -x "$py/bin/python3" ] || exit 1
  dest="$UV_PYTHON_INSTALL_DIR/${{py##*/}}"
  if [ -n "$fix" ] || ! python_sound "$dest/bin/python3"; then
    python_sound "$py/bin/python3" || {{ echo "{BLOCKED_MARK}"; exit 1; }}
    old=$(mktemp -d "$UV_PYTHON_INSTALL_DIR/.fresh.XXXXXX")/old && mkdir "$old" || {{ echo "{LOCKED_MARK}"; exit 1; }}
    if [ -e "$dest" ] || [ -L "$dest" ]; then mv "$dest" "$old/"; fi
    mv -T "$py" "$dest" || {{ restore_python; exit 1; }}
  fi
  bundled="$dest/bin/python3"
done
clear_fresh""")
    # uv keeps a local wheel in its cache by the wheel's path, which is new
    # each time, so the shared cache would gain a whole copy per install that
    # no prune removes. A cache here goes with the folder, and its files stay
    # in the venv as hard links.
    parts.append('export UV_NO_INDEX=1 UV_FIND_LINKS="$w/wheels" UV_OFFLINE=1 UV_CACHE_DIR="$w/cache"')
    if plan and plan.reuse:
        parts.append("export UV_LINK_MODE=copy")
    return "\n".join(parts)


def done_with_bundle(digest: str, uv_cache: str) -> str:
    """Back to the shared cache and the index. The bundle's room is given
    back first, since the owner's own packages may need it."""
    if not digest:
        return ""
    return f"""unset UV_NO_INDEX UV_FIND_LINKS UV_OFFLINE
export UV_CACHE_DIR="{uv_cache}"
rm -rf "$w/wheels" "$w"/cache"""
