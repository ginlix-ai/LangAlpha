"""Expand verified Linux runtime artifacts under the install lock."""

from src.config.ssh_release import RuntimeBundle


def unpack_bundle(digest: str, plan: RuntimeBundle | None) -> str:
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
            extract = f"""if verify "$L/downloads/{key}.tar.gz" {key} 2>/dev/null; then
  tar -xzf "$L/downloads/{key}.tar.gz" -C "$w"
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
        parts.append("""mkdir -p "$UV_PYTHON_INSTALL_DIR"
for py in "$w"/python/cpython-*; do
  [ -x "$py/bin/python3" ] || exit 1
  dest="$UV_PYTHON_INSTALL_DIR/${py##*/}"
  if ! "$dest/bin/python3" -I -c 'import ssl, venv' 2>/dev/null; then
    # Keep the old tree until the verified replacement is in place.
    if [ -e "$dest" ] || [ -L "$dest" ]; then mv -T "$dest" "$w/broken-python"; fi
    mv -T "$py" "$dest" || { mv -T "$w/broken-python" "$dest"; exit 1; }
  fi
done""")
    parts.append('export UV_NO_INDEX=1 UV_FIND_LINKS="$w/wheels" UV_OFFLINE=1')
    if plan and plan.reuse:
        parts.append("export UV_LINK_MODE=copy")
    return "\n".join(parts)
