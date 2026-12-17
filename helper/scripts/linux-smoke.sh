#!/bin/bash
# Run from the checkout root with the backend venv after building a release.
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
chmod 755 "$work"
PYTHONPATH=.:src SSH_RELEASE_DIR=dist/linux .venv/bin/python - "$work" <<'PY'
import platform
import sys
from pathlib import Path

from harness.core.sandbox.providers import _ssh_bootstrap as b
from src.config.ssh_release import RuntimeChoice, helper_release, runtime_release

work = Path(sys.argv[1])
arch = platform.machine()
(work / "helper").write_text(helper_release(arch).path.name)
for profile in ("minimal", "full"):
    plan = runtime_release(arch).plan(RuntimeChoice(profile), system_python=False)
    (work / profile).write_text(b.bootstrap_script(
        lock_wait_s=20, computer="test", plan=plan,
    ))
    (work / profile).with_suffix(".files").write_text("".join(f"{a.path.name}\n" for a in plan.archives))
PY
docker run --rm --network none --cap-drop ALL --user nobody \
  -v "$PWD/dist/linux:/pkg:ro" -v "$work:/test:ro" ubuntu:22.04 bash -ec '
    export HOME=$(mktemp -d)
    cd "$HOME"
    tar -xzf "/pkg/$(cat /test/helper)"
    ./langalpha-helper --version
    ./langalpha-sftp-server -Q requests >/dev/null
    mkdir -p .langalpha/computers/test .langalpha/downloads
    stage() { while read -r file; do ln -sf "/pkg/$file" .langalpha/downloads/; done < "/test/$1.files"; }
    current() { cat .langalpha/computers/test/runtime; }
    python_here() { ".langalpha/runtime/$(current)/venv/bin/python" -I -c "$1"; }
    stage minimal
    bash /test/minimal
    python_here "import mcp, importlib.util; assert not importlib.util.find_spec(\"pandas\")"
    first=$(current)
    bash /test/minimal
    test "$first" = "$(current)"
    if bash /test/full; then exit 1; fi
    test "$first" = "$(current)"
    stage full
    # A damaged managed interpreter and its venv stamp must not block repair.
    rm "$(readlink -f ".langalpha/runtime/$first/venv/bin/python")"
    bash /test/minimal
    python_here "import mcp"
    first=$(current)
    # Simulate a user addition absent from the cache and offline release.
    extra=".langalpha/runtime/$first/venv/lib/python3.12/site-packages/unavailable_local-1.dist-info"
    mkdir "$extra"
    printf "Metadata-Version: 2.1\nName: unavailable-local\nVersion: 1\n" > "$extra/METADATA"
    # The last upgrade stopped before copying packages from first.
    mkdir .langalpha/runtime/Continue
    echo "from=$HOME/.langalpha/runtime/$first" > .langalpha/runtime/Continue/.bootstrap.layers
    echo Continue > .langalpha/computers/test/runtime
    if UV_DEFAULT_INDEX=file:///missing-index UV_HTTP_RETRIES=0 bash /test/full; then exit 1; fi
    test Continue = "$(current)"
    test -f "$extra/METADATA"
    rm -r "$extra"
    # The managed Python still starts, but httpx needs the missing module.
    rm "$(".langalpha/runtime/$first/venv/bin/python" -I -c "import ssl; print(ssl.__file__)")"
    # An executable but unreadable immediate source must not block the retry.
    mkdir -p .langalpha/runtime/Continue/venv/bin
    cp /bin/false .langalpha/runtime/Continue/venv/bin/python
    # Playwright cannot start its driver. Python stays usable, and the
    # following start repairs just the launcher in the same venv.
    PLAYWRIGHT_NODEJS_PATH=/missing/node bash /test/full
    set -- .langalpha/runtime/Continue.unreadable.????????
    test "$#" = 1
    test -x "$1/venv/bin/python"
    full=$(current)
    python_here "import pandas, mcp"
    test ! -e ".langalpha/runtime/$full/.bootstrap"
    bash /test/full
    test "$full" = "$(current)"
    test -f ".langalpha/runtime/$full/.bootstrap"
    python_here "import pandas, mcp, numpy, playwright; assert pandas.Series([2,3]).sum() == 5"
    bash /test/minimal
    python_here "import mcp, importlib.util; assert not importlib.util.find_spec(\"pandas\")"
  '
