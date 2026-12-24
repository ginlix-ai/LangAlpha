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
from harness.core.sandbox.providers._ssh_prepare import request
from harness.core.sandbox.providers._ssh_report import transfer_report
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

release = runtime_release(arch)
source = release.plan(RuntimeChoice("minimal"), system_python=False)
choice = RuntimeChoice("minimal", False, ("documents",))
target = release.plan(choice, system_python=False)
report = transfer_report(release, choice, target, {}, {}, 0)
computer = "a" * 32
req = request(computer, "b" * 32, source.fingerprint, "ACTIVEID", release, target, report, pin="-")
(work / "plan").write_bytes(req.payload.split(b"\n", 1)[1])
(work / "prepare.py").write_bytes(Path("helper/src/prepare.py").read_bytes())
(work / "switch").write_text(b.bootstrap_script(lock_wait_s=20, computer=computer, plan=target))

# A separate pin lets the browser upgrade start from the same Minimal runtime.
choice = RuntimeChoice("minimal", False, ("browsing",))
target = release.plan(choice, system_python=False)
report = transfer_report(release, choice, target, {}, {}, 0)
req = request(computer, "d" * 32, source.fingerprint, "ACTIVEID", release, target, report, pin="-")
(work / "browser.plan").write_bytes(req.payload.split(b"\n", 1)[1])
(work / "finish").write_text(b.finish_launchers(computer, source.fingerprint, "ACTIVEID", "prep-NEWBUILD", target, 20))
(work / "browser").write_text(b.bootstrap_script(lock_wait_s=20, computer=computer, plan=target, join_only=True))
(work / "browser.stamp").write_text(target.fingerprint + "\n")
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

    # Exercise the embedded program on both architectures, offline.
    computer=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
    dir=.langalpha/computers/$computer
    mkdir "$dir"
    first=$(current)
    echo "$first" > "$dir/runtime"
    sed "s/ACTIVEID/$first/g" /test/plan > plan
    sibling=cccccccccccccccccccccccccccccccc
    other=.langalpha/computers/$sibling
    mkdir "$other"
    echo "$first" > "$other/runtime"
    sed "s/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/$sibling/" plan > other.plan
    prepare() { ".langalpha/runtime/$first/venv/bin/python" -ISB /test/prepare.py "$1" "$first" < "$2"; }
    mv ".langalpha/runtime/$first/bin/uvx" original-uvx
    echo broken > ".langalpha/runtime/$first/bin/uvx"
    abandoned=.langalpha/runtime/prep-Killed01
    mkdir "$abandoned"
    touch "$abandoned/.preparing"
    prepare "$computer" plan > first.reply &
    worker=$!
    prepare "$sibling" other.plan > second.reply
    wait "$worker"
    test ! -e "$abandoned"
    prepared=$(cat "$dir/runtime.full")
    test ! -e ".langalpha/runtime/$prepared/.preparing"
    test "$prepared" = "$(cat "$other/runtime.full")"
    test "$first" = "$(cat "$other/runtime")"
    grep -q " $prepared$" first.reply
    grep -q "^$sibling .* $prepared$" second.reply
    prepare "$computer" plan > retry.reply
    cmp first.reply retry.reply
    cmp original-uvx ".langalpha/runtime/$prepared/bin/uvx"
    mv original-uvx ".langalpha/runtime/$first/bin/uvx"
    # A delayed request must fail even if its candidate still exists.
    sed -i "s/$first/obsolete/g" plan
    if prepare "$computer" plan 2>/dev/null; then exit 1; fi
    test "$prepared" = "$(cat "$dir/runtime.full")"
    test "$first" = "$(cat "$dir/runtime")"
    bash /test/switch
    test "$prepared" = "$(cat "$dir/runtime")"
    ".langalpha/runtime/$prepared/venv/bin/python" -I -c "import docx, pptx, mcp"

    # A disconnected v2 prepare leaves a reusable Python stage. Neither
    # an ordinary join nor a failed launcher setup can activate it.
    echo "$first" > "$dir/runtime"
    sed "s/ACTIVEID/$first/g" /test/browser.plan > browser.plan
    prepare "$computer" browser.plan > browser.reply
    candidate=$(cat "$dir/runtime.full")
    stage=.langalpha/runtime/$candidate
    test ! -d "$stage/ms-playwright"
    sed "s/ACTIVEID/$first/g;s/prep-NEWBUILD/$candidate/g" /test/finish > finish
    if bash /test/browser; then exit 1; else test "$?" = 76; fi
    if PLAYWRIGHT_NODEJS_PATH=/missing/node bash finish; then exit 1; fi
    test "$first" = "$(cat "$dir/runtime")"
    prepare "$computer" browser.plan > replay.reply
    cmp browser.reply replay.reply
    mkdir playwright
    echo "raise RuntimeError()" > playwright/__init__.py
    bash finish
    cmp /test/browser.stamp "$stage/.bootstrap"
    test "$first" = "$(cat "$dir/runtime")"
    test "$(find "$stage/ms-playwright" -name .langalpha-launcher | wc -l)" = 2
    # A sibling probed before this stage finished and reaches the lock now.
    rm "$other/runtime.full"
    sed "s/dddddddddddddddddddddddddddddddd/$sibling/" browser.plan > sibling.plan
    prepare "$sibling" sibling.plan > sibling.reply
    test "$candidate" = "$(cat "$other/runtime.full")"
    test "$first" = "$(cat "$other/runtime")"
    bash /test/browser
    test "$candidate" = "$(cat "$dir/runtime")"
  '
