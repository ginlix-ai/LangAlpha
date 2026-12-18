#!/bin/bash
# Exercise real maintainer scripts only inside a disposable target system.
set -euo pipefail
deb=$(realpath "${1:?supply the native deb}")
docker run --rm -i -v "$deb:/tmp/helper.deb:ro" "${2:-ubuntu:22.04}" bash -seu <<'CONTAINER'
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install --no-install-recommends -yqq /tmp/helper.deb python3 xvfb
langalpha-helper --version
id=$(cat /var/lib/langalpha-helper/installation)
test -n "$id"
mkdir -p /tmp/.X11-unix
chmod 1777 /tmp/.X11-unix
runuser -u nobody -- langalpha-helper inventory > /tmp/inventory
python3 - <<'PY'
import json
with open("/tmp/inventory") as file:
    report = json.load(file)
programs = {p["name"]: p for p in report["programs"]}
for name in ("curl", "tar", "Xvfb"):
    tool = programs[name]
    assert tool["status"] == "ready" and tool["package"] and tool["version"], tool
PY
# Simulate WSLg for an unprivileged process. An existing but unwritable
# directory must allow an abstract-only display, with no socket left behind.
chmod 1555 /tmp/.X11-unix
runuser -u nobody -- langalpha-helper inventory > /tmp/restricted
cmp /tmp/inventory /tmp/restricted
test -z "$(ls -A /tmp/.X11-unix)"
apt-get install --reinstall -yqq /tmp/helper.deb
test "$id" = "$(cat /var/lib/langalpha-helper/installation)"
# An idle process still owns its login. Exercise dpkg's abort-remove
# path entirely inside this container with a fresh, unpaired folder.
export LANGALPHA_PACKAGE_ID=/tmp/package-id
cp /var/lib/langalpha-helper/installation "$LANGALPHA_PACKAGE_ID"
langalpha-helper run --dir /tmp/unpaired &
pid=$!
for _ in {1..50}; do
    if [[ -s /tmp/unpaired/state ]]; then break; fi
    sleep 0.1
done
test -s /tmp/unpaired/state
if dpkg --remove langalpha-helper >/tmp/removal 2>&1; then
    echo 'Removed a running helper' >&2
    exit 1
fi
grep -F "Stop each user's packaged helper" /tmp/removal
test "$id" = "$(cat /var/lib/langalpha-helper/installation)"
kill -TERM "$pid"
wait "$pid" || :
# Simulate a service starting while the installation file is withdrawn.
/var/lib/dpkg/info/langalpha-helper.prerm remove
if timeout 3 langalpha-helper run --dir /tmp/unpaired; then
    exit 1
else
    test "$?" = 1
fi
/var/lib/dpkg/info/langalpha-helper.postinst abort-remove
test "$id" = "$(cat /var/lib/langalpha-helper/installation)"
apt-get purge -yqq langalpha-helper
test ! -e /var/lib/langalpha-helper/installation
apt-get install -yqq /tmp/helper.deb
test "$id" != "$(cat /var/lib/langalpha-helper/installation)"
# An enabled unit left behind after removal must neither start a new
# pairing nor trigger Restart=always, even on systemd 249.
unit=/usr/lib/systemd/user/langalpha-helper@.service
grep -Fx 'SuccessExitStatus=78' "$unit"
grep -Fx 'RestartPreventExitStatus=78' "$unit"
for reason in stale missing; do
    if [[ $reason = missing ]]; then rm "$LANGALPHA_PACKAGE_ID"; fi
    if timeout 3 langalpha-helper run --dir /tmp/stale > /tmp/stale.log 2>&1; then
        exit 1
    else
        test "$?" = 78
    fi
    grep -F 'different package installation' /tmp/stale.log
    test ! -e /tmp/stale
done
CONTAINER
