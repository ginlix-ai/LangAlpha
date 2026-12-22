#!/bin/bash
# Exercise the exact kit intended for distribution in a disposable guest.
set -euo pipefail
kit=${1:?pass a kit archive}
sha=${2:?pass the trusted SHA256}
guest=$(docker run -d --platform "linux/${3:-amd64}" ubuntu:22.04 sleep infinity)
trap 'docker rm -f "$guest" >/dev/null' EXIT
docker exec "$guest" bash -ec '
    apt-get update -qq
    apt-get install -y --no-install-recommends sudo
    useradd -m tester
    echo "tester ALL=(ALL) NOPASSWD: ALL" >/etc/sudoers.d/tester
    rm -rf /var/lib/apt/lists/*
'
docker network disconnect bridge "$guest"
docker cp "$(dirname "$0")/../debian/install-kit" "$guest:/install"
docker cp "$kit" "$guest:/kit"
docker exec "$guest" chmod 644 /kit /install
docker exec "$guest" bash -ec '
    test -z "$(tail -n+2 /proc/net/route)"
    if sudo -Hu tester bash /install /kit "$(printf "%064d" 0)"; then exit 1; fi
    test ! -e /usr/bin/langalpha-helper
'
printf 'y\n' | docker exec -i "$guest" sudo -Hu tester bash /install /kit "$sha"
docker exec "$guest" sudo -Hu tester bash /install /kit "$sha"
docker exec "$guest" sudo -Hu tester langalpha-helper inventory | python3 -c '
import json, sys
programs = json.load(sys.stdin)["programs"]
ready = {p["name"] for p in programs if p["status"] == "ready"}
missing = {"curl", "tar", "unzip", "git", "make", "Xvfb", "ffmpeg", "pdftotext"} - ready
if missing:
    sys.exit(f"Missing programs: {missing}")
print("All eight programs ready")
'
docker exec "$guest" sudo -Hu tester bash -ec '
    browser=(~/.cache/ms-playwright/chromium-*/chrome-*/chrome)
    "${browser[0]}" --version
    # A completion marker and an executable bit do not prove it can start.
    cp -f /bin/false "${browser[0]}"
    if bash /install /kit "$1" >"$HOME/replay.log" 2>&1; then exit 1; fi
    grep -q "Move it aside" "$HOME/replay.log"
    [[ $(sha256sum < /bin/false) = $(sha256sum < "${browser[0]}") ]]
' bash "$sha"
# Simulate an upgrade interrupted between unpack and configuration.
docker exec -i "$guest" bash -se -- "$sha" <<'CHECK'
mkdir -p /tmp/newer/DEBIAN
cat >/tmp/newer/DEBIAN/control <<CONTROL
Package: langalpha-helper
Version: $(dpkg-query -W -f='${Version}' langalpha-helper).1
Architecture: $(dpkg --print-architecture)
Maintainer: Kit test <kit@example.invalid>
Description: Newer helper fixture
CONTROL
dpkg-deb -b /tmp/newer /tmp/newer.deb
dpkg --unpack /tmp/newer.deb
if sudo -Hu tester bash /install /kit "$1" >/tmp/replay.log 2>&1; then exit 1; fi
grep -q 'A newer helper is installed' /tmp/replay.log
test "$(dpkg-query -W -f='${db:Status-Status}' langalpha-helper)" = unpacked
CHECK
