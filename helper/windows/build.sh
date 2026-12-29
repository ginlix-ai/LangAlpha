#!/bin/sh
# Builds the environment for this machine's processor and adds it to the
# release in OUT, as linux-<arch>.json's `windows`. Needs Docker and Python.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?usage: build.sh OUT}
tmp=$(mktemp -d)
container=
trap '[ -z "$container" ] || docker rm -f "$container" >/dev/null
  [ ! -s "$tmp/image" ] || docker rmi "$(cat "$tmp/image")" >/dev/null
  rm -rf "$tmp"' EXIT
docker build -q --iidfile "$tmp/image" "$here" >/dev/null
container=$(docker create "$(cat "$tmp/image")")
docker export "$container" -o "$tmp/image.tar"
python3 "$here/pack.py" "$tmp/image.tar" "$out/linux-$(uname -m).json"
