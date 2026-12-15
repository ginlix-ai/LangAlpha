#!/bin/sh
# Use a stable glibc floor regardless of the CI runner. Keep the package's
# notices alongside the redistributable executable.
set -eu
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
docker run --rm debian:bookworm-slim sh -ec '
  apt-get update -qq >&2
  apt-get install -yqq --no-install-recommends openssh-sftp-server >&2
  tar -chf - -C /usr/lib/openssh sftp-server -C /usr/share/doc/openssh-sftp-server copyright
' > "$out/openssh.tar"
mkdir -p "$1"
tar -xf "$out/openssh.tar" -C "$1"
"$1/sftp-server" -Q requests >/dev/null
