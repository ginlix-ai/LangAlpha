#!/usr/bin/env bash
# Installs the toolchain rust-toolchain.toml names, in CI. The Intel Mac runners
# lose their connection to static.rust-lang.org for longer than rustup's own
# retries last, so a failed install waits and goes again.
set -euo pipefail
cd "$(dirname "$0")/.."

for wait in 15 30 60; do
  rustup toolchain install && exit 0
  echo "rustup could not install the toolchain; trying again in ${wait}s" >&2
  sleep "$wait"
done
rustup toolchain install
