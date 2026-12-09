# langalpha-helper

`langalpha-helper`, a Rust binary that lets a machine with no SSH server be an SSH computer: it holds the machine's tunnel to the gateway and answers the backend's SSH logins itself, so the backend sees an ordinary tunneled SSH computer. The Mac desktop app bundles it as a login item for **Remote control** (Preview). `run --dir <folder>` pairs whenever the app leaves a `pairing` file in the folder and reports through a `state` file, so the two never talk directly. `cargo test` holds it to the SSH provider's runtime contract; `scripts/build-macos.sh` builds the universal Mac binary.

_`scripts/` here is `helper/scripts/`._
