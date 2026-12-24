# langalpha-helper

`langalpha-helper`, a Rust binary that lets a machine with no SSH server be an SSH computer: it holds the machine's tunnel to the gateway and answers the backend's SSH logins itself, so the backend sees an ordinary tunneled SSH computer. The Mac desktop app bundles it as a login item for **Remote control** (Preview). `run --dir <folder>` pairs whenever the app leaves a `pairing` file in the folder and reports through a `state` file, so the two never talk directly. Beside the tunnel it keeps a control channel to the gateway (`langalpha-control`: who it is, why it goes away, diagnostics on request), and when the tunnel itself keeps failing it reports why to the API, signed with the tunnel's key; both are fixed by example in `helper/contract/`. On the machine, `doctor --dir` checks the way to the deployment and `status --dir` reads `state`. `cargo test` holds it to the SSH provider's runtime contract; `scripts/build-macos.sh` builds the universal Mac binary.

_`scripts/` here is `helper/scripts/`._

The [Debian package](debian/README.md) wraps the same binary. Keep the Linux command in `src/server/services/ssh_pairing/linux_helper.py` and the package parser in `debian/cli` compatible. Both installers take the same per-deployment lock. Package scripts run as root and must leave user services, pairing and home directories to the user.

See [the distribution and computer management roadmap](roadmap.md) for the proposed package channels, ownership boundaries and rollout checks. Current install instructions live in [Linux and WSL](linux.md).
