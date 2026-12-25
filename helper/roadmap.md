# Distributing the helper and managing computers

**December 2026.** Ship the existing Rust helper through a signed
APT repository first. Keep pairing separate from installation. Then let the
same helper maintain a computer's environment, starting with a read-only
inventory. A user should be able to update the helper without reinstalling
Python, losing a workspace or pairing again.

For the installer that works today, see [Linux and WSL](linux.md). The
[Helper workflow](../.github/workflows/helper.yml) produces build artifacts.
Publishing a package repository is a separate step from deploying the
verified Linux runtime bundles.

## Who owns what

| Owner | Responsibility |
| --- | --- |
| Package manager, desktop app, the paired server (for the standalone installer) or image builder | Install, update and roll back the helper executable. Exactly one of these owns each installation. |
| VM or sandbox provider | Create, start, pause, resume and destroy the machine. Provide a recovery path even when the helper cannot start. |
| Backend | Authorize the user, choose versions and workspace access, persist requested changes and report progress in Computer Settings. |
| Helper | Inspect local state, stage verified files, apply approved changes, check the result and report the revision actually running. |
| Machine owner | Control system privileges, repositories and unmanaged files. |

A stopped VM cannot answer a request to start itself. Keep provider lifecycle
calls separate even after the helper can run every in-machine operation.

## 1. Install the helper once, connect as the user

The [public APT feed](https://packages.langalpha.ai/) distributes the [helper](debian/README.md) for Debian, Ubuntu and Ubuntu
on WSL, on amd64 and arm64. After adding the signed source,
the machine owner runs these commands.

```sh
sudo apt install langalpha-helper
langalpha-helper connect
langalpha-helper doctor
```

Only the first command needs administrative rights. The package adds a
wrapper around the [Rust CLI](src/main.rs). It discovers deployments and
checks a pairing code from the signed-in Settings page after the user
confirms the server and local account. It accepts a private pairing link
or reads the URL from the existing Linux command as data. The package also offers `adopt` for a
running standalone helper and `disconnect` for stopping one locally.
Revocation still requires removing the computer in LangAlpha.

A future browser approval flow could simplify
pairing on headless computers. Preserve self-hosted deployments and keep
credentials out of shell history, package scripts and image layers.

### Release and migration rules

- Give the helper its own release version and immutable build identity.
  Build packages from the tested binaries. Publish checksums and provenance,
  sign repository metadata, scope trust to the repository with `Signed-By`,
  and test key rotation and rollback before public distribution. Keep the
  previous signed version available. A backend update must never overwrite
  a package-managed executable. Record the running helper version and
  negotiated capabilities separately from the runtime recipe. A new
  Python catalog should not force a helper upgrade.
- Keep the package small. Ship the helper, SFTP support and license notices.
  Serve Python, wheels, browsers, skills and MCP assets separately. Track
  security updates for bundled OpenSSH or use a tested system dependency.
  The [SFTP lookup](src/server.rs) expects a sibling binary and
  `LANGALPHA_BUNDLED_SFTP=1` for the bundled option.
- Preserve the existing per-user, per-gateway state under
  `~/.langalpha/helpers/tunnel-<id>/state`. Offer an explicit handoff from
  [the standalone service](../src/server/services/ssh_pairing/scripts/linux_helper.sh).
  Stop the old instance, start the packaged one against the same state,
  verify the original computer reconnects, then retire the old unit. Restore
  it on failure. Never run two services for the same pairing.
- Use a user service that restarts after a successful update exit, for
  example a dedicated systemd unit with `Restart=always` and restart limits.
  Explicitly stop and disable it on disconnect or removal. Test removal
  while the user is logged out. The standalone script explicitly restarts
  after changing its symlink. Copying its `Restart=on-failure` alone would
  leave the packaged service down after a clean update exit.
- Keep the standalone installer for users without sudo. Next, evaluate
  a Homebrew tap for standalone Macs and signed RPM packages for DNF.
  Avoid competing with the desktop login item. Consider Arch packaging
  once the upgrade and support process is repeatable.

### Before publishing

On real systemd hosts and WSL, install, pair, reconnect
after logout, upgrade between different binary versions during an active
command and file transfer, downgrade, disconnect and remove. Verify the
computer ID, workspace files, permissions and service count after each step.
The [update watcher](src/update.rs) waits for commands, forwards, pairing
and inventory checks to finish. It also waits for five seconds without an
SFTP request. A stalled transfer may outlast this grace period. After one
hour the helper restarts regardless of activity. Verify the transferred
file after any interruption.

## 2. Inventory and repair dependencies

Settings shows **System dependencies** beside **Python environment**
on a running Linux helper, even without a Python release catalog. It shows the detected path,
package and version where known, what uses each tool and the result of a
startup check. See the [read-only contract](contract/README.md#linux-system-inventory). For example, an installed Xvfb
can still fail to open a display on WSL. Keep headless browsing available.
Separate required dependencies from optional browser, media, development
and document tools.

The inventory is read-only. Users select missing tools, review the APT
command, run it themselves and recheck the result. On personal machines,
default to a copyable command. Require explicit approval for a specific
privileged change. Never silently change repositories, upgrade the whole
system or give the remote helper unrestricted sudo. Prefer image changes
for system libraries on managed machines. Keep Python package groups and
their existing check and repair path independent of OS packages. Check
browser dependencies separately from the optional browser download. Test
that the browser launches before reporting it ready.

## 3. Let the backend request work directly

The helper opens an outbound tunnel, serves SSH and exchanges
diagnostics, settings and a read-only Linux inventory through [langalpha-control](contract/README.md).
Helper 0.3.0 adds the first direct job, `inventory_v1`. Apply migration 178
and update all gateways first. Publish and verify helper 0.3.0 in APT
before switching the API workers and enabling the new pairing UI.

Coordinate the package and API releases closely. For new pairings and
reconnects, the 0.2.0 CLI rejects the new response and 0.3.0 requires a
code that the older API omits. [Upgrade the package](debian/README.md)
before pairing against the new API. Existing tunnels keep working.
Until a Linux helper advertises inventory support, the API uses the
existing SSH subsystem.

The control channel still runs over SSH. It has a 64 KiB line limit and
older peers ignore unknown message types. Keep artifacts off this channel.
A future outbound API transport can use the same operations without
requiring the backend to open an SSH session for each change.

Negotiate supported operations and schema versions in both directions.
A missing capability means the existing backend path stays in charge.
Test old and new helpers against old and new gateways and backends. Add
examples to the control contract before enabling each operation. Keep
direct SSH available for machines without a helper.

### Package preparation on Linux

The [first write operation](contract/README.md#linux-package-preparation)
builds a separate Python environment for analysis, documents, images or
markets on a running Linux helper. The backend sends the plan over the
authenticated SSH session. A matching release and active environment are
required. Full environments and ordinary SSH hosts keep the bootstrap
path. APT changes still require a person to run the reviewed command.

Helper 0.5 can also prepare Python dependencies for Browsing. The
backend finishes the Playwright launchers before marking the candidate
ready. No browser download occurs during preparation.

Deploy the browser preservation fix to every worker that can start a
computer before enabling v2. Drain older workers first. An old worker
can activate a finished candidate without carrying the installed browser.

Keep `sandbox.ssh.helper_prepare_browsing` off until the signed helper
passes an upgrade and rollback on a test machine. Enable it on a canary
deployment first. Older helpers refuse v2 and keep the original installer.
To roll back, turn the setting off and restart the backend workers.
An unfinished Python stage is ineligible for activation. Completed runtimes
remain compatible with the previous backend. Keep the cache preservation
fix when reverting the rollout.

The steps below describe the longer-term design for direct delivery.
The current backend still stages artifacts and drives retries. Outbound
job retrieval and helper progress reporting remain future work.

1. The backend checks policy and records a job with a computer ID, target
   revision, operation ID and expected prior revision. Keep PostgreSQL as
   the authority across workers.
2. Notify the helper. On reconnect it fetches the latest authorized request
   even if the notification was lost. Bind the request to this machine's
   identity. Authenticate any new API calls separately from the current
   diagnostics report. Never accept a computer ID alone as authority.
   Fetch artifacts by digest against a trusted manifest. Keep secrets
   out of manifests, logs and persistent job records.
3. The helper compares local inventory, reuses verified bytes, stages the
   change and reports progress. Serialize conflicting changes per computer.
   Before activation, recheck authorization, target revision and whether
   active work has drained. Preserve the current runtime if preparation fails.
4. Verify the new environment before recording completion. Persist the
   result locally so a lost reply can be acknowledged without reapplying
   it. On failure restore the previous managed environment and report a
   specific recovery action. Flag irreversible system changes separately.
5. Computer Settings shows the requested and applied revisions and the last
   verified result. A connected tunnel alone cannot certify Python health.

Give exactly one writer authority over an operation. After a timeout,
reconcile the recorded outcome before switching back to the SSH installer.
Reject stale work after a move, deletion or revocation. Start with typed
operations such as inventory and runtime repair. A generic remote root
shell would bypass these controls.

### Direct job delivery experiment

On 21 December 2026 an isolated Ubuntu ARM64 container ran a prototype
client against a loopback HTTP service backed by PostgreSQL 16. No SSH
session was used. The client ran the released 0.5.0 inventory command
and a locally provisioned, offline Browsing recipe. A job could select
only a known operation. It supplied no commands, paths or credentials.

- Inventory survived a client exit and an HTTP listener restart. An
  unrelated machine could not fetch the job.
- With ripgrep removed from a disposable runtime, a repair prepared a
  verified replacement. The client exited after pinning it and before
  saving its receipt. Retrying reused the same candidate. The package
  installation ran once. After a lost HTTP response, duplicate receipts
  succeeded and a conflicting receipt was refused.
- The queue refused a second repair while the first was queued and again
  while its candidate awaited activation. A separate controller verified
  and activated the candidate. Ripgrep, Python imports and Playwright
  worked afterwards. After the binding changed, neither the
  revoked credential nor the new binding could complete the old job.

The first run rejected a stale result but left the job pending, blocking
the next request. In the second run the binding change retired outstanding
inventory requests in the same transaction. The new identity could then
complete its own inventory. A later check found that marking preparation
as done freed the slot before activation. Keeping the repair in a prepared
state until the controller claimed it closed that gap. When a write might
already have started, reconcile its recorded outcome before authorizing
another writer.

Helper 0.5 does not poll an HTTP endpoint. The experiment used temporary
credentials and a test queue. It left tools and workspace asset repair
outside the experiment. Start with read-only inventory, verify device
authentication and revocation, then let the existing upgrade worker
request preparation and retain activation authority. Never hold a
database transaction across a machine operation.

## 4. Move skills and MCP management incrementally

Keep discovery, entitlement, routing and workspace selections on the
backend. Move installation and verification one asset class at a time.
Reuse the existing [asset sync](../src/harness/core/sandbox/assets.py)
ownership rules, locks and recovery records. Do not start a second
independent reconciler for the same files.

For example, enabling an MCP server in workspace A should install its
dependencies once, verify startup and publish the selected tools to A.
Disabling it in A must preserve B's claims. A partial install stays pending
until verified. A reconnected helper must never recreate a deleted workspace.
Keep user-owned skills intact. Test conflicting skill names, a failed MCP
launch, interrupted publication, replay and rollback before switching writers.

## 5. Pilot managed machines

Begin with an opt-in Docker image. Bake in the helper and SFTP support,
leaving out all pairing state. Issue a unique,
short-lived enrollment credential at creation. Keep identity outside image
layers and rotate it when cloning a snapshot. Run as the workload user with
a writable private state directory. Use an init process and explicit
supervisor policy. Track process health, backend connectivity and runtime
readiness separately.

Compare the helper's read-only inventory with the provider's on the same
machine. Then enable one operation at a time. Test pause, resume, snapshot
restore, network loss, credential revocation and a broken helper. Heartbeats
must not keep an idle sandbox billable. Retain provider access for recovery.
Expand to VMs, Daytona and E2B only after testing each provider's lifecycle,
network policy and rollback. Evaluate command execution and file transfer
last, including cancellation, streaming and port forwarding.

## Evidence from the packaging spike

On 17 December 2026 we checked the two helper archive hashes from
[build 49979448715](https://github.com/ginlix-ai/LangAlpha/actions/runs/49979448715)
at [d83014887e](https://github.com/ginlix-ai/LangAlpha/commit/d83014887e873c9bbee428cc9d3089c337cf5af7).
The spike used disposable Docker containers with networking disabled.

| Experiment | Observed result |
| --- | --- |
| Local APT repo with signed InRelease and scoped test key | Ubuntu 22.04 amd64 under emulation and Debian Bookworm arm64 both installed and upgraded. Changing the signed metadata on arm64 produced BADSIG. |
| Package contents | The helper and bundled SFTP executable ran on both targets. SFTP answered its supported-requests query. No SSH server was installed for the test. |
| Upgrade while an unpaired helper ran as a non-root user | Two package revisions contained the same 0.1.0 binary. APT replaced the inode. Both helpers detected it at the first 60-second check and exited with code 0. A manual restart reported a clean prior exit. Purging the package preserved a test file in the state folder. |
| Non-root arm64 container with read-only root, no capabilities and writable state | As PID 1 the live helper reported itself stopped because [the status check](src/folder/state.rs) requires PID greater than 1. Docker `--init` made status accurate. Both reported `supervised=no` under the [current Linux supervision check](src/supervision.rs). Both exited cleanly on SIGTERM. |
| Existing regression suites | 151 Rust helper tests and 135 SSH gateway tests passed. These cover the current protocol. |

## APT preview verification

The package scripts subsequently built both architectures from those
archives. A signed local feed on Ubuntu 22.04 amd64 passed installation,
upgrade, downgrade, purge and reinstall. The installation ID survived
upgrades and changed after removal. Debian 12 arm64 passed local package
installation, upgrade and purge. APT on Ubuntu 24.04 WSL rejected a
tampered index signature.

In a disposable WSL account, the extracted service used relocated paths
and a real systemd user manager. Pairing used test records and a loopback
gateway. The helper served an SSH command and an SFTP request. Replacing
the executable triggered a restart in 53 seconds, preserving both keys
and the pairing record. The same requests worked after reconnection.
A failed handoff restored a standalone-style service. A successful handoff
reused the identity. A changed installation ID blocked automatic startup.
A fresh connection passed all eight doctor checks.

That first service check used two revisions of 0.1.0. In a subsequent
WSL test a 67-second SSH command finished across replacement of 0.1.0 by
0.2.0. On reconnect the backend fetched the inventory. During rollback,
17,104,896 bytes transferred over SFTP in 68 seconds. The hash matched
after reconnecting to 0.1.0, which declined the new subsystem as expected.
Restarting the systemd user manager reconnected with the same keys.
Disconnect disabled the unit. The WSL session used local Linux builds,
relocated package paths, test pairing records and no database telemetry.

Separate static musl preview packages passed signed local APT installation,
upgrade from 0.1.0, downgrade, purge and reinstall on Ubuntu 22.04 amd64
and Debian 12 arm64. Each rejected tampering and an untrusted successor
key, then accepted overlapping trust and the successor alone. On both,
an unprivileged Xvfb check succeeded twice and removed its socket. On the
WSL host the same check detected an installed but unusable Xvfb.

The R2 preview served as private storage for two signed test releases. After the second
upload, both old and new hash-addressed indexes were retrievable. Using
a loopback HTTP mirror of the downloaded objects, Debian 12 arm64 and
Ubuntu 22.04 amd64 under emulation installed 0.1.0, upgraded to 0.2.0,
downgraded and purged the package. The installation ID survived both
version changes. These were local builds with a disposable signer.

## Public APT repository

On December 17, 2026 the [Helper build](https://github.com/ginlix-ai/LangAlpha/actions/runs/50182802445)
from `98989dda2c` produced both `0.2.0-315.1` packages. The publisher verified
the GitHub attestations before signing. Clean Debian 12 arm64 and Ubuntu
22.04 amd64 containers used the public source to install, check inventory
as an unprivileged user, reinstall and purge. Both upgraded a local
0.1.0 preview to the public version while preserving the installation ID.
This first public release has no older public rollback version.

## Local 0.3.0 verification

A clean Debian 12 VM installed the public 0.2.0 package using the Settings
command, then paired with a local two-worker backend and gateway. The first
inventory used the SSH subsystem. After a local 0.3.0 upgrade, the same
computer reported through the control channel. A second account installed
the standalone helper, paired and migrated with `adopt`. After reboot, both
services reconnected. The migrated pairing and test file matched their
original hashes. Both accounts reported all eight tools ready after an
administrator installed the six missing tools selected in Settings.

These were private test packages. Verify the attested release builds and
the deployed gateway separately.
