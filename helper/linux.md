# Linux and WSL helper

In **New computer → Your machine (SSH) → Linux / WSL helper**, copy the command
into the target Linux terminal. You can read it first with **View script**.
Treat the command as a temporary credential. Run it as the account that will
execute the agent's commands. That account must be able to reach the pairing
API and the deployment's SSH gateway outbound.

Use a glibc distribution with a systemd user session, Bash, curl, CA certificates,
tar, gzip, sha256sum, flock and the standard GNU utilities. The installer needs
neither sudo nor a running SSH server. On WSL, enable systemd and restart the
distribution if the user service manager is unavailable. Keep WSL running,
for example by leaving a WSL terminal open. A user service does not start a
stopped distribution. For a Linux server, follow the installer's lingering
hint if the service must run after logout.

## Choose a Python environment

The SSH setup summary offers two profiles on deployments with a matching
Linux release. **Full** is the default. It includes data analysis, document
and browser libraries. **Minimal** includes Python, uv, ripgrep and the
packages for basic Python and MCP calls. It omits pandas and Playwright.

Choose **Upgrade to Full and restart** in computer details or under a chat
reply when Python reports a missing Full package. The change restarts
LangAlpha for all workspaces once the machine is idle. If work is running,
wait for it to finish and try again. The failed code is never replayed
automatically. On the same release, a cached Minimal install only needs the extra
wheel pack. The previous runtime stays selected until installation succeeds.
If **Upgrade to Full and restart** fails to install Full, the computer stops
with Minimal selected. Start it again to use Minimal, or retry the upgrade.
Changing profiles keeps workspace files. If a known user-added package
cannot be reinstalled, check access to its package index before retrying.
If the previous Python runs but cannot list its packages, setup warns and
continues. Once no computer uses that runtime, look under
`~/.langalpha/runtime/<id>.unreadable` for its files. Cached downloads stay on disk.

### What setup checks

During pairing, a supported Linux machine has up to two seconds to report
what it can reuse. This read-only check uses the existing SSH connection.
Setup shows estimated downloads for both profiles and updates the numbers
when you select **Reuse Python and local packages**. Full stays selected
and reuse starts off. Setup recommends reuse for estimated savings of
at least 25 MiB. While setup is running, the computer shows the transfer
size and the number of packages verified locally when progress is available. A timeout, an older release or no system Python
leaves the typical first-install sizes visible. Pairing can continue.

An existing matching LangAlpha runtime or a verified archive in
`~/.langalpha/downloads/` can already save a download. Opting into reuse
also lets the installer try the following sources.

- The system interpreter at `/usr/bin/python3.12`. If its compatibility
  check fails, the installer uses managed Python.
- Wheels with original filenames in `~/.langalpha/wheels/`, and pip and uv
  caches in `~/.cache/`. The pip search checks up to 5,000 entries per
  cache layout. Cache layouts vary by package manager version.
- Packages under `~/.venv`, `~/miniconda3` and `~/anaconda3`. For another
  virtual environment or named Conda environment, link its root directory
  before pairing. For example, to use a Conda environment named research,
  run the following on the Linux machine.

```sh
mkdir -p ~/.langalpha
ln -sT "$HOME/miniconda3/envs/research" ~/.langalpha/reuse-env
```

The estimate can change. Setup can count a matching inventory even when a
file has since changed. During installation, each wheel must match the
release SHA-256. For unpacked packages, the installer rebuilds a wheel in
a private directory and checks its complete contents against the release
builder's normalized wheel digest. It never activates those environments
or installs into them. The new runtime has its own isolated environment.
Rebuilt wheels use uncompressed storage, so reuse can cost extra disk space.

When part of a wheel pack is available, the installer downloads missing
wheels individually. When nothing matches, it downloads the complete pack.
The displayed estimates exclude the helper, optional tools, user additions
and transport overhead.

The x86_64 test build used 519.3 MiB for Full, 74.6 MiB for Minimal, or
37.6 MiB for Minimal with system Python. The helper adds 5 MiB once.
Actual sizes vary by release and architecture.

## Restricted networks

The machine can install the baseline without reaching GitHub or PyPI when
the deployment supplies the release files. Choose any of these delivery paths.

- With no changes, the deployment supplies the helper from its API and the
  runtime over the paired SSH connection if its configured mirror fails.
- To use a different public mirror, create ~/.langalpha and put its HTTPS
  base URL on one line in ~/.langalpha/mirror. A mirror serves only
  <sha256>.tar.gz archives and <sha256>.whl files. It receives no pairing credentials.
- To bring a copy, ask the operator for the helper, tools, Python and Minimal
  archives for the processor and deployment version. Include the extra
  archive for Full. Put them under ~/.langalpha/downloads/ with their
  original names before running the command. The deployment pins the hashes.
  Remove a corrupt local helper archive before retrying. The runtime tries
  the mirror and SSH again for a corrupt cache entry.

For subsequent package installs, save a public Python simple index URL in
~/.langalpha/python-index and an npm registry URL in ~/.langalpha/npm-registry.
Use one HTTPS URL per file without credentials, query parameters or fragments.
A file in ~/.langalpha/computers/<computer-id>/ overrides the corresponding
machine file. New managed shells read these as data and set UV_DEFAULT_INDEX,
PIP_INDEX_URL and npm_config_registry. Delete the files to revert. No global
package manager settings change.

This does not mirror Git repositories, arbitrary URLs, packages added by users
or optional Chromium downloads. The baseline uses the machine's browser when
available. For an additional public dependency, copy a compatible wheel or
tarball and any needed dependencies locally, or use a trusted package index.

## Maintenance

If a LangAlpha tool fails because its files are missing or damaged, start the
computer and open **Sandbox Settings → Runtime → Sync Tools & Skills** in the
workspace. This reinstalls LangAlpha’s managed files and checks their contents
and permissions. If verification fails, the panel shows an error and you can
retry the same action. Your workspace documents and Python environment stay
in place. Keep custom code in your workspace because a reinstall can overwrite
edits under `_internal/src`.

One service per gateway lives under ~/.langalpha/helpers/tunnel-<id>/.
Rerun a fresh install command to update in place. The service keeps the same
pairing. Use Reconnect on the existing computer to request a new pairing.
For an older manually managed helper use Existing helper. Check the named
service with systemctl --user status and journalctl --user -u. Run the
printed uninstall.sh with sh to disable this service and remove its pairing
state. Workspace data and shared downloads remain.

## Operator rollout

Run the Helper workflow manually at the backend revision. Each native Linux
job builds the Rust helper for musl, adds Debian Bookworm's SFTP executable
and notices, and builds shared tools, Python, Minimal and extra archives.
It exports individual wheels for partial reuse and records byte sizes and
normalized wheel identities in the trusted manifest. Allow about 1 GiB
per architecture for the complete release on the server. The offline smoke
test runs unprivileged on Ubuntu 22.04. The workflow uploads artifacts to the run only. Dependencies can
change between builds. Promote the tested bytes and matching manifest together.
Rebuild older split releases before rollout. Each split manifest must include
both Full and Minimal recipe hashes, artifact sizes and the Full-only import catalog generated from the resolved
wheels. A stale recipe or incomplete manifest disables profile selection.

1. Inspect each linux-<arch>.json and verify all files against its SHA-256
   values. Review redistribution terms before public hosting. Never add keys,
   credentials, workspace files or private application assets to these archives.
2. Put the archives, individual wheels and trusted manifests in a read-only directory on each
   backend worker. Set SSH_RELEASE_DIR to that directory. Optionally serve the
   same archives and wheels under SSH_RELEASE_MIRROR, a public HTTPS base URL. Keep the
   backend copies for fallback. Stage files before switching manifests.
3. Enable the existing SSH gateway and roll out the backend and web app. Only
   configured deployments offer the helper. The runtime manifest applies to
   all Linux SSH computers of that architecture, including existing ones on
   their next bootstrap. A different digest invalidates the runtime stamp.
   Rebuild when the backend recipe changes. A mismatched recipe fails closed.
4. Before removing profile support, return Minimal and reuse computers to
   Full with reuse off. To revert, restore the previous backend and its matching artifacts, or
   unset both release variables to resume upstream downloads. Existing
   installed helpers keep running until explicitly updated or removed.
