# Linux and WSL helper

Open **New computer → Your machine (SSH)** and run the command it shows on
the Linux or WSL computer, as the user the agent should work as.

- **With Node.js** (20 or newer) runs `npx langalpha@latest connect` with a
  code the app made for this connection.
- **Without Node.js** runs the server's script. You can read it first with
  **View script**.

Then return to the app to add the computer. Both commands work for 15 minutes.

Both leave the same standalone helper: no sudo, updated by the server. The
app shows them when your server hosts the helper download. Without it, the
app walks through the [signed APT feed](debian/README.md) and
`langalpha-helper connect` instead, which asks for a private link and code.

- **Already running the helper from APT?** Either command pairs that helper as
  it is and leaves it to APT.
- **Already connected with the standalone helper?** In the existing
  computer’s **System dependencies**, use **Install with APT**, then expand
  **Switch a standalone helper to APT**. Run `langalpha-helper adopt` to keep
  the pairing. Wait for work to finish first as the connection restarts.

Treat the pairing link or command as a temporary credential. Run the
helper as the account that will execute the agent's commands. That account
must be able to reach the pairing API and SSH gateway outbound.

## Windows

On a Windows PC, choose **This PC** and run the command in PowerShell. From
another computer it is under **Your machine (SSH) → Windows**. It needs WSL
0.67.6 or newer, and no administrator rights where WSL already works. On a PC
without WSL it offers to install that, which takes an administrator's approval,
a restart and then a new command. It asks for that approval once more where the
network service WSL uses is stopped, as on Windows 10 after that restart.

- **A Linux environment of its own.** The command adds one, named after the
  product, and runs the helper there as `agent`, who may use `sudo`. Where the
  PC has other WSL distributions it asks first, and connects one of those
  instead if you pick it. Nothing in that one's settings is changed.
- **Kept running.** WSL stops a distribution nothing runs in, so a scheduled
  task holds it open while you are signed in, and brings it back within a
  minute if it stops.
- **Where things are.** Workspaces go in `/home/agent/langalpha`, unless you
  pick another folder as you add the computer. "<environment> workspaces" in
  the Start menu opens it. The PC's own drives are at `/mnt/c` and so on. The
  environment is one disk file under
  `%LOCALAPPDATA%\langalpha-computers\<server>`. For another drive, run
  `$env:LANGALPHA_DISK = 'D:\LangAlpha'` before the command.
- **Reconnect and repair.** The command from **Reconnect** finds the
  distribution that holds the computer and installs what is missing.
- **Remove.** Windows Settings → Apps → Installed apps, "<product> on this
  PC". It offers to copy the workspaces out before it deletes the environment,
  and keeps the environment if any file could not be copied. A distribution of
  your own stays, with the workspaces in it. The helper there is removed, or only
  disconnected where it came from the APT package.

The server shows the command when its release has the environment, `windows`
in the release manifest. See [Operator rollout](#operator-rollout).

## Standalone requirements

Use a glibc distribution with a systemd user session, Bash, curl, CA certificates,
tar, gzip, sha256sum, flock and the standard GNU utilities. The installer needs
neither sudo nor a running SSH server. On WSL, enable systemd and restart the
distribution if the user service manager is unavailable. Keep WSL running,
for example by leaving a WSL terminal open. A user service does not start a
stopped distribution. For a Linux server, follow the installer's lingering
hint if the service must run after logout.

## Updates

A standalone helper is updated by the server it is paired with. Every ten
minutes the server looks for machines due a check, each at most every six
hours, and takes only one that is connected and has been idle for ten
minutes. If it runs another release than the server serves, the server puts
the archive in `~/.langalpha/downloads`, and a script on the machine verifies
it and restarts the helper, unless a command is running there; the server then
tries again later. The script waits up to ten minutes for the new helper to
connect. If it does not, the script goes back to the release before, which
stays on the machine. A release that failed is not tried again for a day. A
machine that restarts during this checks the new helper when it is back.

The script runs as `langalpha-helper-<deployment>-update.service`, which is
there only until it is done. Follow one with
`journalctl --user -u 'langalpha-helper-*-update.service'`.

The owner turns this off under **Update the helper automatically** in the
computer's details. A packaged helper is updated by
[APT](debian/README.md#update-and-remove).

What a server serves is the `helper` digest in its release manifest, so
putting the previous manifest back moves machines back too. Change it on every
backend host together, or two that differ move a machine back and forth. Set
`helper_version` beside it, as `scripts/linux_release.py` does, for the app
to say that a newer version exists.

## Check system programs

On a running Linux helper, open **Computer settings →
System dependencies**. Expand a program to see its system path and, when
available, the Debian package and version. On APT systems, select missing programs and choose
**Review installation**. Run the command on the Linux machine to install
those packages for all users. The command uses `--reinstall` to restore
missing files even when APT still considers their packages installed.
Choose **Check again** to verify the result. Elsewhere use the system
package manager and recheck. The helper never runs sudo.

On WSL, leave the WSLg display directory mounted as provided. When it
is read-only, the helper and browser use a Linux abstract socket for
Xvfb. Each tries up to three display numbers from 1000 to 9999 within
one startup deadline and checks which process owns the socket. If a
display still cannot start, the browser can run headless.

Helper 0.2.0 and later support `langalpha-helper inventory` locally. Only
programs under `/usr/bin` are checked. A copy elsewhere on your PATH
may still work. Update older helpers through their original installer.

## Choose a Python environment

The SSH setup summary offers two profiles on deployments with a matching
Linux release. **Full** is the default. It includes data analysis, document
and browser libraries. **Minimal** includes Python, uv, ripgrep and the
packages for basic Python and MCP calls. It omits pandas and Playwright.

On a running Minimal computer, open **Python environment**. Releases with
a package catalog let you expand each group to see missing packages and
installed versions. Select data analysis, documents, web automation,
images or financial data and choose **Review installation**. Shared
dependencies count once. **Select all** chooses Full. You can add more
groups later. **Repair installation** keeps your selection. Web automation
adds Python libraries. Install the browser separately in **Installation status**.

**Paths and package sources** shows the current Python binary, virtual
environment and detected browser. The last install lists verified local
sources, skipped candidates, downloads and savings compared with a cold
install. Paths describe where files came from at install time. Older
installs without a record still show live paths and versions.

Choose **Upgrade to Full and restart** after reviewing all groups or under a chat
reply when Python reports a missing Full package. On a running computer,
LangAlpha downloads and verifies Full while you keep using Minimal. A
failed download leaves Minimal running. After preparation, LangAlpha waits
up to five minutes for active work to finish, then restarts all workspaces
on that computer. If it stays busy, retry when the work finishes.
The failed code is never replayed automatically. On the same release, a
cached Minimal install only needs the extra wheel pack.
Changing profiles keeps workspace files. If a known user-added package
cannot be reinstalled, check access to its package index before retrying.
If setup cannot read the old Python or its package inventory, it saves a
copy under `~/.langalpha/runtime/<id>.unreadable.<suffix>` before switching.
If the copy fails, setup leaves the old environment in place. Check available
space and file permissions before retrying. Cached downloads stay on disk.

If an update cannot install, because a package you added conflicts with it or
the disk is too full, the computer keeps running on its former environment
and its details say why. The next start after a day tries again. **Repair
installation** tries at once. Setup checks for free space before it downloads
anything: a Full update on x86_64 needs about 2.8 GB for a few seconds and
gives most of it back.

Setup also preserves completed Playwright downloads. It can reuse files
from a retiring runtime through hard links. Shared runtimes or a filesystem
without hard links may require enough space for a separate copy. If setup
cannot preserve an installed browser, the old runtime stays selected.
Free space or correct the cache permissions before retrying.

### What setup checks

During pairing, a supported Linux machine has up to two seconds to report
what it can reuse. This read-only check uses the existing SSH connection.
Setup shows the estimated download for the profile you pick. Full stays
selected and reuse starts off. **Use Python and packages already on this
computer** appears when it would save at least 25 MiB, and is always in the
computer's details while it is stopped. While setup is running, the computer shows the transfer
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

When some wheels are available, the installer compares the remaining
downloads with the complete pack. It uses individual wheels only when
the savings justify the extra requests.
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
  `<sha256>.tar.gz` archives, `<sha256>.bin` browser engines and
  `<sha256>.whl` files. It receives no pairing credentials.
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

### Optional secure WebSocket fallback

The helper tries direct SSH first. When the pairing advertises fallback,
helper 0.6.1 also tries a secure WebSocket on port 443 if the direct
connection fails or the gateway's SSH banner has not arrived within four
seconds. This covers networks that accept TCP and then stay silent.
Helper 0.6.0 selects the direct route as soon as TCP connects.

The direct attempt can still win while the relay connects. A relay that
closes after the HTTP upgrade without forwarding SSH data leaves the direct
attempt running. Once a route wins, the helper checks the pinned SSH host
key and authenticates on that route only. A stalled key exchange, a key
mismatch or a rejected login never switches routes. Explicit HTTP proxies
are unsupported.

1. Enable `SSH_GATEWAY_WSS_LISTEN=1` on the gateway. It binds a machine-only
   WebSocket listener on 127.0.0.1:8023. Run the TLS proxy in the same
   trusted network namespace. Keep untrusted processes out of it.
   Check that no other service owns port 8023. The gateway starts only
   when all configured listeners bind. If the port is occupied, unset
   `SSH_GATEWAY_WSS_LISTEN` and restart to restore direct SSH and worker access.
2. Choose the public TLS endpoint on port 443. For a separate HTTPS host,
   set `SSH_GATEWAY_WSS_HOST=api.example.com` with step 4 and route
   exactly `/ws/ssh` on that host to `http://127.0.0.1:8023/langalpha/ssh`.
   This requires helper 0.6.1 or later. Older helpers continue with direct SSH.
   Supply only a DNS name. An invalid name disables the offer. With the setting
   unset, helpers from 0.6.0 use `/langalpha/ssh` on the direct SSH host.
   In either case, forward the WebSocket upgrade over HTTP/1.1. Replace
   `X-Real-IP` with the actual client address. Never pass a client-supplied
   value through. The gateway uses it for the same per-source limits as SSH.
   Permit long connections and limit both total and per-client connections
   at the proxy, including upgrades in progress. Each active relay uses
   three gateway file descriptors. The gateway allows up to 256 relays,
   or one per 16 open files allowed by its soft limit, whichever is lower.
   A full relay refuses new connections before SSH can apply per-source
   limits. Set the proxy’s per-client limit below the relay capacity so
   one client cannot fill it. Allow for clients sharing a public IP and
   leave room for direct SSH and workers. Keep the worker dial port private.
3. Before advertising the route, check the address received by the gateway
   on a staging connection. Have the test client send an `X-Real-IP` value
   different from its address. The proxy must discard that value and send
   exactly one address taken from the client connection. If the gateway
   sees the supplied value, leave fallback disabled and fix the proxy.
4. Set `SSH_GATEWAY_WSS=1`, with the host from step 2 if separate, on the
   pairing API and on the gateway. The API offers the route to new pairings.
   The gateway tells it to helpers already paired, from 0.6.2, each time they
   connect. A helper saves it and uses it from its next login, so nobody pairs
   again and no tunnel drops. A machine that cannot connect at all never hears
   it and has to pair again. Older helpers keep the route from their pairing,
   so keep old endpoints available during migration. A helper replaces its saved
   route with the one it is told, so before moving to another host check that
   machines on restricted networks can reach it.
5. Check the route and SSH pin as the pairing user. Replace
   `tunnel-01234567` with the deployment name under `~/.langalpha/helpers/`.
   For an APT install, run `langalpha-helper doctor tunnel-01234567`.
   For a standalone install, use the same bundled SFTP setting as the service.

   ```sh
   root="$HOME/.langalpha/helpers/tunnel-01234567"
   LANGALPHA_BUNDLED_SFTP=1 "$root/current/langalpha-helper" doctor --dir "$root/state"
   ```

To stop offering fallback, unset `SSH_GATEWAY_WSS` on the API and the
gateway. Helpers keep the last route they were told, so keep the relay
running for computers that still depend on it. Before
downgrading a helper, verify direct SSH works on each computer that would
lose its route.

- Helper 0.6.0 supports same-host fallback only. It ignores
  `gateway_wss_host` as soon as it loads a pairing.
- Helpers older than 0.6, including 0.5.0, have no WebSocket support.
  Both same-host and separate-host pairings rely on direct SSH.

An older helper can drop an unsupported route when it saves the pairing.
To restore a lost route, upgrade to 0.6.2 or later and let it connect once
while the gateway offers fallback, or re-pair.

### Built-in browser

On a release with browser artifacts, LangAlpha can supply the pinned
agent-browser engine through the same cache, mirror and SSH connection.
It also supplies the PyAV video wheel when a supported Python environment
and a browser are available. Neither download is required to start Python.
For manual staging, use the `browser` digests from the matching release
manifest. Keep the original filenames under `~/.langalpha/downloads/`.

Use a Chrome-family browser installed on Linux or a full Chromium build
in the Playwright cache. A Windows browser outside WSL does not count.
When Playwright needs a missing Chromium revision, LangAlpha's launcher
tries installed browsers first. On Linux it checks complete Chromium
builds in the active runtime before trying `~/.cache/ms-playwright`. Within
each cache it tries the newest revision first and skips other launchers.
The runtime's Python gives each `chrome --version` check three seconds.
This catches missing libraries before Playwright hands over its pipes.
A different Chromium version can still lack features a script expects.
If none is available, the Browser tab offers an optional download that
requires access to its upstream host. On WSL, an unusable virtual display
falls back to headless browsing. LangAlpha retries the display after five
minutes or when its environment changes.

This does not mirror Git repositories, arbitrary URLs, packages added by users
or optional Chromium downloads. The baseline uses the machine's browser when
available. For an additional public dependency, copy a compatible wheel or
tarball and any needed dependencies locally, or use a trusted package index.

An open browser keeps its current bridge through a runtime update. To pick
up the new screen support immediately, close the browser from the Browser
tab, then open it again. If the new bridge fails to start, browser commands
can still run headless.

### Rolling back the browser runtime

Before restoring a runtime that uses one shared X11 cookie, pause browser
commands on each affected computer. In **Settings → Computers**, select the
computer and open **System details**. From the **Folder** shown there, check
`_internal/.browser/screen` for the Xvfb PID (`pid`) and any earlier PIDs
(`retired`). Record them before closing the browser from the Browser tab.

Keep the newer runtime in place while its bridge exits (usually about a
minute). The older runtime cannot clean up the newer displays. Confirm both
of the following from that same computer folder, as the SSH login user.

- `_internal/.browser` exists and contains neither `screen` nor `xauth*`.
- Run `ps -ww -u "$(id -u)" -o pid,stat,args | grep '[X]vfb'`. Check that no
  recorded Xvfb is still running and no Xvfb uses an `-auth` file under this
  computer's `_internal/.browser` directory. Check the path even if the
  screen record was already gone.

If files remain, reopen and close the browser with the newer runtime and
check again. Keep the screen record until cleanup succeeds. If an Xvfb
remains after its files disappear, defer rollback until that process exits.
Rolling back just the Debian helper package does not change the browser runtime.

## Maintenance

In **Settings → Computers**, choose the Linux or WSL computer and select
**Check installation** under Python environment. A working SSH connection can still
have a damaged Python environment. The check runs the recorded Python and
command-line tools, imports key packages, checks the recorded package list
and verifies managed files. The optional browser check looks for the configured executables.
It does not open a page.

If the check shows a problem, let active work finish, then select **Repair
installation → Repair and restart**. This rebuilds the selected profile
with the same reuse setting and refreshes managed files. It restarts the
computer for all workspaces. Check again when it reconnects. Repair keeps
workspace documents. It cannot restore local edits to LangAlpha's own code
or guarantee recovery of packages added to a broken Python environment.

If a LangAlpha tool fails because its files are missing or damaged, start the
computer and open **Computer Settings → MCP servers → Refresh tools** in the
workspace. This reinstalls LangAlpha’s managed files and checks their contents
and permissions. If verification fails, the panel shows an error and you can
retry the same action. Your workspace documents and Python environment stay
in place. Keep custom code in your workspace because a reinstall can overwrite
edits under `_internal/src`.

One service per gateway lives under ~/.langalpha/helpers/tunnel-<id>/.
Rerun a fresh install command to update or repair it in place. The service
keeps the same pairing. If the computer is offline and that does not bring it
back, or the helper is gone, choose **Reconnect** on the computer and run the
command it shows on the machine. It installs the helper again and connects the
same computer, with its folder and workspaces. If the machine is connected to
another of your computers or to another account, the command asks before it
replaces that connection, and the script leaves it and prints how to replace
it. If that machine was reset, the app asks before moving the computer there. With file backup on, workspace
files come back from their last backup.

If you run the helper from a service of your own, that command installs
another beside it and moves the computer there, so stop and disable your
service afterwards. Where the server hosts no helper to install, choose
**Existing helper** to pair the one you run.

Check the named service with systemctl --user status and journalctl --user -u. Run the
printed uninstall.sh with sh to disable this service and remove its pairing
state. Workspace data and shared downloads remain.

## Operator rollout

For package distribution and planned managed sandbox support, see the
[helper roadmap](roadmap.md). The steps below apply to the standalone installer.

Run the Helper workflow manually at the backend revision. Each native Linux
job builds the Rust helper for musl, adds Debian Bookworm's SFTP executable
and notices, and builds shared tools, Python, Minimal and extra archives.
It exports individual wheels for partial reuse and records byte sizes and
normalized wheel identities in the trusted manifest. Allow about 1 GiB
per architecture for the complete release on the server. The offline smoke
test runs unprivileged on Ubuntu 22.04. The workflow uploads artifacts to the run only. Dependencies can
change between builds. Promote the tested bytes and matching manifest together.
For offline browser setup, publish both entries under `browser` with the
runtime files. Older manifests still work for Python and use the original
upstream browser downloads.
Each split manifest needs Full and Minimal recipe hashes, artifact sizes and
the Full-only import catalog. A matching split release without `options`
continues to offer Full and Minimal. To enable individual groups, generate
the `options` catalog for each architecture against its exact wheels and
publish every individual wheel alongside the packs. Keep this catalog
available while computers have custom selections or pending upgrades.

1. Inspect each linux-<arch>.json and verify all files against its SHA-256
   values. Review redistribution terms before public hosting. Never add keys,
   credentials, workspace files or private application assets to these archives.
   The `<digest>.wsl` file named by `windows` is the environment for Windows
   PCs, built by `helper/windows/build.sh`. A manifest without it offers no
   Windows command.
2. Put the archives, individual wheels, Windows environments and trusted manifests in a read-only directory on each
   backend worker. Set SSH_RELEASE_DIR to that directory. Optionally serve the
   same files under SSH_RELEASE_MIRROR, a public HTTPS base URL. Keep the
   backend copies for fallback. Stage files before switching manifests.
   Check that both architectures have a nonempty `options` catalog covering
   the extra wheels. A split release without it offers only Minimal and Full.
   Installing a newer helper through APT leaves these manifests unchanged.
3. Enable the existing SSH gateway and roll out the backend and web app. Only
   configured deployments offer the helper. The runtime manifest applies to
   all Linux SSH computers of that architecture, including existing ones on
   their next bootstrap. A different digest invalidates the runtime stamp.
   Rebuild when the backend recipe changes. A mismatched recipe fails closed.
   The cache fallback uses the same catalog. On the next Linux start the
   backend updates its original forwarding scripts in place under the
   bootstrap lock. If the lock is busy or cannot be opened, a healthy runtime
   can start and retry the refresh later. It keeps the Python environment
   and completed browsers.
   A rollback can use the same runtime and leaves refreshed scripts in place.

### Revert to a backend without package groups

1. Pause SSH setup, repair and routine runtime changes. Keep one compatible
   worker serving the affected owners with the matching release catalog and
   upgrade scanner. Allow those owners to start, stop and check their computers
   and submit only the Full conversions in step 2. If the deployment failed,
   restore this worker first. Leave saved selections and rollback markers intact.
2. Let the scanner finish pending jobs. For a stopped computer with a rollback
   marker and no job, have its owner start it. Check failed upgrades and confirm
   the restored selection. For each custom selection, have the owner start
   the computer if stopped, then choose **Python environment → Select all →
   Review installation** and confirm the upgrade. This
   owner-only request is `POST /api/v1/computers/{id}/ssh/runtime/upgrade`
   with `{"options":[]}` for Full. Verify **Installation status** after restart.
   If the target predates profiles or you plan to disable the release
   catalog, also have owners stop computers using Minimal or local reuse,
   select Full with reuse off, then restart and verify.
3. Drain the other workers. Keep the compatible worker out of drain mode so
   its scanner can finish conversions. Run this read-only check and repeat
   step 2 for any returned computers until the query returns no rows.

   ```sql
   SELECT computer_id, status, config #>> '{runtime_upgrade,phase}' AS phase
   FROM computers
   WHERE kind = 'ssh' AND status <> 'deleted'
     AND (provider_config ? 'runtime_options'
          OR config ? 'ssh_runtime_before_upgrade'
          OR (config ? 'runtime_upgrade'
              AND config #>> '{runtime_upgrade,phase}' IS DISTINCT FROM 'failed'));
   ```

4. Pause owner conversions, drain the last worker and repeat the check.
   If any rows appeared, repeat steps 1–3 before proceeding. Otherwise
   restore the previous backend and its matching artifacts, then resume
   traffic. To return to upstream downloads, unset both release variables
   only after switching all computers to Full with reuse off. Installed
   helpers keep running until explicitly removed or updated.

### Private Ubuntu 22.04 installation kit

For a machine without access to distribution mirrors, use a connected builder
with Docker and a clean Ubuntu 22.04 target of the same architecture. Verify
the helper package against its release attestation first. Supply a trusted
Playwright Chromium directory that you have permission to distribute. Use
the backend checkout matching the intended browser engine and PyAV pins.

```sh
uv run python -m scripts.linux_kit amd64 path/to/helper.deb path/to/chromium-1243 .
```

Use arm64 for an ARM target. The builder resolves dependencies on a clean
Ubuntu image and prints the archive path and SHA256. Keep this kit private.
Distribute the installer and checksum through a trusted channel independent
of the archive. As the pairing user with sudo access, run

```sh
bash helper/debian/install-kit /path/to/kit.tar "$SHA256"
langalpha-helper connect
```

An HTTPS URL also works if the host trusts the certificate. Allow several
GiB for unpacking. Review APT's proposed changes. A host with different
package versions may require an internal Ubuntu mirror. The kit keeps an
existing Chromium revision if its native executable passes `--version`.
If the installer reports an unusable browser, move that revision directory
aside and rerun the installer. The kit supplies the browser cache and system
packages for this OS.
Pairing and runtime transfers still require connectivity to the deployment.
Leave the optional Chromium download off when its CDN is blocked.
Rebuild for browser updates and OS security updates.
