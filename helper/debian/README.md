# LangAlpha helper for APT

Use the [signed APT repository](https://packages.langalpha.ai/) to
install the Linux helper and get updates through APT. Without sudo, use
the [standalone installer](../linux.md).

## Install from packages.langalpha.ai

The [source file](langalpha-helper.sources) embeds the public key for
this repository. Its fingerprint is
`0572 285E 18D4 DB1E 4D10 650C CC24 A811 6FC6 DE78`.
Get the command from your signed-in LangAlpha Settings or a trusted
checkout of this repository. The command verifies the downloaded source
against an independently supplied checksum and installs the APT policy
before enabling the feed. If you added the feed before this policy was
available, rerun the command before updating or repairing system tools.

```sh
source_file=$(mktemp) &&
curl -q -fsSL https://packages.langalpha.ai/apt/langalpha-helper.sources -o "$source_file" &&
echo "9dfea6012ef1fec0e11acf33e546f4a99b054f04fc0f46b05ed9df370edcefaa  $source_file" | sha256sum -c - &&
printf '%s\n' 'Package: langalpha-helper:any' 'Pin: origin packages.langalpha.ai' 'Pin-Priority: 500' '' 'Package: *:any' 'Pin: origin packages.langalpha.ai' 'Pin-Priority: -1' | sudo install -m 644 /dev/stdin /etc/apt/preferences.d/00-langalpha-helper.pref &&
sudo install -m 644 "$source_file" /etc/apt/sources.list.d/langalpha-helper.sources &&
rm "$source_file" &&
sudo apt update && sudo apt install langalpha-helper
```

Check `apt-cache policy langalpha-helper` to confirm the selected version.
The [APT preferences](https://manpages.debian.org/bookworm/apt/apt_preferences.5.en.html)
give the helper priority 500 and other packages from this host priority
−1 across architectures. Review any local priority overrides. The signing
key still controls the helper itself, which installs as root.

## Connect a computer

When Ubuntu 22.04 cannot reach a package mirror, administrators can prepare
a [private installation kit](../linux.md#private-ubuntu-2204-installation-kit).
If the gateway port is also blocked, see the
[secure WebSocket option](../linux.md#optional-secure-websocket-fallback).

Use Ubuntu 22.04 or newer, Debian 12 or newer, or an equivalent WSL
distribution with a working systemd user session. Packages target amd64
and arm64. Keep WSL running. On servers, ask the administrator about
lingering if the helper should stay up after logout.

1. Install the package as above. For a local build use
   `sudo apt install ./langalpha-helper_<version>_<arch>.deb` after
   checking the artifact against the trusted build. Installation starts
   no service and grants no access.
2. As the account that should run agent commands, run
   `langalpha-helper connect`. In **New computer → Your machine (SSH) →
   Linux / WSL helper**, choose **Ubuntu / Debian** if asked.
   Paste the private pairing link at the hidden prompt. Check the server
   and Linux username before entering the terminal confirmation. Then type
   the pairing code from your own signed-in Settings page. Never use a code
   sent to you with a link. If pairing fails, choose **Get a new link and code**.
   Use HTTPS except on loopback. Treat the link as a temporary credential.
3. Run `langalpha-helper status` and `langalpha-helper doctor`. With several
   deployments, append the `tunnel-xxxxxxxx` identifier shown by the CLI.
   For service logs use
   `journalctl --user -u langalpha-helper@tunnel-xxxxxxxx.service`.

The deployment needs the package pairing endpoint in
[computers_ssh.py](../../src/server/app/computers_ssh.py) and a reachable
SSH gateway. Package pairing works without a standalone
download. A packaged client accepts a fresh pairing URL ending in
`/script` or extracts the URL from the Linux helper command. It requests the
gateway identifier, pairing intent and code with `?target=true`. The code
identifies one pairing. It cannot authorize a connection on its own.

Publish helper 0.3.0 before enabling this flow on the server. The 0.2.0 CLI
rejects the new response and the new CLI rejects replies without a code.
For a new pairing or reconnect, update with
`sudo apt update && sudo apt install --only-upgrade langalpha-helper`.
Then follow [Update and remove](#update-and-remove) to reload the user
service configuration. Existing tunnels keep working without a new pairing.
The Rust helper handles the existing pairing protocol and keeps credentials
in the same private state directory as the standalone installation.

## Already connected

Run `langalpha-helper adopt` while the standalone service is connected.
Choose a quiet moment because the tunnel will restart. The command stops
the managed standalone unit, starts the packaged service and waits for a
fresh connection report from that process. If startup fails it tries to
restart the old service without changing whether it starts at login.
Once the packaged service connects and the old unit is disabled,
the command backs up the uninstall script and then the old
unit in the deployment folder. Keep the state directory. Running the old
uninstall script would delete it.

During adoption, a temporary systemd rule keeps the standalone service
from starting once the package takes ownership. If the machine reboots
during the handoff, at most one service can start on login. Run `adopt`
again if the standalone unit is still in place, even if it was disabled
at login and is now stopped. If it has already moved to
`standalone.service` in the deployment folder, the handoff is complete.
Check `langalpha-helper status` instead.

Use **Reconnect** on the existing computer and paste the fresh link
into `langalpha-helper connect` to replace a pairing. If the service is
restarting, wait for it to finish and try again. Confirm replacement only
if you intend to replace the existing connection on this account. A stopped
service retires its saved login before starting. If pairing fails, request
a fresh link.

## Update and remove

Before upgrading from 0.1, finish active transfers. The running helper
decides when to restart. Version 0.1 can restart during an SFTP upload
and leave a partial file. If a transfer breaks, reconnect, resend the
file and compare its SHA-256 digest with the original. Starting with
0.2, the helper waits for five seconds without an SFTP request. A
stalled transfer can still outlast this interval.

Where the machine has automatic updates on (`unattended-upgrades`), they
install new versions of the helper, and of nothing else from this feed: the
package adds the feed to their allowed origins in
[`/etc/apt/apt.conf.d/52langalpha-helper`](52langalpha-helper). Packages up
to 0.6.2-454.1 lack that file, so update those by hand once. To keep
updating by hand, comment out its line. APT keeps the edit.

By hand, use `sudo apt update && sudo apt install --only-upgrade langalpha-helper`
with the configured source. Each user running the helper should then run
`systemctl --user daemon-reload` in their own session to load the updated
restart policy. This leaves active transfers running. The helper checks
for executable replacement each minute and the user service restarts
it after a clean exit. Run `langalpha-helper status` to confirm it returned.

To roll back, install a known compatible package with
`sudo apt install langalpha-helper=<version>` and reload the user manager.
Run `sudo apt-mark hold langalpha-helper` too, or automatic updates install
the newest again, and `sudo apt-mark unhold langalpha-helper` to go on with
them. Check status again after the restart. Python, browser and workspace
dependencies have separate lifecycles in Computer Settings.

Run `langalpha-helper disconnect` for each deployment under its owning
account. This closes the tunnel and retires its saved pairing. It leaves
workspace files, saved keys and already launched commands alone.
Remove the computer in LangAlpha to revoke access on the server. Review
workspace consequences there first. Then run `sudo apt remove langalpha-helper`.
Removal refuses to proceed while a packaged helper is running. Package scripts leave
home directories untouched. A fresh installation gets a new ID, so a
leftover enabled user unit cannot automatically resume a prior pairing.

## Build and sign

The manual [Helper workflow](../../.github/workflows/helper.yml) builds
each native package after the Linux smoke test. Download the separate
`langalpha-helper-deb-*` artifacts from a trusted run. Check each artifact's
`SHA256SUMS` before collecting the packages. Manual builds from the default
branch also attest the packages. Before signing, run
`gh attestation verify <file.deb> --repo ginlix-ai/LangAlpha` for both
and check the expected workflow and commit. Never reuse a version for
different bytes.

To reproduce from the same trusted Linux release on a native builder,
install Python 3, binutils, dpkg-dev, apt-utils, GnuPG and Docker. From the repository root
supply the release directory and a monotonically increasing Debian revision.

```sh
deb=$(helper/debian/build.sh dist/linux dist/deb 1)
helper/debian/check.sh "$deb"
helper/debian/smoke.sh "$deb"
```

The build verifies the archive digest, rejects a dynamically linked helper
and runs both executables. The check uses disposable signing keys to test
APT selection, tampered metadata and key rotation. The smoke test installs,
reinstalls and purges the package in a disposable container. It also runs
the inventory as an unprivileged user and checks Xvfb cleanup.

On a trusted signing host, give the repository builder a signing key
fingerprint and a fresh directory. Include the previous compatible packages
for rollback. The example assumes both architectures are in `dist/deb`.

```sh
helper/debian/repository.sh "$SIGNING_FINGERPRINT" dist/apt dist/deb/*.deb
```

The output is a flat repository. Refresh signed metadata before its 14-day
expiry. Distribute the verified public key separately as
`/etc/apt/keyrings/langalpha-helper.gpg`. Verify its fingerprint through
a trusted channel. For a local test, place the output in a directory
readable by APT and use a source entry like this.

```text
deb [signed-by=/etc/apt/keyrings/langalpha-helper.gpg] file:/srv/langalpha/apt ./
```

For rotation, distribute a verified keyring containing both public keys
while the current key still signs the repository. Switch signing only once
clients trust the successor. Verify an update and retire the old key.

Run `sudo apt update` and check `apt-cache policy langalpha-helper` before
installing. The builder never uploads packages.

## Release updates

The [public feed](https://packages.langalpha.ai/) serves signed indexes and
versioned packages from Cloudflare R2. The [installation page](site/public/index.html)
is served separately. The public build workflow only creates artifacts and
attestations. A separate release workflow verifies the approved packages,
signs the index and publishes it after approval. It checks the public feed
daily and renews the signature when seven days or less remain. Renewal
keeps the package versions unchanged. A new release still requires approval.

Before publishing a new helper, follow the [rollout checks](../roadmap.md#before-publishing).
If the embedded key changes, update the source file, fingerprint and checksum
here and in [Settings](../../web/src/pages/ChatAgent/components/helperApt.ts)
together. Keep the public download page free of privileged setup commands.
