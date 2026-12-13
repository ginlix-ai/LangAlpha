# The User's Own Machines

A computer the user brings is one of four kinds, told apart by the `ssh` object (`os` is `uname -s`) in `la computers list --json`:

| `ssh` | Kind | How it connects |
|---|---|---|
| `tunnel: false` | Dialed directly | The platform logs in to its SSH server at its address each time it is used. |
| `tunnel: true`, `helper: false` | Pairing script's tunnel | A loop the pairing script installed holds a connection out to the platform, which reaches the machine's own SSH server through it. |
| `helper: true`, `os: "Darwin"` | Mac with Remote control | `langalpha-helper`, inside the desktop app, holds the tunnel. |
| `helper: true`, `os: "Linux"` | Linux helper | The same `langalpha-helper` binary, paired by hand and run by the person's own systemd user service. |

The server treats a machine as a Mac under Remote control only when both `helper: true` and `os: "Darwin"` hold. A Windows machine is dialed directly or runs the pairing script, inside WSL.

You cannot run anything on a machine that is not connected. Read its state from where you run, tell the user what is wrong, and give them the commands to run on it one step at a time, asking what each printed.

## Reading why

- `la computers list`: the `connection` column holds the reason and since when (UTC), `paired elsewhere`, `connected` or `disconnected`. It is empty for a machine dialed directly.
- `la computers list --json`, under `ssh`: `tunnel_connected`, `paired_elsewhere`, `helper_outdated`, and `health`: `reason`, `since`, `helper_version`, `crashes_24h`, and `detail`, which holds the `checks` of the machine's last failure report, `last_error` and `attempts`. The computer's `start_failure` (`code`, `message`, `remedy`) says why its last start or use failed.
- The user sees the same in the computer's details (Settings, Computers, then the computer), Connection section. On a connected machine whose helper has said hello (`helper_version` is set), a Mac or a Linux helper, Get diagnostics there runs the checks below, and "Include recent log lines" adds the helper's log.

A tunneled machine comes back by itself once its tunnel is up; nobody needs to start it. A machine dialed directly is tried again the next time it is used.

## Reasons

| `health.reason` | The user sees | Heals by itself | The user's step |
|---|---|---|---|
| `asleep` | Asleep | Reconnects when it wakes. | Wake it. On a Mac, turn on "Keep awake on power" in the Connection section so it stays awake while plugged in; closing the lid still sleeps it unless a display is attached. |
| `shut_down` | Shut down | Reconnects once it starts. | Turn it on. |
| `stopped` | Helper stopped | A helper restarted by its service is back within seconds. | On a Mac: it restarted or shut down, or Remote control was paused or turned off in Login Items. On a Linux helper: its service was stopped (a system shutdown reads `shut_down` instead). See "After a restart", then "Commands on the machine". |
| `updating` | Updating | Back within seconds; after 5 minutes it reads `silent`. | Nothing. |
| `removed` | Helper removed | No. | Pair the machine again ("Pairing again"). |
| `blocked` | Blocked | Keeps trying, and reports every 10 minutes. | The machine is on but its network does not let it reach the connection server. Go through the failed `checks`. |
| `failing` | Can't connect | Keeps trying, and reports every 10 minutes. | Go through the failed `checks` and `last_error`. With every check passing, have the user restart the helper (on a Mac, Pause then Resume Remote Control; on a Linux helper, restart its systemd unit) and update the app or, on Linux, the helper binary. |
| `silent` | Offline | Reconnects once it is on and online. | No word for 15 minutes: it is off, asleep, offline, or its helper or tunnel is not running. Have the user check that it is on and online, then run `status` (Mac or Linux helper) or check the tunnel's service (script). A Linux helper says nothing before the system sleeps, so a sleeping machine reads `silent`. |

- `paired_elsewhere` true: the machine was paired again, with another account or server. See "Pairing again".
- `helper_outdated` true: the helper on that machine is out of date, and the computer says so. Its helper cannot say why it disconnects, keep the Mac awake or run diagnostics. On a Mac the user updates the app: the app's menu (named after the app, beside the Apple menu), Check for Updates…. On Linux they update the `langalpha-helper` binary on that machine and restart its service.
- `crashes_24h` above 0: the helper ended unexpectedly that many times in the last day and restarted itself; a machine losing power is not counted. If it keeps rising, have the user update the app (on Linux, the helper binary) and read you the end of the helper's log.
- A tunnel from the pairing script reports nothing about itself, so it shows only `silent`, `connected` or `disconnected`.

## After a restart

- **Mac with Remote control**: the helper is a login item, so it runs only once the macOS account that turned Remote control on logs in. FileVault always stops a restart at the login window, so a Mac that restarted unattended, for an update or after a power cut, stays `stopped` until someone logs in there. It reconnects once someone logs in on the Mac and Remote control is on. Quitting the app does not stop it.
- **Linux helper**: runs at boot only if the person's systemd user service for `run --dir <folder>` is enabled and the account has lingering on (`loginctl show-user "$USER" -p Linger` must print `Linger=yes`; `sudo loginctl enable-linger "$USER"` turns it on). Otherwise it stays `stopped` or `silent` until someone logs in and starts it.
- **Mac, pairing script**: the tunnel is a LaunchAgent, which also starts only at login.
- **Linux, pairing script**: the tunnel is a systemd user service that starts at boot with no login when the account has lingering on. The script turns lingering on where it may; where it could not, it printed "The tunnel runs only while <user> is logged in". Without systemd it is an `@reboot` line in the account's crontab.
- **Windows**: if the machine stays away after Windows restarts, have the user open WSL, then check the tunnel as on Linux.

## Commands on the machine

**Mac with Remote control**, pasted into Terminal:

```sh
APP="<app name>"
H="/Applications/$APP.app/Contents/MacOS/langalpha-helper"
D="$HOME/Library/Application Support/$APP/helper"
"$H" status --dir "$D"
"$H" doctor --dir "$D"
```

- `<app name>` is the desktop app's name as the Applications folder shows it, without `.app`; with the app outside Applications, use its path in `H`. The log is `~/Library/Logs/<app name>/helper.log`.
- `status`, Helper line "not running": Remote control is paused or macOS does not allow it. The app's menu, Remote Control, Resume Remote Control; if macOS asks, System Settings, General, Login Items, allow the app in the background. Pause then Resume restarts a running helper.
- `status`, Tunnel line "refused by the gateway" or "removed by the deployment": see "Pairing again". "not paired": turn Remote control on again in the app.
- `doctor` prints ✓ or ✗, the check's name and, for a failure, its kind (see "Checks").

**Linux helper**: the helper installs no service itself; the person pairs it once and runs it under a systemd user service of their own, called `<unit>` here.

```sh
D="~/<folder>"
langalpha-helper pair <url> --dir "$D"   # <url> is the pairing command's URL, ending in /script
langalpha-helper run --dir "$D"          # what the service runs
langalpha-helper status --dir "$D"
langalpha-helper doctor --dir "$D"
```

- `--dir` takes a leading `~`. With no terminal, `run` writes its log to `helper.log` in the folder, unless `--log` names another file.
- `systemctl --user status <unit>`, `systemctl --user restart <unit>`, and `journalctl --user -u <unit>` for what the service manager saw. `loginctl` for lingering as in "After a restart".
- `doctor`'s `service` check fails `missing` when the helper was started by hand and passes when systemd started it. Keep awake does not apply: the setting is offered only on a Mac.

**Pairing script**: the tunnel lives in `~/.langalpha/tunnel-<id>/` (`ls ~/.langalpha` shows `<id>`), and every try is logged in its `tunnel.log`.

- Linux: `systemctl --user status langalpha-tunnel-<id>`, and `systemctl --user restart langalpha-tunnel-<id>` to restart it. `loginctl show-user "$USER" -p Linger` must print `Linger=yes` for it to run without a login; `sudo loginctl enable-linger "$USER"` turns that on.
- Linux without systemd: `crontab -l` should list the tunnel's `run.sh` under `@reboot`. Start it now with `nohup /bin/sh ~/.langalpha/tunnel-<id>/run.sh >/dev/null 2>&1 &`.
- Mac: `launchctl print gui/$(id -u)/ai.langalpha.tunnel-<id>`, and `launchctl kickstart -k gui/$(id -u)/ai.langalpha.tunnel-<id>` to restart it.
- "Permission denied" lines in `tunnel.log`: the tunnel was removed or replaced; see "Pairing again". Timeouts or refusals: the network, as for `tcp_gateway` below.
- The tunnel reaches the machine's own SSH server, which must be running. `start_failure.code` `refused` means the tunnel is up but the SSH server turned the login away: on a Mac, Remote Login in System Settings, General, Sharing; on Linux, start `sshd`.

## Checks

The same checks appear in `health.detail.checks`, in Get diagnostics and in `doctor`. A check that needs an earlier one to pass is left out when it failed, so a blocked port shows as `tcp_gateway` alone.

| Check | The user sees | Failure | The user's step |
|---|---|---|---|
| `dns_gateway` | Connection server's address | `dns`, `timed_out` | The network cannot look up the connection server. Check the machine is online, turn off any VPN, or try another network. |
| `tcp_gateway` | Connection server | `timed_out`, `refused`, `reset` | The network blocks outgoing connections to the port `doctor` prints beside it, as office, school and hotel networks and some VPNs do. Try a phone hotspot to confirm, then use another network or ask its admin to allow that port. |
| `https_api` | `<product>`'s server | `dns`, `timed_out`, `refused`, `reset` | As for `tcp_gateway`, for HTTPS. |
| | | `tls` | Something on the network intercepts HTTPS, or the clock is wrong (see `clock`). Try another network. |
| | | `http_NNN` | A 5xx is the platform's side: wait, and tell the user so. Any other code comes from the network, often a sign-in page: open a browser on the machine and sign in to the network. |
| `gateway_host_key` | Connection server's key | `mismatch` | Something on the network intercepts the connection. Try another network; if the mismatch stays everywhere, pair again. |
| | | `timed_out`, `reset`, `refused` | As for `tcp_gateway`. |
| `clock` | Clock | `skew` | Set the time automatically: on a Mac, System Settings, General, Date & Time; on Linux, `sudo timedatectl set-ntp true`. Over 5 minutes off, the machine's failure reports are refused, so it reads `silent` instead of its reason. |
| `service` | Helper service | `missing` | No helper runs for the folder, or it was started by hand and nothing restarts it. On a Mac, Resume Remote Control as above; on a Linux helper, run it under the systemd user service. |
| `sftp` | File transfer | `missing` | Copying files to and from the machine fails, not the connection. Install `openssh-sftp-server` or `openssh-server`. |
| `xvfb` | Screen for the browser | `missing` | Linux only: the agent's browser runs headless, where Google sign-in fails. Install `xvfb`. |

## Pairing again

- Paired elsewhere, `auth_failed` (our key is no longer authorized) and `host_key_mismatch` (the machine was reinstalled): the computer offers Reconnect… on its card in Computers and in its details. For a script or direct machine it shows a command the user runs on the machine as the named account. For a Mac, the user opens the desktop app on that Mac and chooses Reconnect… there. Reconnecting a machine paired elsewhere takes it from the other account.
- Reconnect… appears only for those failures, so for `removed`, or a script tunnel whose folder is gone, the user has no pairing command for this computer. Say so plainly. Removing the computer also deletes its workspaces, so offer it only if the user asks how to start over.
