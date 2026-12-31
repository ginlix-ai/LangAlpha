# The User's Own Machines

A computer the user brings is one of four kinds, told apart by the `ssh` object (`os` is `uname -s`) in `la computers list --json`:

| `ssh` | Kind | How it connects |
|---|---|---|
| `tunnel: false` | Dialed directly | The platform logs in to its SSH server at its address each time it is used. |
| `tunnel: true`, `helper: false` | Pairing script's tunnel | A loop the pairing script installed holds a connection out to the platform, which reaches the machine's own SSH server through it. |
| `helper: true`, `os: "Darwin"` | Mac with Remote control | `langalpha-helper`, inside the desktop app, holds the tunnel. |
| `helper: true`, `os: "Linux"` | Linux helper | The same `langalpha-helper` binary, run by a systemd user service that the app's command sets up, or the person's own. |

The server treats a machine as a Mac under Remote control only when both `helper: true` and `os: "Darwin"` hold. A Windows PC is a Linux helper in WSL: `distro` starts with `Windows`, and "On a Windows PC" below says what the app's command set up there.

You cannot run anything on a machine that is not connected. Read its state from where you run, tell the user what is wrong, and give them the commands to run on it one step at a time, asking what each printed.

## On a Windows PC

The app's PowerShell command runs the Linux helper in a Linux environment it adds, named after the product, or in a WSL distribution the user picked. As the agent there:

- `/mnt/c`, `/mnt/d` and so on are the PC's drives, with the user's own access: `/mnt/c/Users/<name>` holds Documents, Desktop and Downloads. Work on many small files is much faster in the workspace than there.
- Windows programs run by name from the product's own environment (`powershell.exe -NoProfile -Command '…'`), as the user's account and not as administrator. In a distribution of the user's own, give the full path, `/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe`; there it can run as administrator, if that is how the distribution was first started. `wslpath -w <path>` gives a path as Windows takes it.
- In the product's own environment the account is `agent`, with `sudo` and no password.

For the user:

- On a PC without WSL the command offers to install it. After the restart that takes, they need a new command from the app.
- Workspaces are in the environment, not on `C:`. In the product's own one, "<environment> workspaces" in the Start menu opens `\\wsl$\<environment>\home\agent\langalpha`, where they are unless the user picked another folder.
- "Fix <product>" in the Start menu checks what the connection needs (WSL, the environment, the task that keeps it running, the helper) and starts again what stopped. It deletes nothing, and says when the PC needs a restart or a new command. The app opens it from Reconnect… in a browser on that PC, and Windows shows a notification that opens it when the product's own environment does not start.
- To remove it: Settings, Apps, Installed apps, "<product> on this PC". It offers to copy the workspaces to the user's folder first, since deleting the product's environment deletes them. A distribution of the user's own stays, with its workspaces.

## Reading why

- `la computers list`: the `connection` column holds the reason and since when (UTC), `paired elsewhere`, `connected` or `disconnected`. It is empty for a machine dialed directly.
- `la computers list --json`, under `ssh`: `tunnel_connected`, `paired_elsewhere`, `helper_outdated`, and `health`: `reason`, `since`, `helper_version`, `crashes_24h`, and `detail`, which holds the `checks` of the machine's last failure report, `last_error` and `attempts`. The computer's `start_failure` (`code`, `message`, `remedy`) says why its last start or use failed.
- The user sees the same in the computer's details (Settings, Computers, then the computer), Connection section. On a connected machine whose helper has said hello (`helper_version` is set), a Mac or a Linux helper, Get diagnostics there runs the checks below, and "Include recent log lines" adds the helper's log.

A tunneled machine comes back by itself once its tunnel is up; nobody needs to start it. A machine dialed directly is tried again the next time it is used.

A message the user sends in the app while its machine is away waits up to a day and runs by itself once the machine is back; a task cut off partway pauses and goes on the same way. Under the chat the user can instead have it answered without the machine, carry on from the backup on a cloud computer, or cancel. A message from a chat app is tried for a minute, then fails.

## Reasons

| `health.reason` | The user sees | Heals by itself | The user's step |
|---|---|---|---|
| `asleep` | Asleep | Reconnects when it wakes. | Wake it. On a Mac, turn on "Keep awake on power" in the Connection section so it stays awake while plugged in; closing the lid still sleeps it unless a display is attached. |
| `shut_down` | Shut down | Reconnects once it starts. | Turn it on. On WSL, WSL stopping while Windows stays on reads the same; see "After a restart". |
| `stopped` | Helper stopped | A helper restarted by its service is back within seconds. | On a Mac: it restarted or shut down, or Remote control was paused or turned off in Login Items. On a Linux helper: its service was stopped (a system shutdown reads `shut_down` instead); `systemctl --user start <unit>` brings it back within seconds; if it does not, or the helper is broken or gone, Reconnect… installs it again ("Pairing again"). See "After a restart", then "Commands on the machine". |
| `updating` | Updating | Back within seconds; after 5 minutes it reads `silent`. | Nothing. |
| `removed` | Helper removed | No. | Pair the machine again ("Pairing again"). |
| `blocked` | Blocked | Keeps trying, and reports every 10 minutes. | The machine is on but its network does not let it reach the connection server. Go through the failed `checks`. |
| `failing` | Can't connect | Keeps trying, and reports every 10 minutes. | Go through the failed `checks` and `last_error`. With every check passing, have the user restart the helper (on a Mac, Pause then Resume Remote Control; on a Linux helper, restart its systemd unit) and update the app or, on Linux, the helper binary. |
| `silent` | Offline | Reconnects once it is on and online. | No word for 15 minutes: it is off, asleep, offline, or its helper or tunnel is not running. Have the user check that it is on and online, then run `status` on a Mac, or use Reconnect… for a Linux helper or a script's tunnel ("Pairing again"). A Linux helper says nothing before the system sleeps, so a sleeping machine reads `silent`. A machine whose network blocks the connection server and the API alike also reads `silent`: its `status` shows `Report failed`, and `doctor` fails `tcp_gateway` and `https_api`. |

- `paired_elsewhere` true: the machine was paired again, with another account or server. See "Pairing again".
- `helper_outdated` true: the helper on that machine is out of date, and the computer says so. Its helper cannot say why it disconnects, keep the Mac awake or run diagnostics. On a Mac the user updates the app: the app's menu (named after the app, beside the Apple menu), Check for Updates…. On Linux see "Updating a Linux helper".
- `crashes_24h` above 0: the helper ended unexpectedly that many times in the last day and restarted itself; a machine losing power is not counted. The computer shows a note about it only above 3. If it keeps rising, have the user update the app (on Linux, the helper binary) and read you the end of the helper's log.
- A tunnel from the pairing script reports nothing about itself, so it shows only `silent`, `connected` or `disconnected`.

## Updating a Linux helper

`helper_newer` under `ssh` names a version newer than the machine's; null means it is current or not known. `helper_install` says who updates it:

- `standalone`: the platform does, while the machine is idle, unless the user turned automatic updates off in the Connection section (`helper_auto_update` false). It disconnects for a few seconds. `helper_update_failed` true: the new version did not run or connect, so the machine stays on the one before; tried again once a day. `journalctl --user -u 'langalpha-helper-*-update.service'` on the machine says more.
- `package`: APT, on its own where the machine has unattended-upgrades on and the package is newer than 0.6.2-454.1. By hand: `sudo apt update && sudo apt install --only-upgrade langalpha-helper`.
- null: not looked at yet, or run by hand; the user replaces the binary and restarts its service.

## A Python update on hold

`runtime_note` under `ssh` says an update of the computer's Python environment did not install, so it runs on the one it had, with everything the user added. That one still starts, though what a held repair was meant to mend is still there. It is tried again at the first start a day later, at a new release, or at once when the user repairs the installation from the computer's details, which restarts every workspace on it.

- `kind` `packages`: the `packages` the user added do not go with the new versions; `reason` names the conflict. Upgrade them to a version that does, or remove them if the user no longer needs them, then repair.
- `space`: the disk needs the room `reason` names. Old archives in `~/.langalpha/downloads` can go; they download again if needed.
- `other`: `reason` holds what is known. A repair shows whether it lasts.

## Python would not install

`start_failure` with `code` `install_failed`: the machine was reached, but the Python its agent runs on could not be set up. `message` says why:

- Couldn't download from a named server: `curl -I https://<server>` on the machine shows whether its network blocks it. For pypi.org, a mirror's `https://` address in `~/.langalpha/python-index` is used in its place.
- Python couldn't be installed and needs write access: `ls -ld ~/.langalpha ~/.langalpha/python` on the machine shows who owns the folders. They must belong to the user's account.
- Security software may be blocking Python: a new copy was downloaded and did not run. The user allows `~/.langalpha` in that software.
- Setting up Python didn't finish: no cause is known. Have the user start it once more; if it fails the same way, move the workspaces.

With the cause gone, the user starts it again from the failed message or from the computer's page. Sending work to the computer also tries. A tunneled machine is tried again by itself, at least once an hour while it is connected.

A message sent to this machine does not wait: it fails with the same reason, as does one that waited for the machine to come back.

To go on without that machine, the user moves all of it from Manage computer on the computer's page, to a computer they have or a new cloud one, or moves its workspaces one at a time from that page when they have another computer, or restores the workspace on a cloud computer from the failed message. Files can't be copied off a computer that can't start, so a workspace is restored from its last backup, which needs file backup on.

## Code fails on a computer that starts

A start notices only a Python that will not run. When a standard library or preinstalled package fails to import with an error that is not from your code, have the user run the installation check in the computer's details, which reads the standard library that is there and compares the preinstalled packages with their recorded files, so a standard library file that is gone can pass it. The repair offered there downloads Python and the preinstalled packages again and carries over the packages the user added, except that where the old Python no longer runs, one that cannot be installed again is left out; the old environment is then kept in `~/.langalpha/runtime`, in a folder with `.unreadable.` in its name. It restarts every workspace on the computer.

## After a restart

- **Mac with Remote control**: the helper is a login item, so it runs only once the macOS account that turned Remote control on logs in. FileVault always stops a restart at the login window, so a Mac that restarted unattended, for an update or after a power cut, stays `stopped` until someone logs in there. It reconnects once someone logs in on the Mac and Remote control is on. Quitting the app does not stop it.
- **Linux helper**: runs at boot only if the person's systemd user service for `run --dir <folder>` is enabled and the account has lingering on (`loginctl show-user "$USER" -p Linger` must print `Linger=yes`; `sudo loginctl enable-linger "$USER"` turns it on). Otherwise it stays `stopped` or `silent` until someone logs in and starts it.
- **Mac, pairing script**: the tunnel is a LaunchAgent, which also starts only at login.
- **Linux, pairing script**: the tunnel is a systemd user service that starts at boot with no login when the account has lingering on. The script turns lingering on where it may; where it could not, it printed "The tunnel runs only while <user> is logged in". Without systemd it is an `@reboot` line in the account's crontab.
- **Windows, connected by the app's PowerShell command**: a scheduled task holds the environment open, so it is back within a minute of the user signing in to Windows, or of WSL stopping, and the product's own environment most often within seconds. Nobody signed in, or the PC asleep or off, and it is away. In PowerShell, `Get-ScheduledTask 'langalpha-tunnel-*' | Format-List TaskName, State, Description` should show one `Running`; "Fix <product>" in the Start menu starts it, or makes it again where it was turned off or deleted. While the PC is connected, Check installation in the computer's details shows this as Automatic start, and turns it back on.
- **Windows, connected by the Linux command inside WSL**: Reconnect… with the Windows command sets up that task. Without it, lingering and an enabled service are not enough. WSL does not start at Windows boot or sign-in by itself; something has to launch it. It also stops a distribution about 15 seconds after its last WSL process ends, as when the last WSL terminal closes, and systemd services, the helper's or the script's, do not keep it running. So the machine stays away after a restart, and goes away again once the user closes WSL, until they keep WSL running:
  - Check in PowerShell: `wsl.exe -l -v` shows the distribution's STATE as `Running`, and `Get-ScheduledTask | Where-Object { $_.Actions.Execute -match 'wsl' }` lists any task that starts it.
  - Make one, in PowerShell run as administrator. It starts WSL at boot without a sign-in and keeps a process in it (add `-d <distro>` to the argument for a distribution other than the default):

    ```powershell
    $a = New-ScheduledTaskAction -Execute "wsl.exe" -Argument "-e sleep infinity"
    $t = New-ScheduledTaskTrigger -AtStartup
    $p = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType S4U
    $s = New-ScheduledTaskSettingsSet -ExecutionTimeLimit 0 -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    Register-ScheduledTask -TaskName "Keep WSL running" -Action $a -Trigger $t -Principal $p -Settings $s
    ```

  - Inside WSL, lingering and the enabled service still apply, as for Linux above. Windows asleep suspends WSL with it, which reads `silent`.

## Commands on the machine

**Mac with Remote control**, pasted into Terminal:

```sh
cd "/Applications/<app name>.app/Contents"
D=$(plutil -extract ProgramArguments.3 raw Library/LaunchAgents/*.plist)
L=$(plutil -extract ProgramArguments.5 raw Library/LaunchAgents/*.plist)
MacOS/langalpha-helper status --dir "$D"
MacOS/langalpha-helper doctor --dir "$D"
tail -n 50 "$HOME${L#\~}"
```

- `<app name>` is the desktop app's name as the Applications folder shows it, without `.app`; with the app outside Applications, `cd` to its own `Contents`. `D` is the helper's folder and `L` its log, which can be named differently from the app; both start with `~`, which `--dir` takes.
- While the app is open it restarts a helper that is gone by itself, three times at most, and the user can restart it from Settings, Computers (Restart).
- `status`, Helper line "not running": Remote control is paused, macOS does not allow it, or the helper stopped with the app closed. Open the app, then its menu, Remote Control, Resume Remote Control, or Restart as above; if macOS asks, System Settings, General, Login Items, allow the app in the background. Pause then Resume also restarts a running helper.
- `status`, Tunnel line "refused by the gateway" or "removed by the deployment": see "Pairing again". "not paired": turn Remote control on again in the app.
- `doctor` prints ✓ or ✗, the check's name and, for a failure, its kind (see "Checks").

**Linux helper**: it runs under a systemd user service, called `<unit>` here: `langalpha-helper-tunnel-<id>` from the app's command, whose folder is `~/.langalpha/helpers/tunnel-<id>/state` and whose program is `current/langalpha-helper` beside it, or whatever they named one set up by hand. The folder (`<folder>`) is the one after `--dir`, not the computer's FOLDER, where workspaces go. Find both first:

```sh
ps -o uunit=,args= -C langalpha-helper                     # a running helper: its unit, its path and --dir
grep -H langalpha-helper ~/.config/systemd/user/*.service   # when none runs
```

Use the path these print where `langalpha-helper` is not on `PATH`.

```sh
D="<folder>"        # the path after --dir above, whole; ~ as $HOME, a relative one from home
langalpha-helper status --dir "$D"
langalpha-helper doctor --dir "$D"
langalpha-helper run --dir "$D"          # what the service runs
```

- `--dir` takes a leading `~`. With no terminal, `run` writes its log to `helper.log` in the folder, unless `--log` names another file.
- `systemctl --user status <unit>`, `systemctl --user restart <unit>`, and `journalctl --user -u <unit>` for what the service manager saw. `loginctl` for lingering as in "After a restart".
- `status`, Helper line "not running": `systemctl --user start <unit>`. Tunnel line "removed by the deployment" or "refused by the gateway": the computer was removed or replaced; see "Pairing again". "failing since", with the last error: go through `doctor`. Report line "failed": `http_401`, the deployment no longer knows this tunnel's key, so see "Pairing again"; `http_400`, most often the machine's clock more than 5 minutes off, which `doctor`'s `clock` check confirms; an `http_3xx`, something on the way (a proxy, a captive portal) redirected it, which the helper never follows; another `http_` status, the API answered but could not take it, which is the deployment's trouble, not the machine's; any other reason, the machine cannot reach the API either.
- The `service` check fails `missing` when no helper serves the folder, and when one does but was started by hand, alike in `doctor`, the app's diagnostics and the helper's failure reports. It passes only for a helper that is its unit's own process (`ExecStart` runs it directly); one started from a shell inside another service (cron, a terminal server) reads as started by hand. A helper older than this check passes it: it writes no `supervised=` line to the folder's `state`, and its own diagnostics answer by its old rule; updating the helper makes the check exact. Keep awake does not apply: the setting is offered only on a Mac.
- Pairing, first time or again: a helper serving the folder pairs when a `pairing` file appears in it, as the app on a Mac asks, and takes it within a second. The app's own command does this and installs the helper first; by hand, `<url>` is `<server>/api/v1/computers/ssh/pairings/<code>/script`, with the server and code from the command the app shows. A request counts its 80 seconds from when it was written, so a helper must already serve the folder: the service on a re-pairing, or for a first pairing the service set up below (it waits for a pairing) or `run` in another terminal, either of which creates the folder. Nothing is stopped meanwhile, and every helper version reads the file. `printf` is a shell builtin, so the URL, which holds the pairing's token, never sits in a process's arguments, where every account on the machine could read it; the folder is the helper's account's alone. `Paired` in the helper's log, and the app's dialog moving on, say it took.

  ```sh
  systemctl --user start <unit>      # or: langalpha-helper run --dir "$D"
  (cd "$D" && printf 'url=%s\nid=manual\n' '<url>' > pairing.new && mv pairing.new pairing)
  ```

- A service for it, if the person has none (`mkdir -p ~/.config/systemd/user`, the unit in `~/.config/systemd/user/langalpha-helper.service`, then `systemctl --user daemon-reload` and `systemctl --user enable --now langalpha-helper`, after stopping a `run` started by hand with Ctrl-C, since the service refuses a folder another helper serves). `KillMode=process` keeps the agent's running commands through a helper restart, as `sshd`'s own service does: each runs detached, its output in a log file, so the helper's pipes closing does not end it. So `ExecStart` must run the helper itself, not through `sh -c` or a script: a restart would stop only the shell, and the new helper would refuse the folder the old one still serves:

  ```ini
  [Unit]
  Description=langalpha-helper
  After=network-online.target

  [Service]
  ExecStart="/path/to/langalpha-helper" run --dir "%h/<folder under home>"
  Restart=always
  RestartSec=5
  KillMode=process

  [Install]
  WantedBy=default.target
  ```

**Pairing script**: the tunnel lives in `~/.langalpha/tunnel-<id>/` (`ls ~/.langalpha` shows `<id>`), and every try is logged in its `tunnel.log`.

- Linux: `systemctl --user status langalpha-tunnel-<id>`, and `systemctl --user restart langalpha-tunnel-<id>` to restart it. `loginctl show-user "$USER" -p Linger` must print `Linger=yes` for it to run without a login; `sudo loginctl enable-linger "$USER"` turns that on.
- Linux without systemd: `crontab -l` should list the tunnel's `run.sh` under `@reboot`. Start it now with `nohup /bin/sh ~/.langalpha/tunnel-<id>/run.sh >/dev/null 2>&1 &`.
- Mac: `launchctl print gui/$(id -u)/ai.langalpha.tunnel-<id>`, and `launchctl kickstart -k gui/$(id -u)/ai.langalpha.tunnel-<id>` to restart it.
- "Permission denied" lines in `tunnel.log`: the tunnel was removed or replaced; see "Pairing again". Timeouts or refusals: the network, as for `tcp_gateway` below.
- The tunnel reaches the machine's own SSH server, which must be running. `start_failure.code` `refused` means the tunnel is up but the SSH server turned the login away: on a Mac, Remote Login in System Settings, General, Sharing; on Linux, start `sshd`.

## Checks

The same checks appear in `health.detail.checks`, in Get diagnostics and in `doctor`. A check that needs an earlier one to pass is left out when it failed, so a blocked port shows as `tcp_gateway`, with `wss_gateway` beside it where the machine also tried port 443.

| Check | The user sees | Failure | The user's step |
|---|---|---|---|
| `dns_gateway` | Connection server's address | `dns`, `timed_out` | The network cannot look up the connection server. Check the machine is online, turn off any VPN, or try another network. |
| `tcp_gateway` | Connection server | `timed_out`, `refused`, `reset` | The network blocks outgoing connections to the port `doctor` prints beside it, as office, school and hotel networks and some VPNs do. Try a phone hotspot to confirm, then use another network or ask its admin to allow that port. On WSL, Windows' firewall and VPN apply too: `Test-NetConnection <host> -Port <port>` in PowerShell, with what `doctor` printed, tells Windows' network from WSL's. |
| `wss_gateway` | Connection over port 443 | `dns`, `timed_out`, `refused` | The way tried when direct SSH fails, shown only when it failed too. As for `tcp_gateway`, for port 443. |
| | | `tls`, `http_NNN` | As for `https_api`. |
| | | `reset`, `stalled` | The connection server answered but is busy or stuck, which is the platform's side: wait, and tell the user so. |
| `https_api` | `<product>`'s server | `dns`, `timed_out`, `refused`, `reset` | As for `tcp_gateway`, for HTTPS. |
| | | `tls` | Something on the network intercepts HTTPS, or the clock is wrong (see `clock`). Try another network. |
| | | `http_NNN` | A 5xx is the platform's side: wait, and tell the user so. Any other code comes from the network, often a sign-in page: open a browser on the machine and sign in to the network. |
| `gateway_host_key` | Connection server's key | `mismatch` | Something on the network intercepts the connection. Try another network; if the mismatch stays everywhere, pair again. |
| | | `timed_out`, `reset`, `refused` | As for `tcp_gateway`. |
| `clock` | Clock | `skew` | Set the time automatically: on a Mac, System Settings, General, Date & Time; on Linux, `sudo timedatectl set-ntp true`. Over 5 minutes off, the machine's failure reports are refused, so it reads `silent` instead of its reason. |
| `service` | Helper service | `missing` | No helper runs for the folder, or it was started by hand and nothing restarts it. On a Mac, Resume Remote Control as above; on a Linux helper, run it under the systemd user service, its `ExecStart` running the helper itself. |
| `sftp` | File transfer | `missing` | Copying files to and from the machine fails, not the connection. Install `openssh-sftp-server` or `openssh-server`. |
| `xvfb` | Screen for the browser | `missing` | Linux only: the agent's browser runs headless, where Google sign-in fails. Install `xvfb`. |

## Pairing again

- The computer offers Reconnect… on its card in Computers and in its details whenever it is offline (a Mac under Remote control excepted, which its own app brings back), and also when it is paired elsewhere, on `auth_failed` (our key is no longer authorized) and on `host_key_mismatch` (the machine was reinstalled). It keeps the computer, its folder and its workspaces.
- For a Windows PC that went offline it first offers "Fix <product>" (see "On a Windows PC"). "Use a command" there shows one for PowerShell, which finds the environment that holds the computer and repairs it, or sets up a new one if it is gone or no longer starts, leaving that one and its files on the PC.
- For a Linux helper it shows one command to run on the machine as the named account, `LANGALPHA_CODE=<code> npx langalpha@latest connect --server <url>`, or a script where the machine has no Node.js. It installs or repairs the helper and pairs it again, whether the helper is stopped, broken or deleted, needs no `sudo`, and works for 15 minutes. The user then confirms in the dialog. For a script or direct machine it shows the pairing script's command, run the same way.
- For a Mac, the user opens the desktop app on that Mac and chooses Reconnect… there.
- A server that offers no helper to install shows two steps instead, with that pairing's URL filled in: `systemctl --user start langalpha-helper`, then a command that leaves a `pairing` request in `<folder>`, as in "Pairing, first time or again".
- On a machine that holds nothing of the computer, as after its system was reinstalled, the dialog asks before moving the computer there. With file backup on, workspace files come back from their last backup; anything never backed up is lost with the old system.
- Reconnecting a machine paired elsewhere takes it from the other account, whose computer goes offline.
- The Linux helper's command asks before replacing a pairing that is in use: any, when it came from New computer; that of another of the user's computers or of another account, when it came from Reconnect…. The Windows command asks too. The Linux script cannot ask: it leaves that pairing and prints how to replace it. A helper that is not running is repaired first and keeps that pairing.
- If the command failed or was interrupted, the user runs the same one again; where that is refused, one copied anew from the app.
