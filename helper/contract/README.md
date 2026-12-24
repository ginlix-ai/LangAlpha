# The folder's files, by example

The desktop app and the helper talk through three files in the helper's
folder: `pairing`, which the app writes to ask for a pairing; `state`, which
the helper writes and the app reads; and `machine`, the hardware UUID of the
Mac the helper made its keys on, which the app checks before it believes
`state`. These are examples of each, exactly as written.
The helper's tests (`src/tests.rs`) and the desktop's
(`desktop/test/remote-control.test.js`) both read them, so a change to either
side's format fails the other side's tests too.

# The control channel and the report, by example

Once its tunnel's forward is up, the helper opens one session on the same
gateway login and asks for the subsystem `langalpha-control`. Both sides then
write one JSON object per line. `control-from-helper` and
`control-from-gateway` hold an example of every message each side sends; the
helper's tests and the gateway's (`tests/unit/server/ssh_gateway/`) both read
them, so neither side can drift alone.

- A message of a type the reader doesn't know is ignored, so either side can
  add one before the other understands it. A line over 64 KiB ends the
  channel.
- The gateway allows one control session per login, and only after the
  forward. A gateway that refuses it leaves the tunnel as it was: the helper
  goes on without control.
- `hello` comes first on every connect, then `state` whenever it changes.
  `state.transport` identifies the route selected for this login. It is
  `2022` for direct SSH even on a custom port, or `443` for secure WebSocket.
  `last_run` is `clean`, `unclean` (the previous run left its marker and
  didn't stop cleanly), `lost` (it left its marker in an earlier boot: the
  machine went down with it running) or `first`; `last_run_detail` carries a
  panic message when there was one, and never comes with `lost`. `slept_s` is how long the machine was announced asleep
  before this connect, or null.
- `sleeping` and `stopping` come just before the helper closes the tunnel on
  purpose. The gateway answers each with `ack` and records the cause, so the
  disconnect that follows reads as announced rather than lost. `stopping`'s
  cause is `shutdown`, `stopped`, `update` or `uninstall`. A Mac's shutdown
  says `stopped`: macOS stops the helper before it says why, so `shutdown`
  comes only from a system that does, as systemd does.
- `collect` asks for `diagnostics`, which answers with the same `id`. Each
  check is a fixed name, `ok`, and when not ok a fixed `failure` kind, never
  free text, so the checks can travel with every failure report. When both
  routes to the gateway fail, `dns_gateway` or `tcp_gateway` says what direct
  SSH failed with and `wss_gateway` what the WebSocket did. `log_tail`
  is sent only when `collect` asked for logs, which only the machine's owner
  can ask for.
- `settings` carries the machine's choices the helper acts on. A setting
  absent from it is left as it was; `keep_awake` is absent until the owner
  chooses. The gateway sends it after every `hello` and whenever the owner
  changes a choice, with `api`, the deployment's API as the pairing's URL
  names it, when the deployment has one a machine elsewhere can reach; the
  helper keeps that in `paired` when it differs, so a helper paired before
  it kept one can still send a `report`. It also carries the WebSocket route
  the deployment offers, in the words a pairing's answer uses:
  `gateway_wss_host` for a separate host, or `gateway_wss` for the gateway's
  own. The helper keeps it in `paired` and falls back to it from its next
  login, the tunnel that is up left alone. With no offer neither is sent and
  the helper keeps the route it has, so a gateway missing the setting takes
  nothing away.
- `removed` comes just before the gateway closes a tunnel whose computer was
  removed. The helper then stops rather than connect again, keeps that across
  restarts until it is paired again, and no longer keeps the machine awake.

The gateway's tests hold both files to the code both ways: every message the
gateway sends has the shape of one of `control-from-gateway`'s lines and each
of those lines is one it sends, and every type in `control-from-helper` is one
it acts on.

`report` is what the helper sends to the deployment's API, not the gateway,
when its tunnel has failed for 2 minutes, and then at most every 10 minutes
while it keeps failing. It signs the tunnel id, the Unix timestamp and the
body's SHA-256, joined by newlines with none after the last, with the
tunnel's own key, which the server checks against `ssh_tunnels.public_key`.
The signature is as SSH encodes it for the key's type: an Ed25519 key's 64
raw bytes, or for the P-384 key a helper makes now, ECDSA's `r` and `s` as
two mpints. The server refuses a timestamp more than 5 minutes off, and a
second report within a minute (429). The body's checks are the same as in
`diagnostics`; it never carries log lines.

## Linux system inventory

On Linux a helper can advertise `"inventory_v1":true` in its control
`hello`. The gateway sends `inventory_v1` with a fresh random UUID as
the `id` on each delivery. The helper answers on the same channel with the
same type and ID. The operation accepts no commands.

As with diagnostics, the helper trusts its paired gateway to request this
fixed check. The gateway can read system tool paths, versions and status
without a separate SSH client login. The backend authorizes the reader
and the gateway checks for a pending request. The helper does not verify
a separate user credential. This trust covers read-only inventory only.
It grants no permission to install or change packages.

The helper puts the exact UTF-8 inventory JSON in the `report` string.
It signs three lines with its SSH **host key**. The lines are
`langalpha-inventory-v1`, the ID and the lowercase hex SHA-256 of the
report bytes, with no trailing newline. The `signature` uses standard
base64 of the SSH signature bytes described above. A failed probe sends
a null report and signature. [The example host key](inventory-host.pub)
verifies the [example reply](control-from-helper).

The backend checks the owner's machine policy first. Concurrent requests
share one in-flight probe per tunnel. The gateway rechecks pending work on
reconnect. It matches the reply to the challenge and checks the selected
login under the tunnel row lock. That check is the acceptance point.
A login change while the commit is in flight does not revoke the snapshot.
Each reader verifies the signature against its own computer's pinned host
key. A probe has 12 seconds to answer.
A new delivery supersedes an expired probe. Each new check after completion
starts a fresh probe. The tunnel retains the last completed result while
the next probe runs, so a delayed reader can get that result or a newer one.
Each reader must still own a running Linux helper computer on that tunnel.
A change of owner, tunnel or host key invalidates that reader alone.

The backend uses the SSH subsystem if the helper lacks the capability
or the tunnel row stays locked for half a second. It confirms the reader's
ownership, tunnel and host key before falling back. On a live forward,
waiting checks switch to SSH if control disappears, the forward reconnects
without a new hello, or their own probe expires. A later probe cannot
extend an earlier reader's deadline. A stale heartbeat alone does not
rule out SSH. A recorded disconnect still ends an expired check.

A reader that receives a failed probe or cannot verify the shared reply
discards it and tries the subsystem over its own host-key-pinned SSH
connection. Readers with a valid signature need no extra request.

An authenticated SSH session can request the `langalpha-inventory-v1`
subsystem without arguments. Success returns one UTF-8 JSON document on
stdout, exit status 0 and EOF. See [inventory.json](../../web/src/lib/__tests__/__fixtures__/inventory.json).
A helper that refuses the subsystem does not offer this capability. A
timeout, nonzero exit or malformed response is a failed check. The backend
limits the reply to 16 KiB and waits up to 15 seconds per attempt.

Version 1 returns each of the eight example program names exactly once.
`ready` means the program answered its startup probe. For Xvfb that means
it opened a display. `missing` means no file at the checked system path
and `failed` means the file was present but the probe failed. Package
and version come from dpkg when available. The `apt` flag indicates
apt-get and dpkg-query are present. It conveys no permission to install.
The UI derives suggested commands from a fixed map. No response field is
executed. Add a new subsystem version for incompatible changes.

## Linux package preparation

The backend opens the SSH subsystem `langalpha-prepare-v1` using the
computer's authenticated login. This operation only builds a Python
environment. The backend still stages release files and controls activation.
The helper runs as the login user and invokes its embedded installer with
the current managed Python. The installer uses local files only. Before
sending a plan, the backend checks that Python can start and import the
installer's standard library modules. If the check fails, the backend
uses the existing bootstrap with staged release files.

For selections that include Browsing, the deployment setting
`sandbox.ssh.helper_prepare_browsing` defaults to false. When enabled,
the backend requests `langalpha-prepare-v2` with `private_links=true`.
A v1 helper would ignore this field and can run out of space making a second copy of the
unpacked wheels. Helper 0.5 requires this flag for v2 and rejects it on
v1. A subsystem refusal keeps this selection on the original bootstrap.
The helper uses a temporary uv cache inside the private build directory
and hardlinks from it to the venv. It discards the cache before verification.
It never links the venv to a shared wheel store or another runtime.

Here `target` identifies the Python stage alone. The helper may also reuse
a stage a sibling finished while this request was in flight. In that case
both the final recipe (`ready`) and launcher layer (`browsers`) must match.
After a matching receipt, the backend takes the bootstrap lock again, checks the active ID and stamp,
the exact candidate pin, repair and carry markers and the package layer,
then installs the same Playwright launchers as the bootstrap. Only that
step writes the final recipe stamp. Before reporting success, the backend
checks whether the computer can carry its installed browsers into the
candidate without replacing a live sibling's launcher. A conflict requests
a retry while the computer stays running. After a missed bootstrap join,
v2 sends `reuse_finished=false` so the helper skips finished runtimes and
can still share a Python-only stage.

A lost reply leaves a reusable Python
stage. Reuse also requires the matching package layer. A damaged record
forces a rebuild on the next request. A launcher failure keeps the old
runtime active. The backend never starts a second installer after the
helper accepts the request. This path does not install Chrome, system
packages or the browser engine.

The request starts with the 32 lowercase hex characters of the computer's
runtime ID and a newline. Up to 256 KiB of JSON follows, terminated by EOF.
If the encoded plan exceeds that limit, the backend uses its staged
installer without opening a subsystem channel. The backend encoder in
`_ssh_prepare.py` supplies the following fields.

- `revision` must be 2. A different recipe layout requires a new subsystem.
  Until then the backend uses its own installer for other revisions.
- `operation` is the durable upgrade ID. `active` names the expected runtime.
  `source`, `target` and `layer` are the prior and requested recipe stamps
  and the package layer stamp. For v2, the requested stamp is specific to
  the Python stage so older workers cannot join an unfinished candidate.
- `timeout` is the backend bootstrap limit in seconds, including time
  waiting for the bootstrap lock. The helper caps detached work at 1,800
  seconds. For longer timeouts the backend uses the staged installer
  over SSH so it can allow the full configured time.
- `pin` is the inode and nanosecond modification time of `runtime.full`
  at the backend probe, separated by a colon, or `-` if it was absent.
- `tools` pins the archive containing uv, uvx and ripgrep by SHA-256.
  The helper installs these files from the verified archive even when
  the running environment has working copies.
- `packs` maps each archive SHA-256 to wheel names and accepted SHA-256
  values. A second digest allows the release's deterministic rebuild when
  the user opted into reuse. `requirements` and `imports` come from the
  selected groups. `receipt` records their transfer sources and sizes.

Under the bootstrap lock, the helper checks the active ID, source stamp
and absence of a repair before building and again before publication.
If another job replaced the pin while a request was in transit or waiting
for the lock, the helper can acknowledge the pinned environment after
verifying that it matches the request. Otherwise it exits 75 so the
current job can probe again. Neither case changes the newer pin.
For an unchanged pin it verifies the selected bytes, installs in a new directory, checks
dependencies and imports, then atomically replaces `runtime.full`. It
leaves `runtime` alone. Computers sharing a login can reuse a verified
`prep-*` directory with the same target stamp. An interrupted package
carry disqualifies it. Each request keeps its own operation ID, even
when it reuses a candidate. Exit zero returns the operation ID, target
stamp and candidate name separated by spaces.

The helper accepts the complete request within ten seconds before launching
Python. Closing the channel before EOF discards the request. After EOF the
installer runs independently of the channel and holds off helper updates
until it exits. A worker shutdown ends the wait and leaves the upgrade
pending. Other installs on the same login can wait for this build to finish
or time out. Lock contention (75), an input timeout (124) and the process
limit (124 or 137) are retryable within the worker's retry budget.
The helper renames `.preparing` to `.bootstrap` after verification. Before
allocating a new directory and after publishing a candidate, it tries to
remove interrupted and unreferenced preparations under the bootstrap lock.
As in the bootstrap, active records never expire, `runtime.full` holds a
candidate for 24 hours and both protect pending package carry sources.
A cleanup error leaves the upgrade free to proceed.

Once the backend requests the subsystem, only an explicit refusal before
sending the plan allows fallback to the existing installer. After
a lost reply, the durable worker checks for a verified candidate under the
normal join rules before asking for another build. Activation still requires
the backend's policy, idle and ownership checks.
