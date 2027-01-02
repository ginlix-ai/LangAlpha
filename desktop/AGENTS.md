# langalpha desktop

Electron shell around the web app. The hosted edition is a **remote-URL wrapper**: the
package contains Electron, `src/`, two local pages and an entry URL, and nothing else. No
web bundle ships with it, so a web deploy never needs a desktop release. The two local
pages are the ones that have to work when the network does not: the first-run page and
the outage screen.

The OSS edition on macOS and Linux also **carries and runs its own stack**: Python and
the backend, the web app, Postgres and Valkey, so someone can install it and have it
work with no server to run. That is [its own section](#the-bundled-stack-oss-macos-and-linux).
An OSS install can still point at a server instead.

> Single source of truth for AI coding agents in `desktop/`. Edit here.

## Why Electron, not Tauri

Both were built and measured. On macOS the performance is comparable, so speed is not
what decided it: what is left is a straight trade of package size and idle memory, where
Tauri wins outright, against engine control and shell cost, where Electron does.

**Engine control is worth more here than it would be in a bundled app.** This wrapper
carries no web bundle, so under Tauri the rendering engine becomes whatever the user's
OS ships. WebView2 on Windows is Chromium and fine; macOS pins to that machine's
WKWebView and Linux to WebKitGTK, for a payload that deploys weekly and cannot be
version-matched to any of them. Electron puts one Chromium inside the package and moves
it on our schedule. For an app that shipped its own bundle this argument would be much
weaker, because engine and payload would be tested as a pair.

**The window chrome is the same point in miniature.** `-webkit-app-region` is a Chromium
property and the whole contract is built on it, five call sites in `web/` plus
`titleBarStyle`. Tauri's `data-tauri-drag-region` would put shell-specific markup into
`web/` for every browser user to download, and put a JS handler back in front of a
decision that is now pure CSS.

**The shell is cheap because it is JavaScript.** Roughly 2000 lines of URL classification
and window policy, with a suite in plain `node --test` over an `electron` stub and no
runtime needed. In Rust that is a toolchain in CI and on every self-hoster's machine, to
host logic that mostly decides whether a URL is ours.

This is the right call for this stage, not a permanent one. The thing that would move it
is the desktop app shipping its own bundle: engine and payload recouple, the argument
above loses most of its force, and ~90 MB of package and the idle memory become the
whole story.

The OSS edition now does ship a bundle, on macOS and Linux, and the argument stands for
now because the same source still has to be a remote-URL wrapper for the hosted edition,
and an OSS install can point at a server whose web build is any age. Beside a stack of
over a gigabyte, Electron's ~90 MB is also no longer what decides the package's size.
The day the hosted edition ships a bundle too is the day to run the comparison again.

## Commands

```bash
pnpm start                       # run the shell from source (oss defaults → localhost:5173)
pnpm test                        # node:test; pure logic only, no Electron runtime needed
pnpm run preview                 # the shell against a web build that has not deployed yet
pnpm run build                   # unpacked build into dist/<edition>/, fastest way to check packaging
pnpm run dist                    # real installers; on oss this bundles the stack (see below)
DESKTOP_BUNDLE_BACKEND=0 pnpm run dist   # the thin OSS build, which only talks to a server

DESKTOP_EDITION=saas \
DESKTOP_APP_ORIGIN=https://…  \
DESKTOP_PLATFORM_ORIGIN=https://… \
DESKTOP_PAIRING_ORIGIN=https://… pnpm run dist  # a saas package
```

**`pnpm run preview` is how you see a change before it deploys.** A remote-URL shell
loads whatever is *live*, so every frame decision it makes is a reaction to the deployed
bundle rather than to the source in front of you: that is how the window buttons ended up
on the app's own logo, and it is where the console's second window was caught before it
reached anyone. It builds `web/`, serves it on loopback with the api streamed through to
a running stack, and launches the shell against it. `--web-env <file>` builds the
frontend the way another environment builds it and `--platform <origin>` runs the saas
edition, which together make a hosted preview a matter of pointing at a local pair:

```bash
# the console, in the layout production actually runs: at an origin root, not
# under /account/. Its dev default is the legacy same-host layout, and a console
# reachable only at a path prefix is one this shell cannot address, since it
# classifies by origin and nothing else.
VITE_ACCOUNT_PREFIX= VITE_BASE=/ VITE_APP_URL=http://localhost:5399 \
VITE_PLATFORM_URL=http://localhost:5178 VITE_COOKIE_DOMAIN=localhost \
pnpm dev --port 5178 --strictPort          # in the console's own web/

VITE_APP_ENTRY_PATH=/ VITE_PLATFORM_URL=http://localhost:5178 \
pnpm run preview -- --host localhost --web-env ../../web/.env \
  --platform http://localhost:5178 --backend http://127.0.0.1:8000
```

`--host localhost` rather than the loopback literal is deliberate: cookies ignore
port, so a console on the same hostname shares a session with the preview the way
the two subdomains share one in production.

It keeps a user-data dir of its own, which is not tidiness: sharing the installed app's
would teach the *installed* app that its frontend reserves the window-button strip when
the build it actually loads may not, which is the bug it exists to catch.

**Say `pnpm run`, not `pnpm`, for anything that builds.** `pnpm <name>` falls back
to a script only when pnpm has no command of that name, and the failure when it
does is silent: this used to be `pnpm pack`, which quietly built a **tarball**
instead, left the previous artifact in the output tree, and exited 0. A verification run
against that stale artifact is what caught it.

**The `postinstall` line is load-bearing.** Electron 42 removed the package's own
postinstall, so `require('electron')` now downloads the binary lazily on first use.
Left alone that turns a missing download into a stall in the middle of whatever
first touched it; `install-electron` puts the fetch back at install time where a
failure is a failed install. It is also why `allowBuilds` in `pnpm-workspace.yaml`
approves only `sharp`: neither electron nor electron-builder has a build script. It turns
down `electron-winstaller`, which prepares Squirrel.Windows installers and we ship NSIS.

Minimum supported macOS is **13**, raised by Electron 44.

## Two editions, one source

| | `oss` | `saas` |
|---|---|---|
| Entry on first run | run on this computer, or connect to a server | hosted sign-in, then wherever the platform sends them |
| Stack in the package | macOS and Linux | none |
| Platform console | does not exist | shares the app window (see below) |
| Config | `config/default.json` (committed) | `config/build.json` (gitignored) |
| App name | `LangAlpha OSS` | `LangAlpha` |
| Bundle id | `ai.langalpha.desktop.oss` | `ai.langalpha.desktop` |
| URL scheme | `langalpha-oss://` | `langalpha://` |
| Remote-control helper label | `ai.langalpha.desktop.oss.helper` | `ai.langalpha.desktop.helper` |

`src/config.js` merges the two and refuses to start a `saas` build with no
`platformOrigin`: that build would open on the app and silently skip onboarding, which
is the one thing the edition exists to guarantee.

**The shell never decides whether a customer needs onboarding.** A SaaS first run enters
at the platform's *sign-in* page and the platform's own post-auth funnel routes from
there: to the app for an account that is set up, into the wizard for one that is not.
`reachedApp` is per-install state and only ever a shortcut past that round trip; reading
account state off it gets a returning user the wrong first screen,
being offered a downgrade from the plan they already pay for.
Every later sign-in passes through that same page. Inside the SaaS edition (read off the
shell's capabilities), the app sends a signed-out window there instead of showing its own
sign-in, and a sign-in that still finishes on the app's pages, such as an emailed link opened
while the app was closed, continues there before the dashboard (`web/src/lib/hostedSignIn.ts`).
Without that, signing out and registering a new account on an install that has reached the app
skips the wizard. The OSS edition keeps the app's own sign-in, whatever server it points at.

**The two editions are installable side by side, and all three identity strings
carry that.** The name is the load-bearing one: `app.getName()` is what
`getPath('userData')` is derived from, so a shared name is a shared `settings.json`
and the OSS build inherits whatever origin the hosted one last learned. Separate
bundle ids do not separate profiles. The scheme is the functional half; both editions
registering `langalpha://` leaves the OS to pick one, so a hosted magic link can open a
build pointed at localhost, which cannot redeem it.

`src/config.js` holds the table and is the only thing the *running* app reads, including
`app.setName(config.appName)` in `main.js`. Without that call Electron answers
`getName()` from the packaged `package.json`, not from the `CFBundleName`
electron-builder stamps, and a correctly-stamped bundle resolves the other edition's
profile. `scripts/build.mjs` holds the packaging half and rewrites `electron-builder.yml`
per edition; the committed base is the OSS identity, so an unset `DESKTOP_EDITION` builds
the self-hosted one. The two tables are asserted equal in the tests, because every
consumer only ever reads its own half.

**`config/build.json` is deployment configuration, not source.** Where a build points
is decided per package, so the origins are written from the environment at package time
and deleted again on an `oss` build: a tree that previously built `saas` cannot bake
those origins into an OSS package by accident.

**Nor do the two share an output directory** (`directories.output: dist/${EDITION}`).
The artifact filename carries the edition tag; nothing else written there does. The unpacked
bundle is named from `productName`, so both `.app`s land under one `mac-arm64`, and the
update manifests are named for the update channel and never the edition
(`latest-mac.yml`, `latest.yml`), so whichever edition builds second overwrites the first's. `scripts/build.mjs`
then searches that same directory for what it just produced, which is where one tree
turns into a signing check verifying the other edition's stale bundle and a no-feed build
whose sweep strips the other edition's baked `app-update.yml`.

Separate outputs do **not** make the two editions safe to build at the same time. Both
still write `config/build.json` and `.electron-builder.resolved.yml`, one copy each at
fixed paths, so two concurrent packages race over the origins and the identity and can
produce a correctly named artifact carrying the other edition's configuration. Build them
one after the other. For the same reason `scripts/make-release-index.mjs` takes one
edition's output directory and refuses a parent holding several.

## Layout

| File | Purpose |
|---|---|
| `src/index.js` | the packaged entry: turns a require-time crash into a dialog instead of a silent death |
| `src/main.js` | windows, IPC, and carrying out what `policy` decided; wires the menu bar modules below to the windows it owns |
| `src/backend.js` | OSS: which backend this install uses, a server the user named or the bundled stack, and the app's origin under it. `origins` and `policy` ask it; nothing else reads `serverUrl` |
| `src/setupWindow.js` | OSS: the window for `setup/` and its channels (`server:*`, `stack:*`), answered for that window only, and the stack's start shown in it |
| `src/pageFacts.js` | what a window tells its page about itself (`shell:window-facts`), and what a finished load tells the shell: the window-chrome declaration and reaching the app |
| `src/policy.js` | what the shell decides: entry URL, where a navigation belongs. **Pure** — it may not write the store or open anything |
| `src/origins.js` | what counts as ours: **by origin, never by path** |
| `src/oauth.js` | system-browser OAuth, intercepted (below) |
| `src/chatgptLogin.js` | ChatGPT on this paired Mac or Windows PC. The shell opens the browser and receives the official callback on port 14563 even when the helper runs in WSL. Keep the runner's input open until it finishes. EOF cancels a pending login. |
| `src/deeplink.js` | `langalpha://` scheme, for magic links clicked with the app closed, and integration logins, installs and console pages the browser hands back |
| `src/preload.js` | the renderer bridge: version, platform, `windowRole`, `capabilities`, `setTheme`, `openExternal`, `savePdf`, the connector OAuth trio, `getRemoteControl` / `enableRemoteControl` / `disableRemoteControl` / `restartRemoteControl`, and the menu bar (`setTrayItems`, `onTrayRefresh`, `openInMain`, `hideMenubar`), notification, menu-command and desktop-settings members (below), and `setPacks` |
| `src/browserHost/` | the agent's browser on this Mac: `profile.js` the tabs' session, `host.js` the tabs, `view.js` the tab drawn in the main window, `gate.js` the DevTools gate the engine attaches to, `video.js` the shown tab as H.264 for the stream's viewers (its page `encoder.html`, `encoder.js`, `encoderPreload.js`), `record.js` where it is, `googleSignin.js` Google's sign-in in the person's Chrome, `index.js` the wiring and the bridge's channels (below) |
| `src/ports.js`, `src/poll.js` | loopback ports and waits on a monotonic clock, shared by the bundled stack and the browser host (outside `src/stack/`, which the hosted edition does not ship) |
| `src/remoteControl.js` | remote control of this Mac: the helper's login item, its folder, and the confirmation before a pairing (below) |
| `src/remoteControlRecovery.js` | restarting the helper: asked for, by itself when it is gone, and once when an older one is running (below) |
| `src/remoteControlWindows.js`, `src/windowsPc.js` | the same for a Windows PC, through the server's own scripts (below) |
| `src/remoteControlConsent.js` | the server a pairing may name and the native questions, for both |
| `src/remoteControlState.js` | what remote control reads off the Mac: whether it can run here, the status the app is shown, what the menu says it is doing, when a helper that is gone or older is restarted. **Pure**, like `policy` |
| `src/language.js` | the language of the shell's own words, followed from the app's `locale` cookie, then the system's. Text a person reads goes in `src/locales/<locale>.json` and is read with `t()` where it is shown, never at module load. A page or dialog already open keeps the words it opened with, but the menu bar page loads again, since it words the notifications; a menu role goes through `role()`, since Electron words its roles in English only. A failed stack's message stays English, with its logs |
| `src/pageCopy.js` | puts the words on the two local pages, which main opens with their section of the catalog in the query (`pageQuery`) |
| `src/sender.js` | the window an IPC call came from, for the channels that answer only some pages; `appSenderWindow` for the ones that answer only the app's own main frame, `oursSenderWindow` for the ones the console's main frame may use too (the connector OAuth trio), `gatedIpc` to register a channel behind such a check |
| `src/platformTraits.js` | every platform fact the menu bar, notification, login-item and closing code acts on, as one object (below). **Pure** |
| `src/glance.js` | the menu bar feature's root: composes the menu bar window, its icon, notifications and attention, and answers the menu bar page's IPC |
| `src/menubar.js` | the menu bar window: the panel on macOS and Windows, the Market Glance window on Linux, and its navigation policy |
| `src/tray.js` | the menu bar icon and the lines beside it: layout per platform, rotation and refresh timers |
| `src/trayMenu.js` | the icon's menu. **Pure**, but for the language it is worded in |
| `src/panelGeometry.js` | where the panel opens, from the icon's bounds and the display. **Pure** |
| `src/desktopSettings.js` | the desktop settings' shape, validation, merge and what each platform supports. **Pure** |
| `src/desktopSettingsService.js` | the live settings: a patch applied and broadcast, `onChange` for each feature that acts on one, and their IPC |
| `src/commands.js` | menu commands: what the main window's page declared, enabling the menu by it, and delivering one to it |
| `src/packItems.js` | which menu items lead to one pack's pages, and whether the packs the app offers keep them. **Pure** |
| `src/attention.js` | the Dock badge and Dock menu, the Windows overlay dot and jump list task |
| `src/shortcut.js` | the global shortcut that toggles the panel |
| `src/lifecycle.js` | quitting and what closing the last of the user's windows means (below) |
| `src/loginItem.js` | open at login, whether this launch was one, and the Linux autostart entry |
| `src/pdf.js` | renders the calling window to a PDF the user picks a home for; allowlists the options the page may set |
| `src/downloads.js` | gives a download a visible ending, since a frameless window has no download shelf |
| `src/notify.js` | the dock bounce that says a file landed, and posting thread notifications: whether to, and where a click goes |
| `src/outage.js` | what replaces a blank window when the network does not answer |
| `src/updater.js` | auto-update, gated on a feed actually existing; the update state the page's button shows, and the channel |
| `src/probe.js` | "is anything answering", shared by the picker and the outage page |
| `src/store.js` | a small JSON file: `serverUrl` (the user's own server, never the stack's origin), `stackMode`, `stackPort`, `reachedApp`, `appChrome`, `platformChrome`, `theme`, `updateNotifiedVersion`, `updateChannel`, `desktop` (the desktop settings: `notifications`, `menubar`, `panel`, `openAtLogin`, `shortcut`, `keepRunningInTray`), `trayNoticeShown` |
| `src/stack/` | the bundled stack's supervisor: `plan.js` decides, **pure**, like `policy`; `children.js` runs a process with its guard; `logs.js` rotates; `dataFolder.js` keeps the data folder, its snapshot and its restore; `supervisor.js` is the service table, the order and the restarts, with no Electron in it; `index.js` binds it to this install. Left out of the hosted package |
| `setup/` | the OSS first-run page: the choice, the server form, the stack's progress and its failure, in its own window with its own preload |
| `outage/` | the outage page, a local file so it renders when nothing else can |
| `test/` | `node:test` over the pure logic, with an `electron` module stub |

## One frame per app

Hiding the titlebar hands the top strip of the window to the page. That is only safe
for a page that takes it: both SPAs reserve a 38px drag region for the macOS window
buttons, and a page that does not leaves the buttons sitting on its own header **and**
the window with no drag region anywhere, which means it cannot be moved at all.

**Each SPA declares its region in `index.html`, not in its bundle** (`#window-drag`,
shown by a `desktop-mac` class the same document stamps from the bridge). Two reasons,
both learned the hard way. It has to hold on every route: langalpha's used to live in
the sidebar, so a logged-out window reserved nothing, the probe below recorded "this
build does not reserve", and the next launch came up with a plain titlebar. And it has
to hold when the bundle is the thing that failed, since a window showing a dead build
is still a window the user has to be able to move. Where a sidebar exists it also
carries a matching 38px spacer, so the app's own header starts below the buttons
rather than under them.

**Once the bundle is up, the band widens past that corner.** Each SPA's
`styles/chrome.css` turns its frame into a titlebar under `html.desktop-mac`: the
sidebar's spacer carries the drag itself, `[data-chrome~="drag"]` marks the header
rows, and `.chrome-drag-strip` gives a column with no header of its own a 38px band
in place of its top padding. Interactive elements and documents declare `no-drag`,
because a drag region swallows the mouse for everything inside it. **None of this is
testable from Playwright**: its mouse events are CDP synthesized and never reach the
hit test that owns `-webkit-app-region`, and posting real CoreGraphics events needs
macOS Accessibility permission. Changes here are checked by dragging the window.

**The main window reopens as it was left**: size, place, maximized or full screen
(`windowStatePersistence`, kept by Electron in the profile's `Local State` under the window's
`name`). Electron moves it back on screen when the display it was on is gone. On Wayland the
compositor places windows, so the place is not kept there. Two open windows with one name is a
throw, so no other window takes `main`.

**So the frame is feature-detected, not assumed.** After each app load the shell reads the
page's own declaration, `<meta name="langalpha-window-chrome" content="reserves">` in
`index.html` (`CHROME_DECLARATION` in `pageFacts.js`), and remembers the answer in `appChrome`;
window creation reads it. A declaration rather than a hit-test, because the strip is only
painted once the shell says the titlebar is hidden, so measuring it would read back the
shell's own last answer. A page with no meta is a "no" only when the server really served
it (a 2xx); an error document declares nothing either and is not recorded. The status is
the document's, so it carries across the SPA's own `replaceState` moves while it boots.
A load that failed has none: Chromium's own error page commits at the URL that failed,
so a failed reload would otherwise be credited with the 200 of the page it replaced.
`titleBarStyle` is fixed at construction, so a changed answer applies on the next launch
rather than recreating a window that may have a turn streaming in it.

This is the same rule as the bridge: **feature-detected, never version-detected**. The
shell releases on a slow cadence and the app deploys continuously, so a shell that only
works against the newest frontend would be a shell that has to ship with every web
deploy. It also means a packaged shell run against an older deployed build is merely
plainer, never broken.

The console is asked the same question separately (`platformChrome`), because it is a
separate app on its own deploy cadence. **It shares the main window by default**, the way
"Usage & Plan" is a plain same-tab link in the browser and the console carries its own
way back; a second window would be the shell inventing a journey the product does not
have. The exception is the one combination that cannot work: a main window with no
titlebar showing a page that reserves no strip. That, and only that, gets a
standard-titlebar window of its own, and it stops the day the console reserves a strip.

`classify()` routes it: a navigation to the app from a console window returns
`app-window`, one to the console from the main window returns `platform-window` only in
that exception, and everything else is a plain `allow`. On `will-navigate` the
handoff also closes the window that was left behind (a top-level navigation out is the
user leaving it), while `setWindowOpenHandler` does not, because the page that opened it
is still using the one it has.

A `window.open` or `target=_blank` of our own origin asks `classifyWindowOpen` instead,
which sends it to the browser: the shell keeps no popup windows, and loading it here
would replace a streaming turn. The exception is the console opening the app while they
share the main window (the thread links on its usage page), which loads in the main
window, as it already does when the console has a window of its own.

## OAuth

Google refuses OAuth inside an embedded webview (`disallowed_useragent`, and a
user-agent spoof does not get around it), so the authorize URL has to open in the real
browser and the code has to come back over a loopback listener.

The shell does this **generically, without either SPA knowing**. It catches the
authorize navigation, swaps `redirect_to` for `http://127.0.0.1:<port>/callback`, and
when the code arrives sends the window that started the flow to the `redirect_to` it
originally asked for, with the code appended.

Three things are load-bearing:

- **The exchange happens in the renderer, never in main.** The PKCE verifier lives in
  that renderer's cookie jar and never leaves it. That is also what makes the loopback
  hop safe: anything else listening on the port gets a code it cannot redeem.
- **The port comes from the OS, not from us.** `listen(0)` on loopback, which is what
  RFC 8252 §7.3 tells an authorization server to expect from a native client, and the
  only way to be sure of getting a port at all. Sign-in's `redirect_to` is still matched
  against the Supabase Redirect URLs allowlist, so that entry has to be a port wildcard
  (`http://127.0.0.1:*/callback`) for any of this to work. **That wildcard is wider than
  a port.** Supabase's glob stops only at `.` and `/`, and `@` is neither, so the same
  entry also matches `http://127.0.0.1:x@capture/callback`, a string whose real host is
  `capture` rather than loopback. Reaching it takes a single-label hostname the user's own
  resolver answers for, which is a narrower opening than the glob's shape suggests but not a
  closed one: a search domain or a `hosts` entry can point `capture` at an address anywhere.
  The allowlist is simply not doing the work it looks like it is doing. Whatever a Supabase
  version happens to special-case about loopback literals is theirs to change, so do not
  lean on it: the binding that actually holds is the PKCE verifier, which lives in the
  renderer that minted it and cannot be redeemed anywhere else. A connector's authorization
  server matches loopback as a pattern and adds no constraint, and this deployment's backend
  accepts any loopback port at or above 1024 (`sanitize_loopback_redirect`).
- **The interception mechanic is indirect.** `setWindowOpenHandler` returns `deny`, so
  `window.open` returns `null` and the SPA takes its existing popup-blocked fallback: a
  same-tab navigation to the authorize URL, which `will-navigate` then catches. If an
  SPA ever drops that fallback, sign-in breaks here with no error on the web side.

`begin()` refuses any flow whose `redirect_to` is not one of our origins. Without that
the shell would drive its own window wherever a crafted authorize URL pointed, carrying
a code the user had just authorized.

## Links through the scheme

The registered scheme carries four kinds of link, told apart before any window is picked:

- **Everything else** lands on `/callback` on whichever of our origins the main window
  shows, with the whole query: a magic link or email confirmation, often clicked with
  the app closed. The route is fixed and nothing is read off the link but its query.
- **`<scheme>://integrations/login/<name>/callback`** is an integration login the console
  started in the app and the system browser finished. It becomes that path on the
  configured console origin, carrying only `code`, `state`, `error` and
  `error_description`, and is refused whole if a parameter repeats or the name is not
  `^[a-z][a-z0-9-]{0,31}$`. It lands back on the page that started it: the window whose
  page sent the user to the browser through `openExternal`, if it still shows the
  console, restored if minimized. Never focus or blur, which every switch between the
  app and the browser moves. With none, it goes where a navigation to the console
  goes, decided before the load, because `navigate` never passes through
  `will-navigate`. An edition with no console ignores it rather than handing a
  provider's code to `/callback`. Pages detect it as `integration-login` in the
  bridge's `capabilities`.
- **`<scheme>://integrations/install/<name>/callback`** is an integration install the
  console started in the app and the system browser finished, handled as a login is:
  that path on the console origin, the same refusals, the same window, and never
  `/callback`. It carries only `team`, `team_name` and `error`. Pages detect it as
  `integration-install`.
- **`<scheme>://console/<page>?…`** is a console page asked to be shown again: the
  console sent the user to a third party's page in the system browser, that page
  returned to a console page in the browser, which has no session, and that page
  hands its query back. Any link whose host reads as `console`, in any case or with a
  port, is settled here whatever its path, so one this build does not open exactly is
  dropped and never reaches `/callback`.
  The path must be exactly a key of `CONSOLE_PAGES` (today only `/desktop/return`,
  carrying `to`, `outcome` and `session_id`), and the URL is built from that key on
  the configured console origin, never from the link's path. Parameters the page does
  not carry are dropped; a repeated parameter, or a carried value outside
  `^[A-Za-z0-9_-]{1,255}$`, refuses the whole link. It lands as an integration return
  does: the window that sent the user out if it still shows the console, else any
  window showing it, else where a console navigation goes, restored and raised. An
  edition with no console ignores it, with a warning that names none of the link.
  Pages detect it as `console-return`.

Only an edition with a console advertises these three, and it advertises all of them
or none (main answers `consoleReturns: true` when there is a console; the OSS edition
has none, so it answers false and the list is empty).

A launch that a link started opens only that link's window. `attach` delivers the queued
link before the entry opens, and opening the entry as well would cover it, or load
sign-in over it when both are the console window.

## When the network does not answer

A remote-URL shell shows whatever the network gives it, and a failed load gives it
a blank window. That is the one failure mode this architecture buys, so it has a
real screen. Two paths reach it, and the second is easy to miss:

- `did-fail-load` on the main frame, for transport failures.
- `did-navigate` with a status of 500 or more. **A 502 from an edge is a
  successful load of an error body**, so it never fires `did-fail-load`, and
  without this the user is left looking at the CDN's page with no way back.

Anything under 500 belongs to the app: a 404 is a route, a 401 is a login.

The page reports four distinct situations, because the useful advice differs:
`offline` (this machine has no connection), `captive-portal` (the wifi wants a
sign-in), `unreachable` (we could not connect), and `server-error` (it answered,
badly). A server that answered is never reported as the user being offline, or
they spend the outage debugging their router.

**`net.isOnline()` alone cannot separate the first three.** Its `false` is
reliable; its `true` is documented as *inconclusive*, and a hotel or airport
portal is precisely the case that returns true. So when the machine looks online
and we still could not get there, `captive.js` probes
`http://cp.cloudflare.com/generate_204` and treats anything but a 204 as a
portal. **The cleartext scheme is the mechanism, not an oversight**: a portal can
only intercept plaintext, and over HTTPS the request fails in a way that is
indistinguishable from the host being down. A portal is only ever claimed on
positive evidence, and the probe is skipped for loopback or LAN targets so a
self-hoster never causes an outbound request. Cost is bounded to that one branch;
offline and 5xx still render instantly.

`ERR_NETWORK_CHANGED (-21)` gets one silent retry before any of this, because it
is what switching access point or raising a VPN looks like from here. The retry is
released only by a `did-finish-load`; anything softer is a reload loop on a dead
network.

It retries on a widening backoff and recovers on its own. Each attempt probes
first, so a failed retry does not flash the app's loading screen and bounce back.
An `online` listener fires an immediate retry the moment the OS reports the link
back, so reconnecting wifi recovers the window with no click.

**This covers load-time failure only.** `did-fail-load` needs a navigation, so a
drop that happens while the app is already running never reaches the shell: the
SPA's own fetches and SSE stream fail and it owns that experience. That is
deliberate — replacing a running app with a full-screen outage page on one failed
request would be worse than the disease — but it means "the network died mid-turn"
is a question about `web/`, not about this directory.

Its controls reach the main process, so they are kept off every remote page:
`preload.js` exposes `langalphaOutage` only when `location.protocol === 'file:'`,
and the main process independently refuses those channels unless the window
really is showing the page.

## Remote control of this Mac (Preview)

A mac bundle can carry `langalpha-helper`, a Rust binary built in `../helper`, which
lets the agent use this Mac as an SSH computer. It runs as an SMAppService agent, so
launchd keeps it up whether or not the app is open, and the app never talks to it
directly. They share one folder, `~/Library/Application Support/<app name>/helper`:
the app writes `pairing` there to ask for a pairing and reads `state` to see what the
helper is doing. All the app does to the process itself is register and unregister
its login item, and restart it (Recovery, below).

- **Packaging.** `scripts/build.mjs` adds the binary at `Contents/MacOS/langalpha-helper`
  and a plist generated per edition (`scripts/launch-agent.mjs`) at
  `Contents/Library/LaunchAgents/<label>.plist`, on mac builds only, through the
  `extraFiles` lines `scripts/helper-bundle.mjs` writes under `mac:`. With no helper
  built the app still packages and reports remote control as unsupported;
  `DESKTOP_REQUIRE_HELPER=1` makes that an error instead. The plist makes the job
  `Interactive`, as macOS does its own sshd: with no type launchd throttles the CPU
  and I/O of every command the agent runs.
- **Signing.** `scripts/sign-mac.mjs` signs the helper itself, then hands the rest
  of the bundle to electron-builder's signer with the helper skipped. First, because
  that signer reaches the app's main executable before the helper beside it, and
  codesign refuses to seal a bundle with unsigned code in `Contents/MacOS`. Itself,
  because electron-builder signs every nested Mach-O with `entitlementsInherit`, the
  JIT pair Electron's helpers need, and the helper takes logins from the network and
  runs no JIT, so it gets an empty set (`resources/entitlements.helper.plist`).
  `build.mjs` sets it as the signer on a build that carries the helper or a bundled
  backend, and renders everything under `mac:` once, from both.
- **Enable** checks the URL's shape (https, or http on loopback, and exactly the
  pairing script path), then asks in a native dialog naming the host and the macOS
  account, Cancel the default. A saas build first refuses any server but its
  `pairingOrigin` (`DESKTOP_PAIRING_ORIGIN`, the deployment's API host), so script
  running in the app cannot pair the Mac elsewhere; an OSS build takes any host,
  since its server may be reached through a tunnel or a Docker host name. A Mac already
  paired is replaced only after that yes, since another LangAlpha account signed in on
  the same macOS account may be using it. A running helper whose `state` says
  `supersedes=1` does it in place: it pairs on new keys, keeps the old pairing until the
  new one lands, then logs in to the gateway once with the old tunnel's key to say it was
  superseded, so the other account's computer says this Mac moved and offers Reconnect.
  A pairing that fails there leaves the old one as it was and answers `not_replaced`.
  Any other helper has the folder torn down first, and one that cannot be taken down
  whole is left running as it was. That branch serves only a helper from before
  `supersedes`, still running until it restarts for the update, or not running at all;
  it can go once every helper a supported app may find has the flag.
- **Never half on.** The login item stays registered only while the Mac is paired or
  waiting for approval in System Settings. A pairing that is refused, never picked up,
  or never ends is undone: the item unregistered and the folder deleted, so no helper
  runs unpaired with nothing to turn it off.
- **The menu** gets a Remote Control submenu with Pause and Resume while the Mac is
  paired or the helper's item is on, refreshed by a light poll. A helper the app gave up
  restarting reads Not connected.
- **Recovery** (`remoteControlRecovery.js`). launchd can leave a helper down, and keeps
  running one from an app since renamed or thrown away. A restart asks `launchctl
  kickstart -k` first; where no new helper comes of it, it unregisters the item, waits
  for the old helper to exit and registers again, which also has launchd use this app's
  copy. In that order because macOS posts a notification at each register. The folder
  stays. While the restart has the item off, the status still says `on`, since Finder
  retires its folder for one that is off. Pause, turning off and a pairing agreed to end
  a restart, so it never puts back an item the person took away; quitting waits for it
  to be put back, and `item-away` in the folder has the next launch do it after a kill. On the poll, a paired helper gone for 15 seconds is restarted by
  itself, three times at most until one has stayed up ten minutes; `recovery` in the
  status then says `failed`. `restartRemoteControl` is the person's own, not counted. It
  asks in a native dialog before it resumes a paused Mac, which script in a page must
  not do alone, and opens Login Items where macOS holds the item.
- **Updates.** launchd keeps the helper it started running when an update swaps the
  bundle, so the helper watches its own executable: once another file is in its
  place, it exits when no command, forward or pairing is under way (an hour at
  most), and `KeepAlive` starts the new build. One started from another copy of the app sees
  no such change, so once per launch the app restarts a helper older than the one it carries
  (`langalpha-helper --version`): after two minutes, when the helper has no child process
  (it runs each command as one) but `sftp-server`s with no file open and no CPU time used
  between two looks, and no connection to a port on this Mac (a forward), or
  an hour later regardless. Never the same or a newer one.
- **IPC** answers only a window showing the app's own origin, like the connector
  OAuth channels.

## Remote control of this PC (Preview)

The helper is a Linux program, so on Windows it runs in a Linux environment (WSL). The
app carries none of that: it runs the setup script the server gives anyone who connects
a PC (`src/server/services/ssh_pairing/scripts/windows.ps1`), and the fix and uninstaller
that script leaves in `%LOCALAPPDATA%\langalpha-computers\<deployment>`. A PC connected
from PowerShell and one connected here are the same, and a fix to the setup needs no
release. `src/remoteControlWindows.js` answers the same calls as the Mac's module;
`src/windowsPc.js` is what it reads of the PC.

- **Runs are unseen.** `LANGALPHA_APP`, holding the app's language, keeps a script from
  asking anything. It prints `@step <name>` as it goes, `@paired` once the PC has the new
  connection, and ends with `@result <name> [text]`. A result that is a question (`wsl_missing`, `held`,
  `taken`, `broken`, and `paused` of the fix) is asked in a native dialog, and the
  script run again with the answer in its environment. A script goes in on PowerShell's
  input: the setup holds the pairing's code, and arguments are logged on many a PC; the
  others would not run as files where a company's policy forbids those.
- **One server's connection is the app's.** Each server a PC was connected to has its
  own folder. A hosted build looks for its own server's, a self-hosted one for the server it
  last connected the PC to, so neither shows or turns off another's. A setup for a new
  server looks at that server's folder alone, and takes its place once it has connected.
- **A page has to know of PCs.** `getRemoteControl` and `enableRemoteControl` work only for
  one that passes `{ pc: true }`. A self-hosted server's page can be older than the app.
- **Status** is read from that folder and, only while the environment runs, from the
  helper's own state file in it: a look must not start one that is stopped or paused.
  `last-seen` keeps which computer this is for when it is down. Windows brings the
  environment back by itself within about a minute, so `recovery` says `restarting` for
  90 seconds first.
- **Never half on.** A setup that got as far as `connect` and fails, on a PC not connected
  before, is disconnected again, which leaves the environment for the next try. Like one that
  ended sooner it leaves nothing to undo, and answers `not_replaced`. After `@paired` the
  answer is `failed`, and the page turns it off on leaving.
- **Turning off** disconnects the PC and keeps its environment with the files in it. The
  entry in Installed apps deletes those. Uninstalling the app removes neither.
- **Without WSL** the setup installs it after Windows asks for permission, and answers
  `needs_restart`. The app opens once by itself after the restart (`RunOnce`), and the
  page carries on. The yes given before it holds for a day, once, for that server and
  place, and only after the PC has restarted. Like the question itself, it names the
  server and not the account.
- Not on ARM: there is no environment for it yet.

## LangAlpha Files in Finder

On macOS 13 and later, Settings → Computers offers Finder on a paired Mac.
The main window requests a native confirmation before requesting a lease.
The server checks ownership, the helper and the host key on every lease.
The main window renews a 15-minute lease. The menu bar takes over when the
main window closes. On sign-out, pause or a change
of pairing the desktop retires the domain. macOS can leave downloaded files
in a dated folder beside it when preserving outstanding edits.

`file-provider/` contains a sandboxed Swift host and a replicated File Provider
extension. `scripts/sign-mac.mjs` builds both into Contents/Helpers on signed
Mac builds with the helper and APPLE_TEAM_ID. Each edition has its own
bundle identifiers and app group. Finder and System Settings show the
folder under the app's name (`filesLabel`). Keep this tree out of the Electron signing
walk so its sandbox and group entitlements survive. The host takes credentials
over stdin. Only the extension needs network access.

The Finder router serves `/api/v1/livefs/finder/`. The Mac uses a `finder1`
lease with its own database table (migration 171) and Redis keys. A sandbox
mount credential cannot open these routes. Finder uses the same file tools'
backends as LiveFS. Drive edits check both the entry ID and the content hash
inside the space lock so a replacement at the old path cannot receive an edit.
Nested Finder creates also require the parent entry ID under that lock.
Nested listings check the same ID and read the children in one database
snapshot. The space root has no parent ID. Deploy the server before distributing
the matching extension. If revocation cannot clear the Redis mirror, the server returns 503
and retries until the mirror expires. Local disconnect still removes the domain.
Writes from the Finder folder carry the account and computer as a person
using the mount. Any local process with write access, including the agent,
can make these changes. The attribution does not prove a human made them.

The extension lists one folder at a time. Drive includes personal,
organization and team files plus read-only knowledge bases. Shared spaces use
stable IDs so a reused team name cannot redirect an edit. The signed-in user's
profile files come from the active routes under `user/profile`. Personal
workspaces are limited to this Mac. A shared workspace exposes only transcripts
the member can read, including their own private threads.

An organization can set `finder_sync` to false in its account features.
Deployments can set `features.finder_sync.enabled` to false in `config.yaml`.
The server checks policy on each lease and file request. Membership follows
the account cache. Refresh reconciles Drive and workspace membership before
rotating through opened folders. Removing a folder cannot recall local copies.

The extension stores metadata in a per-domain SQLite catalog. Directory
updates and their journal entries commit together. The working set reads
changes since a persisted sequence number, including deletions discovered
between refreshes. When a Drive entry disappears from a folder, the extension
checks up to 64 pending IDs in one space per refresh through `drive/locations`.
It follows the returned paths to find moves into unopened folders. Only an
explicit null confirms removal. Losing access to the space removes it immediately.
A failed listing leaves that folder intact and does not
prevent publishing confirmed removals elsewhere.

Remote Control publishes status independently of its menu. Finder retires a
stale binding in its own queue. A failed account transition leaves the folder
unavailable until the native host reconciles it.

The extension checks a version when saving and reports upload failures in
Settings. Keep agent writes on the file tools and CLI. A local
write can return before the extension sees it and a Finder upload carries no
command identity. See [the live check](file-provider/README.md).

## The agent's browser on this Mac

On a Mac that is one of the person's computers (remote control, above), the app hosts
the agent's browser itself, so the Browser tab draws the page as a native view at the
screen's density and refresh rate instead of a stream of frames. The computer's
runtime finds it through the helper, which names the app and the shared folder to
every command (`LANGALPHA_DESKTOP_APP`, `LANGALPHA_HELPER_DIR`); an app without this
writes nothing there and the agent's browser stays Chrome.

- **Tabs** (`host.js`) are `WebContentsView`s on their own session (`profile.js`), never
  the app's (`persist:langalpha-browser` while sign-ins are kept, else one in memory
  per browser, cleared and dropped with its last tab), with no preload and their own
  permission handlers (fullscreen refused, since a page in it would cover the app's
  window or the screen), left out of the app's own policy (`ownsSession`). A switch of
  the sign-ins choice, or an erase of the kept ones, closes the open tabs first, so
  none goes on in a profile the choice no longer allows; another setting saved leaves
  the open browser's session alone. A tab not on show sits on a park window: shown, but 1x1, transparent,
  unfocusable and ignoring the mouse, because a window that was never shown does not
  paint, and a page that does not paint gives the agent no frames and blank
  screenshots. A tab there is muted. Popups become tabs. A download goes only where
  `Browser.setDownloadBehavior` says (`allowAndName` under its guid in the agent's
  folder, `allow` under its name there, `default` in the app's own `browser-downloads`),
  is refused until something sets one, never lands in `~/Downloads`, ends with the
  browser's last tab, an erase or a switch of the sign-ins (Chromium keeps one going
  past its tab), and is reported
  as `Browser.downloadWillBegin` and `Browser.downloadProgress` to the connection that
  asked for events. The
  user agent is Chrome's at the Chromium the app runs, without the app's name and
  `Electron/<v>`, which some sites refuse. One coalescer turns a navigation's burst of
  events into one `tab-changed` per tab for the gate and one page push for the toolbar.
- **The gate** (`gate.js`) is a DevTools server on loopback at
  `/devtools/browser/<token>`, its WebSocket the `ws` package's, with long messages
  sent in frames of 1 MiB since some clients refuse a larger frame. It refuses any
  `Origin` header, lists and attaches only
  the host's tabs, makes `Target.createTarget` itself (Electron has none), answers a
  tab session's `Storage.*Cookies` and `*.setDownloadBehavior` over the tabs' own
  session (sent to the tab's debugger they fall back to the default context, which in
  Electron is the app's signed-in session), refuses `Tracing.*` and any method naming
  a browser context, and adds
  `LangAlpha.setChoices`, `LangAlpha.eraseSignins` and `LangAlpha.status` (version 3
  serves the shown tab as video, below). Its port and
  token go in `browser-host` in the helper's folder (mode 0600, rewritten if remote
  control recreates the folder, at once when the runtime asks a running app for the
  browser, removed on quit), which the runtime reads at every
  command, since the token changes with each launch.
- **Video** (`video.js`). The gate serves the tab the app shows as H.264 at its token's
  path with `/video` added, for one consumer, the runtime's video hub (`video.js` closes
  the socket before a new one, and the gate's close closes it), which sends it to the
  viewers on other devices; the person on this Mac keeps the native view. While that socket is open a hidden window captures the tab: its page
  (`encoder.html`) calls `getDisplayMedia`, which only that window's own in-memory
  session answers, with the tab's main frame, once per capture main grants, so no page of
  the app's or the tabs' can capture a tab. It encodes with WebCodecs on the hardware
  encoder (`prefer-hardware`, realtime, Annex B, the runtime's `kbps`) and keeps the last
  frame, so a keyframe asked for while the page is at rest goes out at once. A capture
  asks for the view's own pixels, never more (Chromium would raise the page's
  `devicePixelRatio` to fill them, which the native view shows too), within H.264 level
  5.1. It captures again when the front tab changes (`front`), resizes the capture in
  place when the view does, and refuses (`unavailable`) where there is no hardware
  encoder, and the viewers then get frames. `encoder.js` takes the page's globals as
  arguments (`createEncoderPage`), so Node tests it against fakes. The socket closing
  ends the capture and the window. The wire is in `video.js`'s header comment.
- **Launch.** `--browser-host` starts the gate with no window and no Dock icon, which is
  how the runtime starts a closed app (`open -n -g -a <app> --args --browser-host`,
  never `-j`, which hides it and stops it painting). A launch with windows starts the
  gate too, and a second launch with the flag only makes sure it runs. Which platforms
  host the browser (a Mac only) and whether a launch is the runtime's are
  `createBrowserHost`'s, not `main.js`'s, and a quit while the gate is still starting
  tears down what the start built once it lands.
- **The page** (`view.js`). `showBrowser(bounds)` moves the active tab into the main
  window over the Browser tab's stage, `hideBrowser` parks it. Web UI cannot draw over a
  native view, so an overlay opening over it calls `coverBrowser(true)`, which parks the
  view and answers a still the page draws in its place (`lib/overlayLayer.ts` in the
  web app, held by every overlay primitive while its rect crosses the stage). A tab
  that comes to the front under a cover stays parked, and one that comes there while
  the page is captured is captured instead; a cover lifted meanwhile, or a view parked
  or moved to another window, hands out no still. Placed before there is a tab, the
  first one to come to the front is drawn there. The person's first click or key in the
  shown tab (never a scroll or a pointer passing) is `onBrowserTouched`, which takes
  control, armed again by each `showBrowser`; once the page says whether they hold it
  (`setBrowserHeld`), a transparent view over the tab (`shield.js`) keeps all their
  input off a page they do not hold, so that touch only takes it; any input of theirs there is
  `onBrowserActive` at most every ten seconds, which keeps their hold alive; Shift+Esc
  and Cmd+T (Ctrl+T elsewhere) are `onBrowserKey` (`hand-back`, `new-tab`; the agent's
  own keys stay the page's), which also gives the keys back to the app's page, for the
  new tab's start page or past a page handed back. Every
  member is feature-detected, so an older shell keeps the stream, and one older than
  `onBrowserKey` hands back through `onBrowserHandBack`, which this shell keeps as
  `hand-back` alone for a server's older web.
- **Google's sign-in** refuses an embedded browser. On its sign-in page the Browser tab
  offers the person's own Chrome-family browser (`openChromeSignin`): started on a
  throwaway profile with its DevTools port on loopback and no automation switch, it is
  polled at the browser level only, never a page, and closed once Google's account
  cookie appears, when Google's cookies go into the tabs' session and the tab, if it is
  still on Google's sign-in page, goes on to the sign-in's `continue`. Cookies of a
  sign-in that the tabs were signed out of meanwhile (an erase, a switch of the choice,
  the browser's own session gone with its last tab) are dropped. The cookies are read over DevTools rather than from the
  profile's file, whose key depends on the browser's version and folder. Two launch
  details decide whether Google lets the person in. The DevTools port is one the app
  picks, never `--remote-debugging-port=0`, which Google refuses at the email step
  every time (a browser on a named port writes no `DevToolsActivePort`, so the port is
  asked at `/json/version`). And the browser runs under the account's own HOME, where
  its login keychain is, whatever HOME the app was given.

## Menu bar and notifications

The shell keeps one more window than the user sees: the **menu bar window**, the app's
`/desktop/menubar` page with `windowRole` `menubar`. It is made once the app has been
reached (`reachedApp` on SaaS, a server on OSS), and lives until the app quits; closing it
hides it, and turning the icon off takes the icon away and leaves the window. It is
reloaded while hidden after a sleep or a locked screen, since its feed may have died
quietly and a web deploy since then left it on old code.

**The page has to call in before it is shown.** A server whose web build predates the
menu bar answers `/desktop/menubar` with its whole app, so the panel opens only once the
loaded page has called one of the menu bar's methods (it sends its tray lines as it
mounts, signed in or out); until then the main window stands in. A page that routes
itself away in place, or never calls in within 30s, is unloaded and tried again when the
main window next reaches the app.

It has two jobs. It is the panel the menu bar icon opens, and it is **the one page that
posts notifications**: it holds the user's feed whether or not any other window is open,
so a run that finishes with every window closed still reaches the user. The main window
never notifies. The page asks (`notify`, `clearNotifications`, `setAttention`,
`setTrayItems`); the shell filters by the user's desktop settings, holds back a
notification for a thread the focused main window is showing (`watching`), draws the
badge, and owns the click, because a click has to raise a window the page cannot reach.
Each notification's `id` is its thread's, so a background run's silent "running" note is
replaced in place by its result, and one held back takes down the note it would have
replaced.

Every one of those methods is refused by main unless the sender is the menu bar window
showing the app's own origin, in its main frame (`appSenderWindow` in `sender.js`): the
bridge is the same in every window, so the window decides, never the message. A link out
of the panel is an `open` for the main window, carried out by its page in place rather
than as a reload over a turn that may be streaming; anything else goes to the browser.
The panel never navigates away from its page. It keeps default background throttling and
is made with `paintWhenInitiallyHidden: false`, so the page can read its own visibility,
from its first load, and stop polling quotes while hidden.

**Menu commands** go the other way: File › New Thread, Go › Market and the rest are sent to
the main window's page (`onMenuCommand`), and each is enabled only once that page declared
it (`setMenuCommands`), so a build that predates a command shows it greyed rather than as
a key that does nothing. A new document declares afresh. `open { path }` is the exception:
the shell loads the path itself when the page does not take it. With no main window every
command is enabled and opens one, then waits for its page to declare the command.

**A pack's items follow the server.** Go › Market and Orders, Market Glance in the menus
and the Dock menu, and the icon menu's lines and finance panel sections belong to the
finance pack (`PACK_ITEMS` in `packItems.js`), and show only while the app offers it. The
main window's page and the menu bar's say which packs they offer once the server's
features have answered (`setPacks`); the answer counts only for the app origin that gave
it, so a switch to another server shows every item again until its page says. Until then,
and with a page too old to say, every item shows, as a server from before packs ran them
all. An answer that keeps the same items rebuilds nothing. Hidden, not greyed: greyed
already means a page that has not declared the command yet. The settings keep a hidden
section or line, so a server that runs the pack again shows the user's choice.

**Desktop settings** (`desktop` in the store; shape and validation in `desktopSettings.js`)
are edited from the app's Settings and kept here, because the shell is what acts on each.
Read back field by field like every other key, so one bad value in a hand-edited file
costs that field. A change applies live and is sent to every window showing the app
(`shell:desktop-settings`). The view carries `support`, what this platform can do, so the
page offers only switches that work, and `shortcutError` when the accelerator would not
register.

- `menubar`: `enabled`, `items` (what sits beside the icon, in order: `{ kind: 'portfolio' }`
  or a quote `{ symbol, kind: 'index' | 'stock' }`, an index bare as `GSPC`; deduplicated,
  at most 8), `style` (`rotate` or `side`), `rotateSeconds` (2 to 30), `show` (`change`,
  `price` or `both`), `extendedHours`, `logo` (macOS only, `support.trayLogo`).
- `panel`: `sections` (all four of `market`, `portfolio`, `watchlist`, `agent` exactly once,
  in display order, each with `visible`), `tiles` (at most 4 quotes), `watchlistId` (null
  for the default list), `watchlistRows` (1 to 10).
- `badge`: `count`, `dot` or `off`, the app icon's badge for what `setAttention` counts.
  Each platform draws the nearest it can (`shownBadge`, by the `badge` trait): the Dock all
  three (the dot is a `•` badge), a Windows overlay a dot or nothing, the Unity launcher
  a number or nothing. Electron draws no other Linux badge, so none is offered there.
  `support.badge` lists what it can draw, and the view's `badge` is the one drawn, so a
  Windows view of `count` reads `dot`.

Lists are repaired rather than refused: a bad or repeated entry goes, a section left out
is put back where the previous settings had it, a number out of range is clamped. A patch
is one level deep and replaces whole arrays (`items`, `sections`, `tiles`).

**The lines beside the icon.** The menu bar page formats each item as a line
(`NVDA −5.60%`, `Port +0.42%`) and hands the shell the list (`setTrayItems(items,
{ refreshMs })`); the shell lays them out (`layout` in `tray.js`, pure) by the settings'
`menubar.style` and `menubar.rotateSeconds`, never by anything the page sends. On macOS `rotate` is one slot turning
every `rotateSeconds`, each frame padded to the longest line and drawn in the monospaced
system font so the status item never changes width; `side` is the first three, two spaces
apart; one line is static. Rotation lives in the shell, and so does the clock that asks for
fresh lines (`shell:tray-refresh` every `refreshMs`, clamped to 10 s to 10 min, while there
are lines and the icon is shown), because the page is a hidden window, and a hidden page's
timers are throttled to once a minute: a four-second slot would sit for sixty. A refresh
that brings new lines keeps the slot and its timer running rather than restarting them.
Both timers stop when the icon is hidden and at quit. With nothing chosen in
`menubar.items` the icon stands alone whatever the page sends, and a settings change
re-lays or clears the lines at once rather than when the page next reports. With
`menubar.logo` off the lines stand alone (an empty image, and no leading space), but only
while there are lines: a status item with neither image nor title is a sliver nobody can
find to click, so the logo returns whenever the title is empty.

**The icon's menu** (a right-click on macOS and Windows; the icon's only menu on Linux):
Open LangAlpha; "In the menu bar" and each item, checked, a click removing it; "With more
than one" (Rotate, Side by side); "Panel sections" (a checkbox each, toggling `visible`);
Customize… (`open-settings` in the main window); Quit. Each click edits the settings
through the same path as a page's patch, so every window hears it. macOS and Windows build
the menu per click; Linux's sits on the icon and is rebuilt on every settings change and
whenever the lines change.

**Closing** (`lifecycle.js`). The hidden window means `window-all-closed` no longer fires
once it exists, so every user window's `closed` decides instead (`afterUserWindowClosed`),
by `traits.lastWindowClosed`: the app, the
account window, the server picker, and on Linux the Market Glance window, which is one of
the user's windows there. `activate` and `second-instance` look for the user's windows,
not all of them (counting the hidden one left a Dock click with nothing to open). A quit
marks itself before the windows close, including the Squirrel install path on macOS,
which closes them before `before-quit` fires, and that lets the menu bar window close.
It commits to nothing else: a page's `beforeunload` can still cancel the quit (the app
holds one over unsaved edits), which reaches the shell as `will-prevent-unload` on a user
window, and the shell then drops the flag and makes the menu bar window again. The icon,
the shortcut, the sign-in callback server and the update timer go only in `will-quit`,
once the quit is certain, each registered with `onWillQuit`. What must finish before the
process goes registers with `onDrain`, which holds `will-quit` until it settles and then
quits again; the bundled stack's stop is the one. The menu bar page itself can never hold
a quit up.

**The panel** is 380 wide and as tall as its page (`enablePreferredSizeMode`,
`preferred-size-changed`), from 260 up to the screen's height less a margin, re-anchored
to the icon as it grows; past that the page scrolls inside it, with no scrollbar drawn. The
math is `panelSize` and `panelPosition` in `panelGeometry.js`. On macOS it is a
non-activating panel, so opening it makes it key without activating the app: the app the
user was in stays frontmost, Esc reaches it, and a click anywhere else resigns key, the
`blur` that hides it.

The shell logs one `[notify]` line per notification decision and per click (kind, the
thread id's first 8 characters, shown or the reason; never a title or body) and one
`[menubar]` line per load of the menu bar page, with its status.

The platform facts behind this table are `traits()` in `platformTraits.js`. The modules
take that object rather than reading `process.platform`, so a test hands one another
platform's answers directly. Any platform other than macOS and Windows is treated as Linux.

| | macOS | Windows | Linux |
|---|---|---|---|
| Icon | template image; click opens the panel under it, right-click the menu | the app's colours; click opens the panel beside it, whichever edge the taskbar is on, right-click the menu | a menu only (the lines, Open Market Glance…, Open, the menu's settings, Quit), since an AppIndicator reports no clicks; Market Glance is the same page in an ordinary window |
| Menu bar text | beside the icon: one slot rotating every `rotateSeconds`, padded and monospaced, or the first three side by side | the tooltip: the app's name, then a line each, as many as fit in 127 characters | disabled items heading the icon's menu |
| Notifications | replaced by id, subtitle, Open / Mark as read | replaced by id, subtitle folded into the body, Open / Mark as read; the AppUserModelID is the bundle id, which the installer's shortcut carries | title, body and click; no replace, so a run's start is not shown |
| Badge | Dock badge, and a Dock menu of New Thread, Market Glance and up to five threads | an overlay dot on the taskbar button, and a jump list New Thread (`--command=new-thread`, read from the launch's own argv and in `second-instance`) | `setBadgeCount`, under Unity only |
| Last window closed | keeps running | keeps running in the tray when the icon is on and `keepRunningInTray` (telling the user once), else quits | quits |
| Open at login | the login item; a login launch opens no window | the Run key with `--hidden` | an XDG autostart entry with `--hidden`, pointing at the AppImage when there is one |
| Global shortcut | toggles the panel | toggles the panel | X11 only: Wayland lets no app grab a key outside its windows |

A login launch opens only the menu bar presence, and only where there is one: an app
reached before, and on Windows and Linux the icon on, since without it a hidden launch is
an app the user cannot find. A dev run registers no login item, since it would register
Electron's own binary.

The tray icons are committed under `resources/` (`tray*.png`, `trayTemplate*.png`),
because the shell loads them at runtime; `pnpm run tray-icons` regenerates them from the
logo, and `electron-builder.yml` packs only those from that directory.

## The bundled stack (OSS, macOS and Linux)

**What it is.** `scripts/bundle-backend.mjs` builds a tree that `scripts/build.mjs` adds
as `extraResources`, at `Resources/backend/`:

| | |
|---|---|
| `python/` | python-build-standalone through `uv python install`, relocatable, with the locked dependencies installed into the prefix from `uv export --frozen --no-dev`. Not a venv: those record the absolute path they were made at |
| `app/` | the backend's source and everything it reads from its tree, with each folder `config.yaml`'s `pack_roots` names, from `git ls-files`, so an overlay or a `.env` cannot come along |
| `web/` | `web/` built with `VITE_HOST_MODE=oss`, no API base, and the packs the staged backend runs (its `config.yaml`'s `packs` as `VITE_PACKS`, whatever the builder's `web/.env` says), served by the backend itself through `LANGALPHA_WEB_DIST`, so API and app are one origin |
| `pg/` | Postgres 18 from zonky's embedded-postgres-binaries on Maven Central, pinned by SHA-256. Its macOS archives are EnterpriseDB's own signed builds, thinned here to one architecture |
| `valkey/` | built from the pinned source tag, since the project publishes no macOS binaries |

Bytecode is compiled into the tree with `--invalidation-mode unchecked-hash`. A tree in a
signed bundle or an AppImage mount cannot be written, so a stale timestamped `.pyc` would
be recompiled on every launch by the server and by each MCP subprocess.

**One architecture per build.** The tree is native code for the machine that built it, so
a bundled build rewrites the targets to that one architecture and the workflow runs on a
runner of each. `build.mjs` then checks what actually reached the package
(`verifyPackedTrees`): the file count, and the architecture of every Mach-O and ELF in it,
read from their headers. It also drops the zip on a build with no feed, because only the
updater reads it; the config edits a tree needs are `bundleConfigEdits`.

**Native files are read in one place**, `scripts/native-files.mjs`: `readNative` parses a
file's headers once into `{ format, slices: [{ cpu, filetype, minOS }] }`, and `walkFiles`
lists a tree without following symlinks. The architecture and macOS checks, the thinning of
Postgres and the signing plan are each a filter over that.

**Windows has no bundle**, and neither does `DESKTOP_BUNDLE_BACKEND=0` or an ordinary
`pnpm run build` (`=1` forces one for that). A build with no tree shows the server form
alone, the way it always has.

**The order** is `prepare`, `init` on a first run, `database`, `cache`, `migrate`, `server`,
each named on the first-run page while it runs and in the failure if it fails, with the
tail of its log, **Reveal Logs** and **Try Again**. Logs are in `userData/logs`, rotated at
10 MB, three old files each. Data is in `userData/stack`. A login launch starts the stack
with no window, which a failure still opens, and the menu bar page loads only once the
stack is up.

- **The environment is built, never inherited** (`plan.backendEnv`). A shell's exported
  keys would otherwise reach a backend whose only keys are the ones saved in setup.
  `PYTHON_DOTENV_DISABLED` is set because `load_dotenv` walks up from the source file, and an
  app sitting in a project folder would pick up that project's `.env`.
- **The backend's port stays the same across launches** (`stackPort`). Postgres and Valkey
  take a new free port each launch, loopback only, but this one is the app's origin, and a
  browser keys everything it stores by origin.
- **The encryption key is generated once** into a 0600 file and never replaced, with a
  damaged file reported rather than regenerated: a new key would make every saved provider
  key unreadable.
- **Migrations run on every launch**, the base's chain and then each pack's
  (`python -m src.packs.migrate upgrade`). Some of them commit outside the run's
  transaction (`autocommit_block`), so a failure partway cannot roll back. When a tree's
  migrations, a pack's included, differ from the last set that ran (`migrationsDigest`),
  the data folder is copied first, by clone where the filesystem can, and a failure puts
  it back and says so. A launch that finds that copy still there knows an upgrade was cut
  off and restores it before anything else.
- **Data a newer release migrated is refused** before any migration runs, with nothing
  changed: the base's or a pack's version table names a revision this tree's chains do
  not have (the runner's `unknown`, exit 3; `REVISION_CHECK_ARGS` in `stack/plan.js`).
  Otherwise an older app opened on that data fails partway through the upgrade with
  "Can't locate revision". Checked only when the migrations changed since the last run,
  or for a database the app does not manage.
- **Another Postgres major's data folder is refused**, off `PG_VERSION`, before anything
  touches it. There is no upgrade path yet: moving the bundle to a new major needs one, and
  until it has one such a build cannot open an existing install's data.
- **`postmaster.pid`**: Postgres cleans up after itself only while the pid in the file is
  dead, and after a reboot that number can belong to anything. A process counts as ours
  only if it is a postgres on this very data folder, and anything else clears the file. A
  Homebrew postgres on the same machine is never signalled.

**No orphans, however the app goes.** Postgres and Valkey read nothing from stdin and macOS
has no parent-death signal, so each child gets a guard (`children.js`), a small shell on a
pipe only the app holds. When the pipe closes the app is gone, and the guard signals the
child, then kills it at its deadline. That covers a `kill -9` and a crash. A quit, an update's
included, closes the windows through their pages' unload guards and then waits at
`will-quit` (`lifecycle.onDrain`) for the server, Valkey, and Postgres with its fast shutdown,
in that order, since the server writes its running turns' resume records on the way down.
Restart Now on Linux stops the stack before it installs (`updater.restartToInstall`), because
electron-updater replaces and starts the AppImage there before the app quits; Squirrel.Mac
replaces the bundle only once the process has gone, so the drain covers it.

Choosing the stack is stored as `stackMode: 'bundled'` and takes effect once it is up, so a
switch from a server leaves the app on that server through the start and after a failure.
Its origin is never written to `serverUrl`; builds that did are cleared of it on launch.

**Only the app is the owner.** The bundled server takes a request with no token for its one
user only when it carries the launch's secret, which `stack/owner.js` adds to every session's
requests to that exact origin through `webRequest.onBeforeSendHeaders`, so a container on the
Mac, which can reach the server and name any Host, is refused. A session holds one such
listener and a second replaces the first, which would leave the app refused: add any other
request header in that listener.

**Staying up.** A child that dies is restarted on a widening delay and on the same port,
since the others hold connections to it, and after five deaths in two minutes the first-run
page says which one it was. On wake, a server that stopped answering is restarted.

**Built-in MCP servers.** They declare `uv run python plugins/...` for a checkout, and this
tree has no uv and no project for it to find. `LANGALPHA_STDIO_OWN_PYTHON` makes the backend
run those on its own interpreter (`_stdio_launch` in `mcp_registry.py`), for this spawn only.
No uv ships, because nothing on this side needs one: third-party `uvx` and `npx` servers run
on the computer, where each provider supplies those tools, including the `local` one.

**Signing** (`scripts/sign-mac.mjs`). electron-builder's signer would sign every file it
calls binary, which in this tree is every `.pyc` and font, so the tree is excluded from its
walk and only Mach-O files, found by their headers (`readNative`), are signed here with hardened runtime and
a timestamp. Python's executables get `resources/entitlements.python.plist`, the JIT pair
wasmtime and ffi closures need. Postgres and Valkey get the empty
`entitlements.native.plist`. Nothing gets `disable-library-validation`: every library is
signed with the app's identity.

**Minimum macOS** is `MACOS_MIN` in `scripts/bundle-backend.mjs`, 13.5: Postgres asks for
13.0 and the Node inside Playwright's wheel for 13.5. Left to defaults, a compiler targets
the macOS it runs on and uv picks the newest wheel that macOS takes, so a tree built on a
current Mac refuses every older one, and nothing about that shows on the machine that built
it. So Valkey is compiled with `MACOSX_DEPLOYMENT_TARGET`, wheels are chosen with
`--python-platform`, the app declares it as `LSMinimumSystemVersion`, and `checkTreeMacOS`
fails the build on any Mach-O in the tree that asks for more.

**The release launch check** (`src/stack/smoke.js`). With `LANGALPHA_DESKTOP_SMOKE=1` the
packaged app opens no window: it starts the bundled stack as a first launch does, asks for
the setup status and the web app, stops, and exits 0 or 1. It is the only test that runs
what the tree carries, so the release workflow runs it on every package it builds, through
`scripts/smoke-packaged.sh [profile-dir]`: that finds the app for the platform, gives it a
`--user-data-dir` of its own, and skips with exit 0 a package that carries no stack
(Windows, a thin build). A build with no stack exits 2 in this mode rather than open the
server picker and wait.

**Linux.** Everything is read-only in an AppImage's mount and its path changes each launch,
so nothing persists a path into the tree and data stays in userData. Valkey links against
the build machine's glibc, which is why the workflow builds on the older `ubuntu-22.04`.
Postgres refuses to run as root, which reaches the user as that step's failure.

**Running one from a checkout:**

```bash
node scripts/bundle-backend.mjs --out /some/dir/backend
LANGALPHA_DESKTOP_BACKEND_TREE=/some/dir/backend pnpm exec electron . --user-data-dir=/some/dir/profile
```

Keep the tree outside a checkout that has a `.env` above it, and use a profile of its own.
Three more overrides are for testing: `LANGALPHA_DESKTOP_PG_URL` uses a Postgres you already
run, `LANGALPHA_DESKTOP_PG_PREFIX` with `LANGALPHA_DESKTOP_PG_MAJOR` takes the binaries from
elsewhere, and `LANGALPHA_DESKTOP_VALKEY_BIN` does the same for Valkey.

## Updates

A build learns where to look in one of two ways, and needs exactly one:

- `app-update.yml`, written into the package by electron-builder when a `publish`
  target existed at build time. This is the normal path.
- `updateFeed` in the desktop config, which overrides it.

`electron-builder.yml` carries `publish: null` because where a build looks for
updates is deployment configuration, not source: the feed arrives as
`DESKTOP_UPDATE_FEED` and `scripts/build.mjs` rewrites the config for that one
build. **Supplying a feed is what makes electron-builder emit an update manifest
at all.** Without it there is no manifest, and a build with no manifest installs
perfectly and then never updates, which is why the build script fails hard when a
feed was set but no manifest came out.

**A Mac manifest also names the oldest macOS its app runs on** (`minimumSystemVersion`,
`scripts/update-floor.mjs`), which electron-builder leaves out. An installed app refuses an
update that needs a later macOS than it has; with nothing named, it would install one that
cannot open. The value is read off the packaged app, so an Electron that raises the floor
stops the build until its Darwin version is listed.

**The feed is https** (`scripts/feed-url.mjs`, checked by both `build.mjs` and
`write-build-config.mjs`), or `file://` or `http://` on loopback to rehearse an
update. On Windows and Linux it is all an update is held to: electron-updater
checks an installer's signature only against a publisher the build names, which an
unsigned build does not, and an AppImage's not at all, so the manifest's sha512 is
the whole check and the manifest comes from the feed.

**The manifest is named for the update channel, which electron-builder reads off the
version's prerelease tag** (`appInfo.channel`): `0.2.0` writes `latest-mac.yml`,
`0.2.0-rc.1` writes `rc-mac.yml`. The guard derives that same name instead of globbing
`latest*`, and so does every step of the release pipeline that collects or uploads a
manifest. Getting this wrong is not a corner case: shipping a prerelease through the real
pipeline is how that pipeline is meant to be rehearsed, and the first run to do it failed
all three platforms on a guard demanding a filename the build had no reason to write.

Distribution has two halves: the GitHub release is where a person downloads the
app, and the feed host is the only thing an installed app reads. Publishing one
without the other is a silent no-op.

A bundled OSS build updates like any other, through `DESKTOP_UPDATE_FEED`, with the zip
at about the size of the installer and migrations run by the launch that follows.

**An update is offered in the page, not in a dialog.** Once one has downloaded (or, in
notify mode, been found), `updater.js` sends `shell:update-state` to every window
showing the app, and the sidebar shows Update ready above the account (`AppUpdate.tsx`
in the web app). Its panel says what a restart does before doing it: with the bundled
stack (`stopsServer`) the running turns, background tasks and commands on this computer
that it pauses, read from `GET /api/v1/users/me/running-work`, and against a server
elsewhere that the turns keep going. A page asking `shell:get-update-state` is what
marks its window as showing the button, so the native prompt still appears where the
loaded web app predates it. A page that takes the button down (`shell:hide-updates`, as
its phone layout does when zoom narrows the window, and as the sidebar does while it is
hidden) gets the native prompt once per
update, unless a page shows the button again within a second, as a sidebar collapsing
to its rail does; a new document in that window gets five seconds to boot and ask. The
panel links the version's release when the build was
given a releases page (`DESKTOP_RELEASES_PAGE`, read as `releasesPage`): the tag
`desktop-oss-v<version>`, or `desktop-oss-nightly` for a nightly. A turn the restart
stops is resumed by the next launch, as after any graceful server restart (`restart_drain.py`).

**Automatic updates can be turned off** (`automaticUpdates` in the desktop settings, on by
default), from Settings or from the switch in the update panel, both writing the same
setting through `shell:set-desktop-settings`. Off, the timed check still runs and the
sidebar offers what it finds as Update available; nothing downloads until the person
clicks Download (`downloading`, then `ready`), and only that update installs on quit.
One that downloaded before they turned it off waits for a restart they choose
(`installsOnQuit: false`), except on a Mac, where Squirrel.Mac took it as it landed and
it still installs on quit, which the panel then says. Turned on again, an update already offered starts downloading.
The row shows only in a build that downloads its own updates (`support.automaticUpdates`),
never in notify mode.

**The OSS feed carries two channels, stable (`latest*.yml`) and nightly (`nightly*.yml`).**
A nightly is `<stable patch + 1>-nightly.<UTC yyyymmddHHMM>`, above the release it follows
and below the next. Version order has to be commit order too, so a nightly builds only a
commit at or past the last stable release and the last nightly, and a stable release
publishes only from one at or past the nightly. A stable release outranks the nightly
before it, and an install on the nightly channel reads only the nightly's manifests, so
a nightly run builds even the commit the nightly already has when the version it was
titled with (`nightly-refs.sh version`) is below stable, and the release starts a
nightly run as it finishes. An install follows the channel its running version came from until
the person picks the other under Update Channel in the menu (`updater.pickChannel`,
stored as `updateChannel`). **No channel move ever downgrades**: electron-updater's
`channel` setter turns `allowDowngrade` on, and `applyChannel` turns it back off, because
an older backend cannot run on a database a newer one has migrated. A nightly moved to
stable stays until a stable release passes it. A pick holds back an update the other
channel downloaded, except on a Mac: electron-updater hands a download to Squirrel.Mac
as it lands, and nothing takes that back, so the pick says that update still installs on
quit. A release candidate (`-rc.N`) follows its own `rc*.yml` until someone picks a channel.

Two workflows in this repository publish the OSS edition, both building through
`.github/workflows/desktop-build.yml`: `desktop-release.yml` a versioned release, by
hand, and `desktop-nightly.yml` each night's build of the newest main commit whose tests
passed. What they sign, notarize and publish to comes from the `desktop-release` and
`desktop-nightly` environments, whose secrets and variables the workflows' headers list,
so each environment's branch rule (and, for a release, its required review) stands
between any other workflow and those credentials. Both environments set
`DESKTOP_UPDATE_FEED` to the same address: picking a channel changes which manifest an
install reads, never where it reads it, so a nightly on a feed of its own is one no
install can move to or from. The nightly's commit is the `desktop-oss-nightly` tag, moved
before the feed's manifests so it never trails them and never moved back; a stable release
likewise tags its commit before its manifests go up, while the release is still a draft. Both workflows read these tags
through `scripts/nightly-refs.sh`, which stops them when the nightly tag is gone but the feed
still serves a nightly. Their feed steps are shared scripts,
`scripts/feed-*`. Each part is optional: without a certificate the
builds are unsigned, without a feed they never update themselves, and the notes it
writes say which. That is what keeps it useful to a fork, which sets whichever it has.
The hosted edition is released separately from this same source, so a change here
reaches both, and `scripts/` is shared: nothing under it is dead code merely because
this repository's own workflow does not call it.

**The two editions cannot share a feed.** electron-builder names a manifest for
the channel and nothing else, so two editions publishing to one feed root both
write `latest-mac.yml` and the second overwrites the first. Whichever wins then
hands its own archives to both, and a self-hosted install updates itself into the
hosted app: same version, same filename shape, different product. Each edition
needs a feed root of its own, and the `extraMetadata.name` in
`electron-builder.yml` for the same reason one layer down, since electron-updater
names its download cache from the package name.

Applying a macOS update needs a Developer ID signature, and Squirrel.Mac checks
the incoming build's against the running one's: a Team ID that differs is
refused. So an unsigned install can never be updated into a signed one, and
changing enrollment type later strands every install already out there.
Everything up to the signature is verified: the packaged app fetches its
baked-in feed, recognises a newer version, downloads it and verifies the sha512.

**Signing and notarization are two switches and a release needs both.** The
certificate is what makes `codesign --verify` pass, and it says nothing about
whether Apple has ever seen the bundle; the notarization ticket is what
Gatekeeper asks for on first launch, so a signed build without one is refused
exactly like an unsigned one. `electron-builder.yml` commits `identity: null`
and `afterSign: null`, because someone with neither credential still has to be
able to run `dist`, and `scripts/build.mjs` replaces each line when the
credentials for it arrive: a certificate in `CSC_LINK` or `CSC_NAME` for the
first, and a complete notarytool authentication for the second (an Apple ID with
an app-specific password, an App Store Connect API key, or a keychain profile).
A partial set counts as none, since notarizing with nothing to authenticate
with packages for twenty minutes and then fails at the submission.

**Notarization is ours, not electron-builder's.** Its own notarizer (`notarize`,
committed `false` for good) holds one connection to Apple for the whole queue,
often half an hour, and fails the build when one request in it drops, which the
Intel runners do often enough to fail releases. `scripts/notarize.mjs` uploads
and waits in separate calls and retries only the one that failed, so a lost
wait waits on the same submission again; stapling is retried too, since the
ticket comes from Apple as well. It notarizes the `.app` as the `afterSign` hook,
before any target is built from it, so the DMG and the updater's zip carry the
stapled app.

**So is the signer's retry.** Every codesign asks Apple's timestamp service to
countersign, and that service stops answering for minutes at a time
(`A timestamp was expected but was not found`). electron-builder's signer retries
three times within about thirty seconds, so `scripts/sign-mac.mjs`, the signer of
every build with the helper or a bundled backend (all of CI's Mac builds), calls
`@electron/osx-sign` itself and retries each codesign that failed for a timestamp on
notarization's schedule (`scripts/retrying.mjs`); any other failure is thrown at once.

`CSC_NAME` takes the certificate's name **without** the `Developer ID
Application:` prefix that `security find-identity` prints, which is the whole
string a person naturally copies. electron-builder picks the type itself and
rejects the prefixed form, and it does so after unpacking Electron rather than
at startup, so the mistake costs a few minutes each time:

```bash
CSC_NAME="Your Company (TEAMID)" pnpm run dist
```

The check after the build splits the same way. `codesign --verify` passes on a
bundle Apple has never seen, so a notarized build is also put through
`xcrun stapler validate`, and the missing staple is the failure that otherwise
reaches a user as an app that will not open.

**The disk image needs the same two gates as the app it carries.**
The `.app` is notarized before the DMG is built around it, so the
image itself is never submitted; Gatekeeper assesses a downloaded image on its
own signature, and refuses an unsigned one however well notarized its contents
are. `dmg.sign: true` covers the first gate (it is off by default), and
`scripts/build.mjs` submits and staples each image after electron-builder
returns for the second. Only the first-time install was ever affected: the
updater reads the `.zip`, which carries the stapled app, so auto-update looked
healthy while every fresh download was refused.

An image is assessed with a different question than an app: `-t open --context
context:primary-signature` rather than `-t exec`. Ask the wrong one and a
correctly notarized DMG reports a verdict that does not mean what it looks
like.

## Conventions

- **Classify by origin, not by path.** A path like `/account` only identifies the
  account console in dev, where a proxy stitches both SPAs onto one host; in production
  they are separate origins.
- **The window background must equal `--color-bg-page`.** Electron cannot remove the
  gap between frame and paint during a live resize, only match its colour, which is why
  the page pushes its resolved theme down through `setTheme`. If `tokens.css`
  `--background` moves, move `src/theme.js` with it.
- **The bridge is feature-detected, never version-detected.** The shell updates on a
  slow cadence while the web app deploys continuously, so a new web build must never
  require a new shell. Behaviour with no method to look for is a word in
  `capabilities`.
- **Nothing auth-related is exposed to the page.** The shell drives sign-in itself, so
  neither SPA needs, or gets, a way to.
- **A sandboxed preload cannot require arbitrary files.** Its resolver is limited to a
  few Electron built-ins, and a throw there takes the whole bridge down silently. So
  the version comes from main, with the rest of what a window tells its page.
- **What a window tells its page is asked of main, never put on the command line.**
  The preload's `shell:window-facts` (sync IPC) is answered from the sender's
  WebContents (`recordWindowFacts` in `pageFacts.js`): version, frame, scheme, console
  returns. `additionalArguments` belong to the renderer process, and a page can land
  in a process launched without its window's; shells through 0.3.0 read every switch
  as absent there, so the page was told `native` in a frameless window and drew its
  logo under the window buttons. `index.html` reads version `0.0.0` as that case.
- **Packaging resources live in `resources/`, not `build/`.** The repo-root
  `.gitignore` has a Python `build/` rule that silently swallows it.

## Status

macOS is built and verified end to end, including the outage page and the update
path. Windows and Linux targets are declared in `electron-builder.yml` and run in
CI, but are not signed and have not been exercised by hand. The bundled stack's own
status: its signed and notarized form, Intel Macs and Linux have not yet been run.

The menu bar, notifications and menu commands are written Mac first; their Windows and
Linux halves follow the table above and are covered by the suite's pure parts (panel
placement on every taskbar edge, the notification decision, the autostart entry), not by
a run on either system.

The signing and notarization switches above are wired and exercised on CI: both
`.app` bundles and both disk images come back notarized and stapled, verified
with `stapler validate` and `spctl` rather than read off the build log. Windows
builds are still unsigned, so SmartScreen warns on first run.

Both editions ship a feed and update themselves, each from a root of its own. An
install that predates its edition's feed carries no `app-update.yml` and so never
polls: it takes one manual update to reach the feed, and everything after that is
automatic.
