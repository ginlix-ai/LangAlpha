'use strict'

const { app, Menu } = require('electron')

const { COMMANDS } = require('./commands')
const { role, t } = require('./language')
const { offers } = require('./packItems')

const separator = { type: 'separator' }

/** Electron's own Edit menu, written out: a role that brings its submenu words all of it in English. */
function editMenu(isMac) {
  return {
    ...role('editMenu'),
    submenu: [
      role('undo'),
      role('redo'),
      separator,
      role('cut'),
      role('copy'),
      role('paste'),
      ...(isMac ? [
        role('pasteAndMatchStyle'),
        role('delete'),
        role('selectAll'),
        separator,
        {
          label: t('menu.substitutions'),
          submenu: [
            role('showSubstitutions'),
            separator,
            role('toggleSmartQuotes'),
            role('toggleSmartDashes'),
            role('toggleTextReplacement'),
          ],
        },
        { label: t('menu.speech'), submenu: [role('startSpeaking'), role('stopSpeaking')] },
      ] : [
        role('delete'),
        separator,
        role('selectAll'),
      ]),
    ],
  }
}

/**
 * Every handler takes the window the menu event carries, never a module-level
 * "focused or main" lookup. Electron passes the window a menu item was invoked
 * against into `click`, and on a multi-window platform that is the only thing
 * guaranteed to be the one the user meant.
 *
 * The exception is a command (`onCommand`): those are addressed to the main
 * window's page whichever window has focus, since the main window is the only
 * one that runs the app, and they are enabled by what that page declared (see
 * `syncCommandMenu`).
 *
 * `packs` is what the app's page said it offers, or null until it has said;
 * an item of a pack it does not offer is left out (packItems.js).
 */
function buildMenu({
  isSaas,
  onChangeServer,
  hasBundledStack = false,
  onRevealStackLogs = null,
  onOpenAccount,
  onCheckForUpdates,
  updateChannel = null,
  onReload,
  onBack,
  onForward,
  onHome,
  onOpenInBrowser,
  remoteControl = null,
  onPauseRemoteControl,
  onResumeRemoteControl,
  onCommand = () => {},
  onGlance = () => {},
  menubarEnabled = true,
  onToggleMenubar = () => {},
  packs = null,
}) {
  const isMac = process.platform === 'darwin'
  const offered = (item) => offers(item, packs)

  // A command the main window's page carries out. Disabled until the page says
  // it handles it, so a build that does not shows it greyed rather than as a key
  // that does nothing.
  const command = (label, name, accelerator) => ({
    id: `cmd:${name}`,
    label,
    ...(accelerator ? { accelerator } : {}),
    enabled: false,
    click: () => onCommand(name),
  })

  // The kill switch for remote control, present only while this Mac is paired
  // (`remoteControl` is `menuState` from remoteControl.js). It lives here rather
  // than only in the app because the helper outlives the app's windows, and a
  // signed-out or unreachable app must still leave a way to stop it. The status
  // line is a disabled item, so it is rebuilt rather than relabelled: Electron
  // does not carry a label change to a menu macOS already shows.
  const remoteItems = remoteControl
    ? [
      {
        label: t('menu.remoteControl'),
        submenu: [
          { label: t(`remote.${remoteControl}`), enabled: false },
          separator,
          remoteControl === 'paused'
            ? { label: t('menu.resumeRemoteControl'), click: () => onResumeRemoteControl() }
            : { label: t('menu.pauseRemoteControl'), click: () => onPauseRemoteControl() },
        ],
      },
    ]
    : []

  const settingsItem = command(t('menu.settings'), 'open-settings', 'CmdOrCtrl+,')
  const updatesItem = { label: t('menu.checkForUpdates'), click: (_item, win) => onCheckForUpdates(win) }
  // `updateChannel` is `{ current, onPick }` where the install can move between
  // stable and nightly (updater.canPickChannel), and null where it cannot.
  const channelItems = updateChannel
    ? [{
      label: t('menu.updateChannel'),
      submenu: [[t('menu.stable'), 'stable'], [t('menu.nightly'), 'nightly']].map(([label, name]) => ({
        label,
        type: 'radio',
        checked: updateChannel.current === name,
        click: (_item, win) => updateChannel.onPick(name, win),
      })),
    }]
    : []
  // The picker is the OSS edition's only server setting, and a user who moved
  // their stack has no other way back to a working window. A build that carries
  // its own stack switches between that and a server here too.
  const accountItem = isSaas
    ? { label: t('menu.account'), click: onOpenAccount }
    : { label: hasBundledStack ? t('menu.runHereOrServer') : t('menu.changeServer'), click: onChangeServer }
  const stackLogsItems = onRevealStackLogs ? [{ label: t('menu.revealLogs'), click: () => onRevealStackLogs() }] : []

  const appMenu = {
    label: app.name,
    submenu: [
      role('about'),
      separator,
      settingsItem,
      updatesItem,
      ...channelItems,
      separator,
      accountItem,
      ...stackLogsItems,
      ...remoteItems,
      separator,
      role('services'),
      separator,
      role('hide'),
      role('hideOthers'),
      role('unhide'),
      separator,
      role('quit'),
    ],
  }

  const fileMenu = {
    label: t('menu.file'),
    submenu: [
      command(t('menu.newThread'), 'new-thread', 'CmdOrCtrl+N'),
      command(t('menu.newWorkspace'), 'new-workspace', 'Shift+CmdOrCtrl+N'),
      separator,
      { role: 'close', label: t('menu.closeWindow') },
      // Everything the macOS app menu carries, on the platforms that have none.
      ...(isMac ? [] : [
        separator,
        settingsItem,
        updatesItem,
        ...channelItems,
        accountItem,
        ...stackLogsItems,
        separator,
        role('quit'),
      ]),
    ],
  }

  const glanceItems = offered('market-glance') ? [{ label: t('menu.marketGlance'), click: () => onGlance() }] : []

  const viewMenu = {
    label: t('menu.view'),
    submenu: [
      // The page answers Cmd+B itself and takes the key, so a shell keeps it
      // out of the menu's hands while that build is loaded; the menu answers
      // only for a build that leaves the key alone.
      command(t('menu.toggleSidebar'), 'toggle-sidebar', 'CmdOrCtrl+B'),
      separator,
      // Not `role: 'reload'`: on the outage page that reloads the local error
      // file, which is the one moment someone actually reaches for ⌘R.
      { label: t('menu.reload'), accelerator: 'CmdOrCtrl+R', click: (_item, win) => win && onReload(win) },
      role('forceReload'),
      separator,
      role('resetZoom'),
      role('zoomIn'),
      role('zoomOut'),
      separator,
      role('togglefullscreen'),
      // macOS keeps it in the Window menu, beside the menu bar switch.
      ...(isMac || !glanceItems.length ? [] : [separator, ...glanceItems]),
      separator,
      // A shipping consumer app should not carry DevTools in its primary menu,
      // but the shell loads a remote page and a support conversation sometimes
      // needs it, so it moves rather than disappears.
      { label: t('menu.developer'), submenu: [role('toggleDevTools')] },
    ],
  }

  // The window is frameless on macOS, so the only way back is whatever the page
  // chose to draw. Back and Forward are the OS-level affordance that does not
  // depend on it; their enablement is kept current by the owner of the windows
  // (see syncNavMenu). The places below them are the app's own sections.
  const goMenu = {
    label: t('menu.go'),
    submenu: [
      {
        id: 'nav-back',
        label: t('menu.back'),
        accelerator: isMac ? 'Cmd+[' : 'Alt+Left',
        enabled: false,
        click: (_item, win) => win && onBack(win),
      },
      {
        id: 'nav-forward',
        label: t('menu.forward'),
        accelerator: isMac ? 'Cmd+]' : 'Alt+Right',
        enabled: false,
        click: (_item, win) => win && onForward(win),
      },
      { label: t('menu.home'), accelerator: 'Shift+CmdOrCtrl+H', click: (_item, win) => win && onHome(win) },
      separator,
      command(t('menu.chiefOfStaff'), 'go-chief-of-staff', 'CmdOrCtrl+1'),
      ...(offered('go-market') ? [command(t('menu.market'), 'go-market', 'CmdOrCtrl+2')] : []),
      command(t('menu.automations'), 'go-automations', 'CmdOrCtrl+3'),
      ...(offered('go-orders') ? [command(t('menu.orders'), 'go-orders', 'CmdOrCtrl+4')] : []),
      separator,
      { label: t('menu.openInBrowser'), click: (_item, win) => win && onOpenInBrowser(win) },
    ],
  }

  // `role: 'window'` with a submenu of our own: macOS still treats it as the
  // Window menu and appends the open windows to it.
  const windowMenu = isMac
    ? {
      label: t('menu.window'),
      role: 'window',
      submenu: [
        role('minimize'),
        role('zoom'),
        separator,
        ...glanceItems,
        {
          id: 'menubar-enabled',
          label: t('menu.showInMenuBar'),
          type: 'checkbox',
          checked: menubarEnabled,
          click: (item) => onToggleMenubar(item.checked),
        },
        separator,
        role('front'),
      ],
    }
    : {
      label: t('menu.window'),
      role: 'window',
      submenu: [role('minimize'), role('zoom'), role('close')],
    }

  // `role: 'help'` is what macOS hangs its menu search field off, which is where
  // a user goes when they cannot find a command. It shipped as a copy of the app
  // menu on the platforms that had one at all, so Help listed Quit.
  const helpMenu = {
    ...role('help'),
    submenu: [
      { label: t('menu.checkForUpdates'), click: (_item, win) => onCheckForUpdates(win) },
      ...(isMac ? [] : [separator, role('about')]),
    ],
  }

  return Menu.buildFromTemplate([
    isMac ? appMenu : fileMenu,
    ...(isMac ? [fileMenu] : []),
    editMenu(isMac),
    viewMenu,
    goMenu,
    windowMenu,
    helpMenu,
  ])
}

/**
 * Enable each command item by `isEnabled(name)`. Pushed in, like Back and
 * Forward, because Electron menus are built once; the `cmd:` ids are the
 * contract between here and the template above.
 */
function syncCommandMenu(isEnabled) {
  const menu = Menu.getApplicationMenu()
  if (!menu) return
  for (const name of COMMANDS) {
    const item = menu.getMenuItemById(`cmd:${name}`)
    if (item) item.enabled = isEnabled(name)
  }
}

/** Tick or clear Window › Show in Menu Bar when the setting moved somewhere else. */
function syncMenubarItem(enabled) {
  const item = Menu.getApplicationMenu()?.getMenuItemById('menubar-enabled')
  if (item) item.checked = enabled
}

/**
 * Point Back/Forward at whatever `win` can currently do. Electron menus are
 * built once, so enablement is pushed in rather than read out, and the ids are
 * the contract between here and the template above.
 */
function syncNavMenu(win) {
  const menu = Menu.getApplicationMenu()
  if (!menu) return
  const back = menu.getMenuItemById('nav-back')
  const forward = menu.getMenuItemById('nav-forward')
  if (!back || !forward) return

  const history = win && !win.isDestroyed() ? win.webContents.navigationHistory : null
  back.enabled = !!history && history.canGoBack()
  forward.enabled = !!history && history.canGoForward()
}

module.exports = { buildMenu, syncNavMenu, syncCommandMenu, syncMenubarItem }
