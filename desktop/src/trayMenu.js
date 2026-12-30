'use strict'

const { INDEXES, itemKey } = require('./desktopSettings')
const { t } = require('./language')
const { offers } = require('./packItems')
const { remoteControlItems } = require('./remoteControlMenu')

/**
 * The icon's menu: a right-click where the icon reports clicks, its only menu
 * where it does not (where tray.js heads it with the lines). What sits in the
 * menu bar and which panel sections show can be changed here without opening
 * Settings.
 *
 * Pure, but for the language it is worded in. A click edits through `actions.edit(fn)`, where `fn` gets the settings
 * as they are at the click, not as they were when the menu was built, so a menu
 * opened before a change elsewhere edits what is there now. `actions` also
 * carries `showGlance`, `showMain`, `command(name)` and `quit`. `packs` is what
 * the app's page offers (menu.js), null until it says: the lines beside the
 * icon and a pack's panel sections show only while their pack is offered, and
 * the settings keep them either way. `remote` is what remote control is doing,
 * for `actions.pauseRemote` and `resumeRemote`.
 */
function trayMenuTemplate(settings, { traits, appName, actions, packs = null, remote = null }) {
  const { menubar: bar, panel } = settings
  const offered = (item) => offers(item, packs)
  const header = (label) => (traits.menuHeaders ? { type: 'header', label } : { label, enabled: false })

  const removeItem = (key) => actions.edit((s) => ({
    menubar: { items: s.menubar.items.filter((i) => itemKey(i) !== key) },
  }))
  const toggleSection = (id) => actions.edit((s) => ({
    panel: { sections: s.panel.sections.map((x) => (x.id === id ? { ...x, visible: !x.visible } : x)) },
  }))
  const setStyle = (style) => actions.edit(() => ({ menubar: { style } }))

  const nameOf = (item) => {
    if (item.kind === 'portfolio') return t('tray.portfolio')
    if (item.kind === 'index' && INDEXES.includes(item.symbol)) return t(`tray.index.${item.symbol}`)
    return item.symbol
  }

  const items = bar.items.length
    ? bar.items.map((item) => {
      const key = itemKey(item)
      return {
        // Electron reads a lone `&` in a menu label as a mnemonic marker and
        // drops it, on macOS too, so `S&P` would show as `SP`.
        label: nameOf(item).replace(/&/g, '&&'),
        type: 'checkbox',
        checked: true,
        click: () => removeItem(key),
      }
    })
    : [{ label: t('tray.none'), enabled: false }]

  return [
    // With no panel, Market Glance is a window, and this menu is the way to it
    // while the app offers its pack.
    ...(traits.panel || !offered('market-glance') ? [] : [{ label: t('tray.openMarketGlance'), click: () => actions.showGlance() }]),
    { label: t('tray.openApp', { app: appName }), click: () => actions.showMain() },
    { type: 'separator' },
    ...(offered('menubar-items') ? [
      header(t('tray.inMenuBar')),
      ...items,
      {
        label: t('tray.withMoreThanOne'),
        submenu: [
          { label: t('tray.rotate'), type: 'radio', checked: bar.style === 'rotate', click: () => setStyle('rotate') },
          { label: t('tray.sideBySide'), type: 'radio', checked: bar.style === 'side', click: () => setStyle('side') },
        ],
      },
    ] : []),
    {
      label: t('tray.panelSections'),
      submenu: panel.sections.filter((section) => offered(`panel:${section.id}`)).map((section) => ({
        label: t(`tray.section.${section.id}`),
        type: 'checkbox',
        checked: section.visible,
        click: () => toggleSection(section.id),
      })),
    },
    { type: 'separator' },
    ...remoteControlItems(remote, { onPause: actions.pauseRemote, onResume: actions.resumeRemote }),
    { label: t('tray.customize'), click: () => actions.command('open-settings') },
    { label: t('tray.quit'), click: () => actions.quit() },
  ]
}

module.exports = { trayMenuTemplate }
