'use strict'

const { t } = require('./language')

/**
 * Remote control in a menu: what it is doing, and Pause or Resume. `state` is
 * `menuState` from remoteControl.js, null where there is nothing to stop.
 */
function remoteControlItems(state, { onPause, onResume }) {
  if (!state) return []
  const paused = state === 'paused'
  return [{
    label: t('menu.remoteControl'),
    submenu: [
      { label: t(`remote.${state}`), enabled: false },
      { type: 'separator' },
      { label: t(paused ? 'menu.resumeRemoteControl' : 'menu.pauseRemoteControl'), click: () => (paused ? onResume() : onPause()) },
    ],
  }]
}

module.exports = { remoteControlItems }
