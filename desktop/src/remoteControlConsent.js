'use strict'

const os = require('node:os')
const { dialog } = require('electron')

const config = require('./config')
const { t } = require('./language')
const { forDisplay } = require('./redact')
const { scriptUrlFrom } = require('./remoteControlState')

// ---------------------------------------------------------------------------
// What stands between a page and this machine, on a Mac and a PC alike: which
// server a pairing may name, and the native dialogs the person answers. In main
// because the bridge is reachable from any script the app window runs, and the
// URL it passes names the server that will be able to log in here.
// ---------------------------------------------------------------------------

function account() {
  try {
    return os.userInfo().username
  } catch {
    return ''
  }
}

/** The pairing script a page asked for, as it may be used, or null. */
function pairingUrl(scriptUrl) {
  const url = scriptUrlFrom(scriptUrl)
  if (!url) {
    console.warn(`[remote] refusing to pair with '${forDisplay(String(scriptUrl)).slice(0, 120)}'`)
    return null
  }
  // A hosted build pairs only with its own deployment, so script running in
  // the app, an injected one included, cannot hand this machine to another
  // server with one click on a dialog. A self-hosted build takes any host:
  // its server may be reached through a tunnel or a Docker host name.
  if (config.isSaas && new URL(url).origin !== config.pairingOrigin) {
    console.warn(`[remote] refusing to pair with ${new URL(url).host}, which is not this build's server`)
    return null
  }
  return url
}

function show(win, options) {
  return win && !win.isDestroyed() ? dialog.showMessageBox(win, options) : dialog.showMessageBox(options)
}

/**
 * A native yes or no, attached to `win`, with Cancel the default, so a stray
 * Return turns nothing on.
 */
async function askNatively(win, { title, message, detail, yes }) {
  // No `type`: macOS then shows the app's icon. 'warning' swaps in the
  // system caution triangle, and the page has already shown the warning.
  const { response } = await show(win, {
    title, message, detail, buttons: [yes, t('dialog.cancel')], defaultId: 1, cancelId: 1, noLink: true,
  })
  return response === 0
}

/**
 * One question at a time: a page can call enable in a loop, and each call is a
 * native dialog. `ask` answers no while another is open, or where it did not open.
 */
function createConsent() {
  let open = false
  return {
    get open() { return open },
    async ask(question) {
      if (open) return false
      open = true
      try {
        return await question()
      } catch (err) {
        console.warn(`[remote] the confirmation did not open: ${err.message}`)
        return false
      } finally {
        open = false
      }
    },
  }
}

module.exports = { account, pairingUrl, show, askNatively, createConsent }
