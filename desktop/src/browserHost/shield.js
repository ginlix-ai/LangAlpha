'use strict'

const electron = require('electron')

const { alive } = require('../sender')

// A transparent view over the shown tab while the person does not hold the
// page, so their pointer and keys land on it instead of the page. A native view
// takes the OS's events itself and `input-event` only reports them after the
// page got them, so the only way to keep a click off the page is to put
// something else under the pointer. The agent's input goes to the tab through
// its debugger, never through a view, so the shield leaves it alone.

// Nothing to run and nothing to paint: the page under it shows through.
const PAGE = 'data:text/html,<!doctype html><style>html,body{margin:0;height:100%;background:transparent;cursor:default}</style>'

const PREFS = Object.freeze({ sandbox: true, contextIsolation: true, nodeIntegration: false, javascript: false })

/** `onInput(input)` hears every input event that lands on it. */
function createShield({ electron: e = electron, onInput }) {
  let view = null
  let parent = null

  function made() {
    if (view && !view.webContents.isDestroyed?.()) return view
    view = new e.WebContentsView({ webPreferences: { ...PREFS } })
    view.setBackgroundColor?.('#00000000')
    const wc = view.webContents
    wc.on('input-event', (_event, input) => onInput(input))
    wc.setWindowOpenHandler?.(() => ({ action: 'deny' }))
    wc.on('will-navigate', (event) => event.preventDefault?.())
    wc.loadURL(PAGE).catch(() => {})
    return view
  }

  function lift() {
    if (!view || !parent) return
    if (alive(parent)) {
      try {
        parent.contentView.removeChildView(view)
      } catch {
        // The window is going away with its views.
      }
    }
    parent = null
  }

  /** Over `rect` of `win`, above what it holds now: call it after placing the tab. */
  function cover(win, rect) {
    const v = made()
    if (parent && parent !== win) lift()
    // Adding a view a window already holds raises it to the top.
    win.contentView.addChildView(v)
    parent = win
    v.setBounds({ ...rect })
  }

  return {
    cover,
    lift,
    isUp: () => parent !== null,
    isFocused: () => Boolean(parent && view?.webContents.isFocused?.()),
    focus: () => { if (parent) view.webContents.focus?.() },
  }
}

module.exports = { createShield }
