'use strict'

const { EventEmitter } = require('node:events')
const electron = require('electron')

const { alive } = require('../sender')
const { createShield } = require('./shield')

// The tab as the person sees it: the active tab drawn into the app's main
// window over the Browser tab's stage, lifted out while a web overlay needs the
// spot, and the person's input in it.
//
// Once the app's page says whether the person holds the page (`setHeld`), none
// of their input reaches a page they do not hold: a shield (shield.js) takes
// their pointer and keys, and their first click or key there is only the touch
// that asks for the hold. A page that never says, from a build before it could,
// keeps the page live under the person's hand as it always was.

// Input that takes the page from the agent: a click or a key. Reading it does
// not, so a scroll, a pointer passing over it or a gesture never does.
const TOUCH_TYPES = new Set(['mouseDown', 'rawKeyDown', 'keyDown', 'char'])

// The person's input in the shown tab is reported at most this often, so their
// hold on the page stays alive while they use it.
const ACTIVE_EVERY_MS = 10_000

// Captures to try when the front tab keeps changing under a cover.
const COVER_TRIES = 3

// Shift+Esc is how a person hands the page back from the stream's view; the
// native view takes the keys itself, so the app hears it there.
const isHandBack = (input) => input?.type === 'keyDown' && input.key === 'Escape' && input.shift && !input.control && !input.meta && !input.alt

// Cmd+T, or Ctrl+T off a Mac, opens a tab as a browser's does, from the
// native view as from the stream's: one a press, as a held key repeats. On a
// layout with no Latin letters it is the key where T sits, as a browser reads it.
const isT = (input) => input.key?.toLowerCase() === 't' || (input.key?.length === 1 && input.key.charCodeAt(0) > 0x7f && input.code === 'KeyT')
const isNewTab = (input, mac) => input?.type === 'keyDown' && !input.isAutoRepeat && isT(input) && !input.shift && !input.alt &&
  (mac ? Boolean(input.meta) && !input.control : Boolean(input.control) && !input.meta)

// The person's keys in the shown tab that are the Browser tab's, not the
// page's, each with what the app is told (`key`).
const KEYS = [[isHandBack, 'hand-back'], [isNewTab, 'new-tab']]

// A key with Command or Control on the shield is the app's shortcut, not typing
// on the page, so it asks for no hold.
const isShortcut = (input) => input?.type !== 'mouseDown' && Boolean(input?.meta || input?.control)

/**
 * Emits `touched` (the person's first click or key, once per show), `active`
 * (any of their input, now and then) and `key` (one of the person's `KEYS`, by
 * what it does).
 */
function createView({ host, electron: e = electron, log = console, now = () => performance.now(), platform = process.platform }) {
  const mac = platform === 'darwin'
  const view = new EventEmitter()
  // Where the person sees the browser: { tab, win, rect, unbind, covered, still,
  // capturing }; `capturing` while a cover takes the still it will stand in for
  // the tab, when the overlay is already drawn under the tab.
  // A new object whenever the window changes or the view is parked, so a step
  // that awaited can tell it is no longer drawing into what it started on. The
  // front tab changing only updates `tab` (null while there is none), and a
  // move only `rect`.
  let showing = null
  let touchArmed = false
  let activeAt = -Infinity
  // Bumped by every cover call, so the newest one wins over a capture still running.
  let coverAsks = 0
  // What the app's page in `win` last said of the hold: { win, held, unbind },
  // or null while no page has said, until that page navigates or its window closes.
  let declared = null
  const shield = createShield({ electron: e, onInput: (input) => shieldInput(input) })

  /** The page is drawn for a person who does not hold it, so their input stops at the shield. */
  const gated = () => Boolean(showing && declared && declared.win === showing.win && !declared.held)

  const isOnShow = (tab) => Boolean(showing) && !showing.covered && showing.tab === tab && tab.parent === showing.win

  // The person's input stops at the shield: they do not hold the page, or an
  // overlay is opening over it, where a click meant for the overlay must
  // neither reach the page nor take it.
  const shielded = () => Boolean(showing?.capturing) || gated()

  function draw() {
    // A window that closed is gone before its `closed` listeners run, and the
    // one that parks the tab may come after the one drawing.
    if (!showing?.tab || showing.covered || !alive(showing.win)) {
      shield.lift()
      return
    }
    host.placeIn(showing.tab, showing.win, showing.rect)
    // After the tab, which placing raises to the top.
    if (shielded()) shield.cover(showing.win, showing.rect)
    else shield.lift()
  }

  function touch() {
    if (!touchArmed) return
    touchArmed = false
    view.emit('touched')
  }

  host.on('active', (prev, next) => {
    if (!showing) return
    if (prev && prev !== next && prev.parent === showing.win) host.parkTab(prev)
    showing.tab = next || null
    // Under a cover the new front tab stays parked: it must never draw over the overlay.
    draw()
  })

  host.on('tab-created', (id) => {
    const tab = host.get(id)
    if (!tab) return
    tab.wc.on('input-event', (_event, input) => {
      // Shielded, what reaches the tab is the agent's: the person's lands on the shield.
      if (!(isOnShow(tab) && shielded())) personInput(tab, input?.type)
    })
    tab.wc.on('before-input-event', (event, input) => {
      // The agent's own Shift+Esc or Cmd+T is its key for the page.
      const key = KEYS.find(([is]) => is(input, mac))?.[1]
      // While a cover takes its still, the keys are meant for the overlay: no tab opens under it.
      if (key && isOnShow(tab) && !host.agentKeying?.(tab) && !(key === 'new-tab' && showing.capturing)) {
        event.preventDefault()
        view.emit('key', key)
        return
      }
      if (isOnShow(tab) && showing.capturing) {
        // A held tab with the keyboard: the key is the person's, meant for the overlay.
        if (TOUCH_TYPES.has(input?.type) && !host.agentKeying?.(tab)) event.preventDefault()
        return
      }
      if (isOnShow(tab) && gated()) {
        // Keys reach the tab only while it has the keyboard, which the shield
        // keeps from it; should one come anyway it stops here, unless it is the
        // key the agent is sending right now.
        if (host.agentKeying?.(tab) || !TOUCH_TYPES.has(input?.type)) return
        event.preventDefault()
        touch()
        return
      }
      personInput(tab, input?.type)
    })
  })

  /** The person's input on the shield, the agent's own window included: it only asks for the page. */
  function shieldInput(input) {
    if (!showing || showing.covered || showing.capturing || !gated()) return
    // A new tab is opened from the shield as from the tab: the shield has the
    // keyboard while the agent has the page, after a hold lapsed under typing.
    if (isNewTab(input, mac)) {
      view.emit('key', 'new-tab')
      return
    }
    if (!TOUCH_TYPES.has(input?.type) || isHandBack(input) || isShortcut(input)) return
    touch()
  }

  function personInput(tab, type) {
    if (!type || !isOnShow(tab) || host.agentActing(tab)) return
    if (TOUCH_TYPES.has(type)) touch()
    const at = now()
    if (at - activeAt >= ACTIVE_EVERY_MS) {
      activeAt = at
      view.emit('active')
    }
  }

  /** Follow the window the tab is drawn into: it may close or load another page under it. */
  function bind(win) {
    const onClosed = () => {
      if (showing?.win === win && showing.tab?.parent === win) showing.tab.parent = null
      park()
    }
    const onNavigate = () => park()
    win.once('closed', onClosed)
    win.webContents.on('did-navigate', onNavigate)
    return () => {
      win.removeListener('closed', onClosed)
      if (alive(win)) win.webContents.removeListener('did-navigate', onNavigate)
    }
  }

  /**
   * Place the browser in `win` over `bounds`, CSS pixels of that window's page,
   * and arm the next touch. With no tab yet, the first one to come to the front
   * is drawn there. Answers whether it was placed.
   */
  function show(win, bounds) {
    if (!alive(win)) return false
    const zoom = Number(win.webContents.getZoomFactor?.()) || 1
    const rect = {
      x: Math.round(bounds.x * zoom),
      y: Math.round(bounds.y * zoom),
      width: Math.max(1, Math.round(bounds.width * zoom)),
      height: Math.max(1, Math.round(bounds.height * zoom)),
    }
    if (showing && showing.win !== win) park()
    if (!showing) showing = { tab: host.active(), win, rect, unbind: bind(win), covered: false, still: null, capturing: false }
    showing.rect = rect
    touchArmed = true
    host.setSize(rect)
    draw()
    host.notify(null, { force: true })
    return true
  }

  function park() {
    if (!showing) return
    const { tab, unbind } = showing
    showing = null
    touchArmed = false
    unbind()
    shield.lift()
    if (tab) host.parkTab(tab)
  }

  /** Forget what a page said once it is gone: the next one may be a build that never says. */
  function follow(win) {
    const forget = () => {
      if (declared?.win !== win) return
      declared.unbind()
      declared = null
      draw()
    }
    win.once('closed', forget)
    win.webContents.on('did-navigate', forget)
    return () => {
      win.removeListener('closed', forget)
      if (alive(win)) win.webContents.removeListener('did-navigate', forget)
    }
  }

  /**
   * The app's page in `win` says whether the person holds the page now. Held,
   * the shield goes and their input reaches the page; let go, it is back. A
   * hold taken from the shield brings the keyboard with it, and one that ends
   * while the person types on the page takes the keyboard back to the shield,
   * so no key of theirs reaches a page they no longer hold.
   */
  function setHeld(win, on) {
    if (!alive(win)) return
    if (declared?.win !== win) {
      declared?.unbind()
      declared = { win, held: false, unbind: follow(win) }
    }
    const was = declared.held
    declared.held = on === true
    const tab = showing?.win === win ? showing.tab : null
    if (declared.held && !was) {
      const fromShield = shield.isFocused()
      draw()
      if (fromShield && tab && isOnShow(tab)) tab.wc.focus?.()
    } else if (!declared.held && was) {
      const typing = Boolean(tab?.wc.isFocused?.())
      draw()
      if (typing) shield.focus()
    } else {
      draw()
    }
  }

  /** A still of `tab` as a data URL, or null. */
  async function capture(tab) {
    try {
      const image = await tab.wc.capturePage()
      return image.isEmpty() ? null : `data:image/jpeg;base64,${image.toJPEG(90).toString('base64')}`
    } catch (err) {
      log.warn?.(`[browser] could not capture the page: ${err.message}`)
      return null
    }
  }

  /**
   * While on, the live view is out of the window, so the page's own overlays
   * can draw where it was. A native view always draws above the page, so a still
   * in one would hide them as surely as the live view does; the still goes to
   * the page instead, as a data URL it can draw under its overlay. A tab that
   * comes to the front while the page is captured is captured in its place, so
   * the still is of what the person would see. Answers null only when nothing
   * is placed or a later call lifted the cover.
   */
  async function cover(on) {
    const at = showing
    if (!at) return null
    const ask = ++coverAsks
    if (!on) {
      if (at.capturing) {
        at.capturing = false
        draw()
        return null
      }
      if (!at.covered) return null
      at.covered = false
      at.still = null
      draw()
      return null
    }
    if (at.covered) return at.still
    at.capturing = true
    draw()
    let still = null
    for (let tries = 0; tries < COVER_TRIES; tries += 1) {
      const tab = at.tab
      still = tab ? await capture(tab) : null
      // The view was parked or moved to another window, or a later call took over.
      if (showing !== at || ask !== coverAsks) return null
      if (at.tab === tab) break
    }
    at.capturing = false
    at.covered = true
    at.still = still
    shield.lift()
    if (at.tab) host.parkTab(at.tab)
    return still
  }

  return Object.assign(view, { show, park, cover, setHeld, isShown: () => Boolean(showing) })
}

module.exports = { createView, TOUCH_TYPES, ACTIVE_EVERY_MS }
