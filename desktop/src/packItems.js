'use strict'

// The shell's menu items that lead to one pack's pages, by the pack's name. A
// server that does not run the pack has none of those pages, so its items go.
// Until the app's page says which packs it offers (`setPacks`), every item
// shows: a page with no `setPacks` to call offers every area these items lead
// to.
//
// The menus ask it, and `packAnswer` keeps what the page said.

const PACK_ITEMS = Object.freeze({
  finance: Object.freeze([
    'go-market',
    'go-orders',
    'market-glance',
    'menubar-items',
    'panel:market',
    'panel:portfolio',
    'panel:watchlist',
  ]),
})

const OWNER = new Map(Object.entries(PACK_ITEMS).flatMap(([pack, items]) => items.map((item) => [item, pack])))

const PACK_NAME = /^[a-z][a-z0-9_]{0,63}$/
const MAX_PACKS = 32

/**
 * The pack names a page sent, or null for "not said": anything but a list of
 * names, since a list read in part would drop a pack the server runs.
 */
function readPacks(raw) {
  if (!Array.isArray(raw) || raw.length > MAX_PACKS) return null
  if (!raw.every((name) => typeof name === 'string' && PACK_NAME.test(name))) return null
  return [...new Set(raw)].sort()
}

/** Whether `item` shows with `packs` offered: an item no pack owns always does, and every item while `packs` is null. */
function offers(item, packs) {
  const pack = OWNER.get(item)
  return !pack || !packs || packs.includes(pack)
}

/** What decides the menus, so an answer that changes none of them rebuilds nothing. */
function shownKey(packs) {
  return Object.keys(PACK_ITEMS).filter((pack) => !packs || packs.includes(pack)).join(',')
}

/**
 * What the app's page last said it offers, kept with the origin that said it,
 * so an answer from a server this install has since left counts for nothing.
 */
function packAnswer(appOrigin) {
  let answer = null
  /** The packs the app offers, or null until a page of the current app origin has said. */
  const offered = () => (answer && answer.origin === appOrigin() ? answer.packs : null)
  return {
    offered,
    /** Keeps what a page sent, and says whether any menu shows differently for it. */
    take(raw) {
      const packs = readPacks(raw)
      if (!packs) return false
      // The application menu follows the current origin's answer, but the Dock
      // and tray menus may still show the last answer of a server left since.
      const shown = [shownKey(offered()), shownKey(answer ? answer.packs : null)]
      answer = { origin: appOrigin(), packs }
      return shown.some((key) => key !== shownKey(packs))
    },
  }
}

module.exports = { PACK_ITEMS, readPacks, offers, shownKey, packAnswer }
