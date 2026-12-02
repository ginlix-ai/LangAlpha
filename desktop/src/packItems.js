'use strict'

// The shell's menu items that lead to one pack's pages, by the pack's name. A
// server that does not run the pack has none of those pages, so its items go.
// Until the app's page says which packs it offers (`setPacks`), every item
// shows: a page with no `setPacks` to call offers every area these items lead
// to.
//
// Pure, like `policy`: the menus ask it, and main keeps the answer.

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

module.exports = { PACK_ITEMS, readPacks, offers, shownKey }
