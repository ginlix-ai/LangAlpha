'use strict'

// Which menu items lead to one pack's pages (packItems.js): what a page's
// answer is read as, and whether an item shows with the packs it names.

const { test, describe } = require('node:test')
const assert = require('node:assert/strict')

const { PACK_ITEMS, readPacks, offers, shownKey, packAnswer } = require('../src/packItems.js')

describe('the packs a page sends', () => {
  test('are its names, each once and sorted', () => {
    assert.deepEqual(readPacks(['finance', 'example', 'finance']), ['example', 'finance'])
    assert.deepEqual(readPacks([]), [])
  })

  test('are not said by anything but a whole list of names', () => {
    for (const raw of [null, undefined, 'finance', { finance: true }, ['finance', 3], ['Finance'], ['1pack'], ['a'.repeat(65)]]) {
      assert.equal(readPacks(raw), null, JSON.stringify(raw))
    }
    assert.deepEqual(readPacks(['a'.repeat(64)]), ['a'.repeat(64)])
  })

  test('are capped at 32 names', () => {
    const names = (n) => Array.from({ length: n }, (_, i) => `pack_${i}`)
    assert.equal(readPacks(names(32)).length, 32)
    assert.equal(readPacks(names(33)), null)
  })
})

describe('an item', () => {
  test('of a pack shows only while that pack is offered', () => {
    for (const item of PACK_ITEMS.finance) {
      assert.equal(offers(item, ['finance']), true, item)
      assert.equal(offers(item, []), false, item)
      assert.equal(offers(item, ['example']), false, item)
    }
  })

  test('shows while the page has not said', () => {
    assert.equal(offers('market-glance', null), true)
  })

  test('no pack owns always shows', () => {
    assert.equal(offers('panel:agent', []), true)
    assert.equal(offers('new-thread', null), true)
  })
})

describe('what decides the menus', () => {
  test('is the same for answers that show the same items', () => {
    assert.equal(shownKey(null), shownKey(['finance']))
    assert.equal(shownKey(['finance', 'example']), shownKey(['finance']))
    assert.equal(shownKey([]), shownKey(['example']))
    assert.notEqual(shownKey([]), shownKey(['finance']))
  })
})

describe('what the page said', () => {
  test('is nothing until a page says, and nothing a page could not have meant', () => {
    const packs = packAnswer(() => 'https://a.example')
    assert.equal(packs.offered(), null)
    assert.equal(packs.take('finance'), false)
    assert.equal(packs.offered(), null)
  })

  test('changes the menus only when an item shows differently', () => {
    const packs = packAnswer(() => 'https://a.example')
    // Every item shows before a page says, as it does with finance offered.
    assert.equal(packs.take(['finance']), false)
    assert.deepEqual(packs.offered(), ['finance'])
    assert.equal(packs.take(['example', 'finance']), false)
    assert.equal(packs.take([]), true)
    assert.equal(packs.take([]), false)
    assert.equal(packs.take(['finance']), true)
  })

  test('counts for nothing once the install has left the server that said it', () => {
    let origin = 'https://a.example'
    const packs = packAnswer(() => origin)
    packs.take([])
    origin = 'https://b.example'
    assert.equal(packs.offered(), null)
    // The Dock and tray menus still show the first server's answer, so the
    // same answer from the new one changes the application menu alone.
    assert.equal(packs.take([]), true)
    assert.deepEqual(packs.offered(), [])
  })
})
