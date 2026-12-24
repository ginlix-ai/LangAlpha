import { describe, expect, it } from 'vitest';
import { makeQuoteAnchor, type BlockAnchor } from '../quoteAnchor';
import { placeOnEdge } from '../quotePlacement';

function blockAt(left: number, width: number): BlockAnchor {
  const block = document.createElement('p');
  document.body.append(block);
  block.getBoundingClientRect = () => new DOMRect(left, 300, width, 24);
  const range = document.createRange();
  range.selectNodeContents(block);
  return makeQuoteAnchor<BlockAnchor>({ kind: 'block', text: '', block, range });
}

const bounds = new DOMRect(0, 0, 1000, 800);
const menu = { width: 80, height: 30 };

describe('placeOnEdge', () => {
  it('ends the menu at the far corner of a block wider than it', () => {
    expect(placeOnEdge(blockAt(200, 400), menu, bounds)?.left).toBe(520);
  });

  it('starts the menu with a block narrower than it, a short line in a bubble', () => {
    expect(placeOnEdge(blockAt(200, 18), menu, bounds)?.left).toBe(200);
  });
});
