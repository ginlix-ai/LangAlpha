// @vitest-environment node
import { expect, it } from 'vitest';
import { fitRows, moveDivider, parseHeights, rowGeometry, rowTemplates } from '../paneSizing';

it('keeps a chart-to-panel drag local, including the actual inner gutter in the parent track', () => {
  const rows = rowGeometry([310, 180], [310], 260, 3)!;
  const next = moveDivider(rows.defaults, rows.min, 1, 110);
  expect(next).toEqual([310, 230, 260]);
  expect(rowTemplates(rows, next)).toEqual({ inner: '310px 230px', outer: '543px 260px' });
  expect(moveDivider(next, rows.min, 1, 1)).toBe(next);
  expect(moveDivider(next, rows.min, 1, -200)).toEqual([310, 144, 346]);
  expect(rows.defaults).toEqual([310, 180, 310]);
});

it('restores the adjustable space proportionally while respecting touch panel minimums', () => {
  const rows = rowGeometry([174], [336], 306, 1)!;
  expect(fitRows(rows, parseHeights('184,386', 2))).toEqual([164, 346]);
  expect(fitRows(rows, [144, 306])).toBeUndefined();
  expect(parseHeights('184,386', 3)).toBeUndefined();
  expect(parseHeights('184,NaN', 2)).toBeUndefined();
  expect(rowGeometry([310], [], 260, 1)).toBeUndefined();
});
