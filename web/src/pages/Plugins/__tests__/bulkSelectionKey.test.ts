import { describe, expect, it } from 'vitest';
import { bulkSelectionKey } from '../components/useBulkSelection';

describe('bulkSelectionKey', () => {
  it('tells two selections of the same size apart', () => {
    // A confirm armed on one row must not survive into a bar whose action now
    // reaches another.
    expect(bulkSelectionKey(['a'])).not.toBe(bulkSelectionKey(['b']));
  });

  it('is order-insensitive and empty for no targets', () => {
    expect(bulkSelectionKey(['b', 'a'])).toBe(bulkSelectionKey(['a', 'b']));
    expect(bulkSelectionKey([])).toBe('');
  });
});
