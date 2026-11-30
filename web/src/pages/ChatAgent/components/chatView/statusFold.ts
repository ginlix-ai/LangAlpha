/**
 * How many rows a Status panel section shows before it folds the rest behind
 * a toggle. Pure, so the rule is pinned without rendering anything.
 */

/** Rows a long section shows while folded. */
export const STATUS_FOLD_LIMIT = 5;

/**
 * How many of `total` rows show. A section folds only when that hides at
 * least two: a toggle that reveals a single row takes that row's room.
 */
export function shownCount(total: number, expanded: boolean, limit = STATUS_FOLD_LIMIT): number {
  return expanded || total <= limit + 1 ? total : limit;
}

/**
 * `n` rows shared among a section's groups, each group in turn taking what it
 * can, so the groups listed first keep their rows and the last gives up its
 * own when the section folds.
 */
export function shareInOrder(lengths: readonly number[], n: number): number[] {
  let left = n;
  return lengths.map((length) => {
    const take = Math.max(0, Math.min(length, left));
    left -= take;
    return take;
  });
}
