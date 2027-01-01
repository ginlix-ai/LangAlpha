/** Whether two objects have the same keys, each holding a value `same` matches: by default, one level deep. */
export function sameFields(a: object, b: object, same: (x: unknown, y: unknown) => boolean = Object.is): boolean {
  const left = a as Record<string, unknown>;
  const right = b as Record<string, unknown>;
  const keys = Object.keys(left);
  return keys.length === Object.keys(right).length
    && keys.every((key) => key in right && same(left[key], right[key]));
}
