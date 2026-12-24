import { useEffect, useState } from 'react';
import * as z from 'zod/mini';
import { useStorageUser, userLocalStorage } from './userStorage';

// Per user: one account's shapes say what it holds (how many workspaces, how
// long its watchlist is), and the session can change hands while this app is
// closed (another app on the origin shares it), so clearing at sign-out here
// would not be enough.
const PREFIX = 'lastShape.';

// What this module writes: a row count or a height in px, whole. Anything on
// the origin can write the slot, so a value outside that (a hand edit, a
// corrupt write) reads as no shape, not as a skeleton thousands of px tall.
const shapeSchema = z.int().check(z.gte(0), z.lte(10_000));

export function readLastShape(key: string): number | null {
  const stored = userLocalStorage.getItem(PREFIX + key);
  // `Number('')` is 0, a shape this module could have written, so an empty
  // slot is turned away before it gets there.
  const parsed = shapeSchema.safeParse(stored ? Number(stored) : undefined);
  return parsed.success ? parsed.data : null;
}

export function rememberShape(key: string, value: number): void {
  userLocalStorage.setItem(PREFIX + key, String(Math.round(value)));
}

/**
 * What a region held the last time it loaded on this device (a row count, a
 * height in px), or null if it never has. A skeleton drawn to it takes the
 * shape the data most likely will, so nothing around the region moves when
 * the data lands. `current` is the loaded value, null while loading, and is
 * kept for next time whenever it changes.
 */
export function useLastShape(key: string, current: number | null): number | null {
  // Read once per key and user, so the skeleton keeps one shape for its whole
  // load even as `current` is written for the next one.
  const user = useStorageUser();
  const [last, setLast] = useState(() => ({ key, user, value: readLastShape(key) }));
  let value = last.value;
  if (last.key !== key || last.user !== user) {
    value = readLastShape(key);
    setLast({ key, user, value });
  }
  useEffect(() => {
    if (current !== null) rememberShape(key, current);
  }, [key, current]);
  return value;
}
