/**
 * That setting this PC up waits for a restart of Windows, kept for the
 * signed-in user in this app's browser profile: the page that asked is gone
 * once the app opens again, and carries on from here by itself. A Mac never
 * restarts for it.
 *
 * Written where the shell asks for the restart, and gone with the setup: the
 * user left it, a try starts, or a day passed. Light, as the first run's gate
 * reads it on every launch.
 */
import * as z from 'zod/mini';

import { userLocalStorage } from '@/lib/userStorage';

const KEY = 'thisMacFirstRun.settingUp';
const KEPT_MS = 24 * 60 * 60 * 1000;

export interface SetupUnderWay {
  /** The Linux environment of their own the user picked; null for one of the app's. */
  linux: string | null;
  /** Begun as a new computer beside the others, so Home stays where it is. */
  adding: boolean;
  /** The user had left the account's setup for the session, which the restart ends. */
  leftSetup: boolean;
}

const keptSchema = z.object({
  at: z.number(),
  linux: z.catch(z.nullable(z.string()), null),
  adding: z.catch(z.boolean(), false),
  leftSetup: z.catch(z.boolean(), false),
});

function read(kept: string): unknown {
  try {
    return JSON.parse(kept);
  } catch {
    return null;
  }
}

export function rememberSetup({ linux, adding, leftSetup }: SetupUnderWay): void {
  userLocalStorage.setItem(KEY, JSON.stringify({ at: Date.now(), linux, adding, leftSetup }));
}

export function forgetSetup(): void {
  userLocalStorage.removeItem(KEY);
}

/** The signed-in user's setup that waited for a restart, or null. */
export function setupUnderWay(): SetupUnderWay | null {
  const kept = userLocalStorage.getItem(KEY);
  if (!kept) return null;
  const { success, data } = keptSchema.safeParse(read(kept));
  if (success) {
    const { at, ...setup } = data;
    // A clock set back leaves one from the future, which would never get old.
    const age = Date.now() - at;
    if (age >= 0 && age < KEPT_MS) return setup;
  }
  forgetSetup();
  return null;
}
