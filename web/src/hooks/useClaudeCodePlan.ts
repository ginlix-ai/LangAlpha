import { useSyncExternalStore } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import * as z from 'zod/mini';
import {
  PLAN_OUT_KEY, planOutOf, type MeterWindow, type NearingHidden, type PlanClock, type PlanOut,
} from '@/lib/claudeCodePlan';
import { createEmitter } from '@/lib/emitter';
import { queryKeys } from '@/lib/queryKeys';
import { subscribeStorageUser, userLocalStorage } from '@/lib/userStorage';
import { useLoadedHomeTimezone } from './useHomeTimezone';
import { useLocale } from './useLocale';
import { useNow } from './useNow';
import { usePreferences } from './usePreferences';
import { useUpdatePreferences } from './useUpdatePreferences';

/** The language and zone a Claude plan's reset is told in (this device's
 *  zone until the profile is read, and for a signed-out reader of a shared
 *  thread). A reader that sets its own `now` when it draws takes these alone,
 *  so it does not turn with the minute. */
export function usePlanReader(): Pick<PlanClock, 'locale' | 'zone'> {
  return { locale: useLocale(), zone: useLoadedHomeTimezone() };
}

/** The clock a Claude plan's reset is told by, turning each minute. */
export function usePlanClock(): PlanClock {
  return { ...usePlanReader(), now: useNow() };
}

/** What Claude Code turns do at a Claude plan's limit, as the user chose.
 *  Stop is the default, so choosing it deletes the key (null). A saved
 *  choice reads the Claude Code plan again: choosing usage credits clears
 *  what the server knew of them, which lifts a hold the picker shows. */
export function usePlanOut() {
  const { preferences } = usePreferences();
  const update = useUpdatePreferences();
  const queryClient = useQueryClient();
  return {
    planOut: planOutOf(preferences?.other_preference),
    set: async (out: PlanOut) => {
      const saved = await update.mutateAsync({ other_preference: { [PLAN_OUT_KEY]: out === 'credits' ? 'credits' : null } });
      void queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCode() });
      return saved;
    },
  };
}

const HIDDEN_NEARING_KEY = 'claude-plan-nearing-hidden';
const hiddenNearingChanged = createEmitter();

function subscribeHiddenNearing(listener: () => void): () => void {
  const onStorage = (e: StorageEvent) => {
    if (e.key === null || e.key.endsWith(HIDDEN_NEARING_KEY)) listener();
  };
  window.addEventListener('storage', onStorage);
  const offUser = subscribeStorageUser(listener);
  const offLocal = hiddenNearingChanged.subscribe(listener);
  return () => {
    window.removeEventListener('storage', onStorage);
    offUser();
    offLocal();
  };
}

/** Each window's hidden nearings, as the resets they last until. A window
 *  keeps several: each of the user's Claude accounts has its own. */
type HiddenNearings = Record<MeterWindow, string[]>;

// Anything on the origin can write the slot, so a window that is not a list
// of resets reads as nothing hidden there rather than breaking the composer.
const resets = z.catch(z.array(z.string()), []);
const hiddenNearingsSchema = z.object({ five_hour: resets, seven_day: resets });

function storedHiddenNearings(): string | null {
  try {
    return userLocalStorage.getItem(HIDDEN_NEARING_KEY);
  } catch {
    return null;
  }
}

function parseHiddenNearings(stored: string | null): HiddenNearings {
  let raw: unknown;
  try {
    raw = JSON.parse(stored ?? '{}');
  } catch {
    raw = {};
  }
  const parsed = hiddenNearingsSchema.safeParse(raw);
  return parsed.success ? parsed.data : { five_hour: [], seven_day: [] };
}

/** Hides a window's nearing until it resets, dropping those already past. */
export function hidePlanNearing(window: MeterWindow, resetsAt: string): void {
  const hidden = parseHiddenNearings(storedHiddenNearings());
  const now = Date.now();
  const kept = hidden[window].filter((at) => at !== resetsAt && Date.parse(at) > now);
  userLocalStorage.setItem(HIDDEN_NEARING_KEY, JSON.stringify({ ...hidden, [window]: [...kept, resetsAt] }));
  hiddenNearingChanged.emit();
}

/** Which nearings the user hid, read again whenever the hidden set changes. */
export function useNearingHidden(): NearingHidden {
  const hidden = parseHiddenNearings(useSyncExternalStore(subscribeHiddenNearing, storedHiddenNearings));
  return (near) => hidden[near.window].includes(near.resetsAt);
}
