/**
 * The next message the server predicts for a thread once a run completes, as
 * the composer offers it. One per thread, from the user feed while the app is
 * open and from the thread's status when it is opened later.
 *
 * A suggestion follows one run. Any run the thread is known to have started
 * since outdates it, so it is compared with the lifecycle store rather than
 * cleared by each path that can start one.
 */
import { useCallback, useSyncExternalStore } from 'react';
import * as z from 'zod/mini';
import { registerAuthReset } from '@/lib/authResets';
import { createEmitter } from '@/lib/emitter';
import { getEffectiveObservation, isLiveRunStatus, subscribeThreadLifecycle } from '@/lib/threadLifecycle/store';
import { userLocalStorage } from '@/lib/userStorage';

export interface PromptSuggestion {
  run_id: string;
  text: string;
}

const suggestions = new Map<string, PromptSuggestion & { takenAt: number }>();
const changes = createEmitter();

/** The runs whose suggestion the user waved off, newest last: the thread's
 *  status still carries one for a week. */
const DISMISSED_KEY = 'promptSuggestions.dismissed';
const DISMISSED_KEPT = 200;

const dismissedSchema = z.array(z.string());

function dismissedRuns(): string[] {
  try {
    const kept = dismissedSchema.safeParse(JSON.parse(userLocalStorage.getItem(DISMISSED_KEY) ?? '[]'));
    return kept.success ? kept.data : [];
  } catch {
    return [];
  }
}

registerAuthReset(() => {
  suggestions.clear();
  changes.emit();
});

/** Whether this tab is streaming a run other than `runId`. It has no id until
 *  the server names it, and the store says nothing when that comes; the feed's
 *  runs have a seq, and may be older ones while the feed is behind. */
function overtaken(threadId: string, runId: string): boolean {
  const latest = getEffectiveObservation(threadId);
  return !!latest && latest.runSeq === undefined && latest.runId !== runId && isLiveRunStatus(latest.status);
}

// A run of this tab's outdates the suggestion for good: once it ends, the store
// names the older run again until the feed hears of it.
subscribeThreadLifecycle(() => {
  for (const [threadId, held] of suggestions) {
    if (overtaken(threadId, held.run_id)) {
      suggestions.delete(threadId);
      changes.emit();
    }
  }
});

/**
 * Reads an event's or a status's suggestion; anything malformed is none. A
 * status answers as of when it was asked for (`askedAt`): one that came since
 * stays, and one held before it goes when the status says there is none, since
 * it may follow a run this tab never heard of.
 */
export function takePromptSuggestion(threadId: string, raw: unknown, askedAt?: number): void {
  const held = suggestions.get(threadId);
  if (held && askedAt !== undefined) {
    if (held.takenAt >= askedAt) return;
    if (raw === null) {
      suggestions.delete(threadId);
      changes.emit();
      return;
    }
  }
  const { run_id: runId, text } = (raw ?? {}) as Partial<PromptSuggestion>;
  if (typeof runId !== 'string' || typeof text !== 'string' || !runId || !text) return;
  if (dismissedRuns().includes(runId) || overtaken(threadId, runId)) return;
  suggestions.set(threadId, { run_id: runId, text, takenAt: Date.now() });
  changes.emit();
}

export function dismissPromptSuggestion(threadId: string): void {
  const held = suggestions.get(threadId);
  if (!held) return;
  userLocalStorage.setItem(DISMISSED_KEY, JSON.stringify([...dismissedRuns(), held.run_id].slice(-DISMISSED_KEPT)));
  suggestions.delete(threadId);
  changes.emit();
}

function currentSuggestion(threadId: string | undefined): string | null {
  const held = threadId ? suggestions.get(threadId) : undefined;
  if (!held || !threadId) return null;
  const latest = getEffectiveObservation(threadId)?.runId;
  return latest && latest !== held.run_id ? null : held.text;
}

function subscribe(fn: () => void): () => void {
  const offChanges = changes.subscribe(fn);
  const offRuns = subscribeThreadLifecycle(fn);
  return () => {
    offChanges();
    offRuns();
  };
}

/** What to offer in the thread's empty composer, null for nothing. */
export function usePromptSuggestion(threadId: string | undefined): string | null {
  return useSyncExternalStore(subscribe, useCallback(() => currentSuggestion(threadId), [threadId]));
}
