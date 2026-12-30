/**
 * useWarmWorkspaceSandbox
 *
 * Fires `warmWorkspace` on mount when a workspace id is resolved (covers
 * direct URL nav, refresh, and back-button — the click handler in
 * ChatAgent.tsx covers the gallery-click path; both go through the same
 * dedupe primitive), and again while the user goes on working in it, unless
 * it shares Home's computer, which `WarmHome` keeps up.
 *
 * Subscribes to `/api/v1/workspaces/{id}/events` via SSE so each backend
 * status transition (stopped → starting → running) is pushed directly
 * into the React Query cache. Replaces the previous 4-second invalidate-
 * polling loop. The SSE handler closes itself on terminal status or the
 * 600 s server-side cap; backend falls back to server-side polling when
 * Redis is unavailable, so the client never needs an interval sidecar.
 *
 * Returns the current warming state derived from the stream:
 * `false` (not warming / ready) | `'starting'` | `'archived'` (slow restore
 * from cold storage). This lets the entry-time UI show the same two-level
 * spinner the chat path shows, even when a background warm — not a chat
 * message — owns the start.
 *
 * Home warms differently: its start binds it to the user's computer whatever
 * its row's status says, and its events report that computer.
 */
import { useEffect, useState } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { useOnboardingRoute } from '@/hooks/useOnboardingRoute';
import { useWarmOnInteraction } from '@/hooks/useWarmOnInteraction';
import { useWorkspace } from '@/hooks/useWorkspace';
import { queryKeys } from '@/lib/queryKeys';
import type { Workspace } from '@/types/api';

import { streamWorkspaceEvents } from '../utils/api';
import { patchWorkspaceStatusInCaches, warmWorkspace } from '../utils/warmWorkspace';
import { workspaceDetailQuery } from '../utils/workspaceQueries';

const TERMINAL_STATUSES = new Set(['running', 'error', 'deleted']);

export type WarmingState = false | 'starting' | 'archived';

export function useWarmWorkspaceSandbox(workspaceId: string | null): WarmingState {
  const queryClient = useQueryClient();
  const [warming, setWarming] = useState<WarmingState>(false);
  // Wait for the row, which tells the warm whether this is Home. Deciding once
  // keeps a cold entry into Home from warming it as a plain workspace first,
  // then again as Home with a second events stream.
  const row = useWorkspace(workspaceId).data;
  const rowRead = row !== undefined;
  // The shell renders this page on a remembered "done" while the live
  // onboarding route is read, and that can be stale with setup owed again,
  // which a start here would race. Opening the page starts nothing until the
  // live route lands; the shell sends the visit to setup if it says so.
  const onboarded = useOnboardingRoute().kind !== 'loading';

  useEffect(() => {
    if (!workspaceId || !rowRead || !onboarded) return;
    void warmWorkspace(workspaceId, queryClient, 'workspace_open');
  }, [workspaceId, queryClient, rowRead, onboarded]);

  useWarmOnInteraction(rowRead && onboarded ? workspaceId : null, () => {
    if (!workspaceId || !row) return;
    const homeId = queryClient.getQueryData<Workspace>(queryKeys.workspaces.home())?.workspace_id;
    if (homeId === workspaceId) return;
    // Home's shared query keeps the computer it was first read with, which a
    // move leaves behind; its detail row follows. Unread, warm: a second warm
    // of one computer costs nothing, and a missed one lets it stop.
    const home = homeId && queryClient.getQueryData(workspaceDetailQuery(homeId).queryKey);
    if (home && home.computer_id && home.computer_id === row.computer_id) return;
    void warmWorkspace(workspaceId, queryClient, 'input');
  }, { warmed: true });

  useEffect(() => {
    if (!workspaceId || !rowRead) return;
    setWarming(false);
    // Don't open a stream for a workspace we already know is terminal
    // (running/error/deleted) — it has nothing left to transition to, and the
    // server would only emit the current status and close. Saves a request +
    // a server-side DB read on every navigation to an already-running
    // workspace (the common case), a cold one included: the row has loaded
    // by now (rowRead).
    const known = queryClient.getQueryData(workspaceDetailQuery(workspaceId).queryKey);
    if (known?.status && TERMINAL_STATUSES.has(known.status)) return;

    const controller = new AbortController();
    void (async () => {
      try {
        await streamWorkspaceEvents(
          workspaceId,
          (status, sandboxState) => {
            patchWorkspaceStatusInCaches(queryClient, workspaceId, status);
            setWarming((prev) => {
              if (status !== 'starting') return false;
              if (sandboxState === 'archived') return 'archived';
              // A plain 'starting' must not downgrade an 'archived' we already
              // saw — the refinement event arrives after the generic one.
              return prev === 'archived' ? 'archived' : 'starting';
            });
          },
          controller.signal,
        );
      } catch (err) {
        if (import.meta.env?.DEV) {
          console.warn(
            '[useWarmWorkspaceSandbox] events stream ended',
            workspaceId,
            err,
          );
        }
      }
      // The stream closed (terminal status, server timeout, or a dropped
      // connection). If we never observed a terminal status, the optimistic
      // 'starting' written by warmWorkspace could be stale — the backend may
      // have reached 'running' after the stream died.
      if (controller.signal.aborted) return;
      const current = queryClient.getQueryData(workspaceDetailQuery(workspaceId).queryKey);
      if (!current?.status || !TERMINAL_STATUSES.has(current.status)) {
        // Fetch the authoritative status and reconcile local state. A bare
        // invalidateQueries can't clear the spinner: in TanStack v5 it only
        // refetches *active* queries, and even on refetch it never updates this
        // hook's local `warming` — so a stream that ends mid-'starting' (600s
        // server timeout or a dropped connection) would pin the spinner on
        // 'starting' indefinitely. staleTime 0: the stream's own patches just
        // stamped the entry fresh, and the point is a read past them.
        try {
          const fresh = await queryClient.fetchQuery({ ...workspaceDetailQuery(workspaceId), staleTime: 0 });
          const status = fresh?.status;
          if (status) patchWorkspaceStatusInCaches(queryClient, workspaceId, status);
          if (status !== 'starting') setWarming(false);
        } catch {
          // Best-effort reconcile; chat-time start surfaces real errors.
          setWarming(false);
        }
      } else {
        // Reached a terminal status — clear the warming spinner.
        setWarming(false);
      }
    })();
    return () => controller.abort();
  }, [workspaceId, queryClient, rowRead]);

  return warming;
}
