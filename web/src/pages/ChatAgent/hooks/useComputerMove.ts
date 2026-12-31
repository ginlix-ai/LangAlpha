/**
 * A whole computer's move to another one, read back from the server.
 *
 * It runs there once accepted, first a backup and then, on the owner's word,
 * the move, so every surface reads how far it is from the move itself. A row
 * of the computer list carries the last one, which is how a move asked for
 * before this page loaded is picked up.
 */
import { queryOptions, useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';

import { retryUnlessClientError } from '@/api/errors';
import { registerAuthReset } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { createValueStore } from '@/lib/valueStore';
import type { Computer, ComputerMove, ComputerMovePhase, ComputerMoveTarget, ComputersResponse } from '@/types/api';

import { cancelComputerMove, getComputerMove, getComputerMoveNeeds, goOnWithComputerMove, moveComputer } from '../utils/api';
import { invalidateMachine, patchComputerRow } from './useComputers';

const MOVE_POLL_MS = 1500;

// Narrowed on the phase, so a move that fails the test stays a move.
type In<Phase extends ComputerMovePhase> = ComputerMove & { phase: Phase };

/** The server is at work on it. A report waiting for its owner is not. */
export function isComputerMoveRunning(move: ComputerMove | null | undefined): move is In<'backing_up' | 'moving' | 'starting'> {
  return move?.phase === 'backing_up' || move?.phase === 'moving' || move?.phase === 'starting';
}

/** Running, or waiting for its owner to go on. */
export function isComputerMoveOpen(move: ComputerMove | null | undefined): move is In<'backing_up' | 'moving' | 'starting' | 'ready'> {
  return isComputerMoveRunning(move) || move?.phase === 'ready';
}

// The computers whose move this tab has seen open, kept so an ending read while nothing showed it is still told.
export const followedComputerMoves = createValueStore<ReadonlySet<string>>(new Set());
// Which phases have been told, by move: several pages mount the toasts, and a dialog showing one tells it too.
const told = new Set<string>();
registerAuthReset(() => {
  followedComputerMoves.set(new Set());
  told.clear();
});

export function followComputerMove(computerId: string) {
  const followed = followedComputerMoves.get();
  if (!followed.has(computerId)) followedComputerMoves.set(new Set(followed).add(computerId));
}

/** True for the first caller to tell of the move being where it is. */
export function tellComputerMove({ move_id, phase }: ComputerMove): boolean {
  const key = `${move_id}:${phase}`;
  if (told.has(key)) return false;
  told.add(key);
  return true;
}

/** Keep what was just learned of a move, on the computer's row too, and read again what a new phase changes. */
function settle(queryClient: QueryClient, computerId: string, before: ComputerMove | null | undefined, move: ComputerMove | null) {
  if (before?.move_id === move?.move_id && before?.phase === move?.phase) return;
  // Under way again, so a report it comes back with is a new one.
  if (isComputerMoveRunning(move)) told.delete(`${move.move_id}:ready`);
  patchComputerRow(queryClient, computerId, { move });
  invalidateMachine(queryClient);
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.storageAll() });
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.moveNeeds(computerId) });
  void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceMoves.all });
}

function rowMove(queryClient: QueryClient, computerId: string): ComputerMove | null | undefined {
  for (const [, list] of queryClient.getQueriesData<ComputersResponse>({ queryKey: queryKeys.computers.lists() })) {
    const row = list?.computers?.find((c) => c.computer_id === computerId);
    if (row) return row.move ?? null;
  }
  return undefined;
}

function moveQuery(queryClient: QueryClient, computerId: string) {
  const queryKey = queryKeys.computers.move(computerId);
  return queryOptions<ComputerMove | null>({
    queryKey,
    // Noticed here rather than in an effect, so once per read however many follow it.
    queryFn: async () => {
      const move = await getComputerMove(computerId);
      // The row can still show it under way where this is the first read.
      const before = queryClient.getQueryData<ComputerMove | null>(queryKey) ?? rowMove(queryClient, computerId);
      if (before !== undefined) settle(queryClient, computerId, before, move);
      return move;
    },
    staleTime: 0,
    retry: retryUnlessClientError,
    refetchInterval: (query) => (isComputerMoveRunning(query.state.data) ? MOVE_POLL_MS : false),
  });
}

/** The computer's last move with its report, read again while it runs. */
export function useComputerMove(computerId: string) {
  return useQuery(moveQuery(useQueryClient(), computerId));
}

/** The disk a move of it would need, by its last backup. */
export function useComputerMoveNeeds(computerId: string) {
  return useQuery({
    queryKey: queryKeys.computers.moveNeeds(computerId),
    queryFn: () => getComputerMoveNeeds(computerId),
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** Show an answered move at once, over a read that left before it. */
async function seed(queryClient: QueryClient, computerId: string, move: ComputerMove) {
  const queryKey = queryKeys.computers.move(computerId);
  followComputerMove(computerId);
  await queryClient.cancelQueries({ queryKey });
  const before = queryClient.getQueryData<ComputerMove | null>(queryKey);
  // An answer leaves the report out; the one that was read still stands beside the new phase.
  const report = move.report ?? (before?.move_id === move.move_id ? before.report : null);
  queryClient.setQueryData(queryKey, { ...move, report });
  settle(queryClient, computerId, before, move);
}

export interface MoveComputerVariables {
  target: ComputerMoveTarget;
  fromBackup?: boolean;
  stopRunning?: boolean;
}

/** Ask for a move; accepted, its first backup is under way. */
export function useMoveComputer(computerId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ target, ...options }: MoveComputerVariables) => moveComputer(computerId, target, options),
    onSuccess: (move) => seed(queryClient, computerId, move),
  });
}

/** Go on from the report. A refusal can mean it changed, so it is read again. */
export function useGoOnWithComputerMove(computerId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ moveId, without, stopRunning }: { moveId: string; without: number; stopRunning?: boolean }) =>
      goOnWithComputerMove(computerId, moveId, without, stopRunning),
    onSuccess: (move) => seed(queryClient, computerId, move),
    onError: () => void queryClient.invalidateQueries({ queryKey: queryKeys.computers.move(computerId) }),
  });
}

export function useCancelComputerMove(computerId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (moveId: string) => cancelComputerMove(computerId, moveId),
    onSuccess: (move) => seed(queryClient, computerId, move),
    onError: () => void queryClient.invalidateQueries({ queryKey: queryKeys.computers.move(computerId) }),
  });
}

/** What a move already asked for would be asked for with again: the computer made for it, where some of it is there by now. */
export function targetOf(move: ComputerMove, computers: readonly Pick<Computer, 'computer_id'>[]): ComputerMoveTarget | null {
  if (move.back) return { back: true };
  if (move.target_computer_id && computers.some((c) => c.computer_id === move.target_computer_id)) return { computer_id: move.target_computer_id };
  if (move.target_kind) {
    return { new: { kind: move.target_kind, name: move.target_name ?? undefined, resource_tier: move.target_tier ?? undefined } };
  }
  return null;
}
