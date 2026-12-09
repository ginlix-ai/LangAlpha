import { lazy, Suspense, useEffect, useState, type ReactNode } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { answeredElsewhere, decideCliApproval } from '@/api/cliApprovals';
import { toast } from '@/components/ui/use-toast';
import { usePendingCliApprovalsQuery } from '@/hooks/useCliApprovals';
import { useNow } from '@/hooks/useNow';
import { withCopy } from '@/i18n';
import { queryKeys } from '@/lib/queryKeys';
import type { ShownApproval } from './ApprovalParts';

// Off first load: most sessions never see a request. A request is answered
// with a decision, or (a secret request) with a value.
const CliApprovalDialog = lazy(() => import('./CliApprovalDialog'));
// Its value field speaks the vault's words for showing and hiding a key.
const SecretRequestDialog = lazy(withCopy(() => import('./SecretRequestDialog'), ['vault']));

const EMPTY: ReadonlySet<string> = new Set();

/**
 * Puts each request the agent made from a command to the user, oldest first,
 * on whatever page is open. Mounted once in the app shell beside the user
 * feed, which tells it when one arrives or is answered elsewhere.
 *
 * An answer closes the dialog at once and the next request takes its place;
 * a failed one brings it back with a toast, and one answered elsewhere or
 * run out (409) just reads the list again. A secret request is answered with
 * its value instead, so its dialog stays until the save lands. Closed without
 * an answer, a request stays waiting on the server but is not shown here again.
 *
 * `fallback` is another prompt that opens unasked (a vendor's terms). It is
 * held while a request shows or before the list has been read, so it takes
 * its turn after these, never beside or ahead of them. It stays mounted while
 * held, since an answer it sent may still be in flight and must not be asked
 * again.
 */
export function CliApprovalHost({ fallback }: { fallback?: (held: boolean) => ReactNode } = {}) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { approvals: pending, read } = usePendingCliApprovalsQuery();
  // Answered here (until the list catches up) or closed without an answer.
  // Changed one id at a time: an answer that settles late (a secret's save)
  // must not undo a dismissal made since. It holds one id per request this
  // tab saw, which a session keeps few of.
  const [hidden, setHidden] = useState<ReadonlySet<string>>(EMPTY);
  const now = useNow(1000, pending.length > 0);

  const hide = (id: string, on: boolean) =>
    setHidden((prev) => {
      if (prev.has(id) === on) return prev;
      const next = new Set(prev);
      if (on) next.add(id);
      else next.delete(id);
      return next;
    });

  const refresh = () => queryClient.invalidateQueries({ queryKey: queryKeys.cliApprovals.pending() });

  const decide = useMutation({
    mutationFn: ({ id, approve }: { id: string; approve: boolean }) => decideCliApproval(id, approve),
    onMutate: ({ id }) => hide(id, true),
    onError: (err, { id }) => {
      if (answeredElsewhere(err)) return;
      hide(id, false);
      toast({ variant: 'destructive', description: t('cliApproval.failed') });
    },
    onSettled: () => refresh(),
  });

  // The server lists only what still waits; this browser's clock may be off
  // from it, so it times the countdown and never decides what shows.
  const waiting = pending.filter((a) => !hidden.has(a.approval_id));
  // Once a countdown runs out here, ask the server once whether it still waits.
  const lapsed = waiting
    .filter((a) => Date.parse(a.expires_at) <= now)
    .map((a) => a.approval_id)
    .join(',');
  useEffect(() => {
    if (lapsed) void queryClient.invalidateQueries({ queryKey: queryKeys.cliApprovals.pending() });
  }, [lapsed, queryClient]);
  const current = waiting[0];
  // What every dialog takes from here, whichever way it is answered.
  const shown: ShownApproval | undefined = current && {
    more: waiting.length - 1,
    now,
    onDismiss: () => hide(current.approval_id, true),
  };

  return (
    <>
      {fallback?.(!read || current !== undefined)}
      {current && shown && (
        <Suspense fallback={null}>
          {current.action === 'secret_request' ? (
            <SecretRequestDialog
              key={current.approval_id}
              {...shown}
              approval={current}
              onDecline={() => decide.mutate({ id: current.approval_id, approve: false })}
              onAnswered={() => {
                hide(current.approval_id, true);
                void refresh();
              }}
            />
          ) : (
            <CliApprovalDialog
              key={current.approval_id}
              {...shown}
              approval={current}
              onAnswer={(approve) => decide.mutate({ id: current.approval_id, approve })}
            />
          )}
        </Suspense>
      )}
    </>
  );
}
