import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Select } from '@/components/ui/select';
import { useChangeMembers, useWorkspaceMembers } from '@/hooks/useSharedWorkspaces';
import { useUser } from '@/hooks/useUser';
import { refreshBots } from '@/lib/artifactCache';
import { queryKeys } from '@/lib/queryKeys';
import { sharedRefusal, type SharedRefusal } from '@/lib/sharedWorkspaceRefusal';
import { deleteWorkspace } from '@/pages/ChatAgent/utils/api';
import { SharedRefusalRow } from './SharedRefusalRow';

export type RemovalAction = 'leave' | 'delete';

/** The same explicit confirmation from a gallery card or the People drawer. */
export function WorkspaceRemovalDialog({ action, workspaceId, workspaceName, onClose, onRemoved, onAddPeople }: {
  action: RemovalAction;
  workspaceId: string;
  workspaceName: string;
  onClose: () => void;
  onRemoved: () => void;
  onAddPeople: () => void;
}) {
  const { t } = useTranslation();
  const { user } = useUser();
  const queryClient = useQueryClient();
  const change = useChangeMembers(workspaceId);
  const [deleting, setDeleting] = useState(false);
  const [refusal, setRefusal] = useState<SharedRefusal | null>(null);
  const [confirmDelete, setConfirmDelete] = useState(action === 'delete');
  const [selection, setSelection] = useState<{ successor: string; revision: number } | null>(null);
  const members = useWorkspaceMembers(workspaceId, !confirmDelete);
  const view = members.data;
  const lastManager = !confirmDelete && view?.you.role === 'manager'
    && !view.members.some((m) => m.user_id !== user?.user_id && m.role === 'manager' && m.active !== false);
  const candidates = view?.members.filter((m) => m.role === 'member' && m.active) ?? [];
  const selected = selection && selection.revision === view?.access_revision
    && candidates.some((m) => m.user_id === selection.successor) ? selection : null;
  const workspace = view?.name ?? workspaceName;
  const leaving = !confirmDelete && !lastManager;
  const busy = deleting || change.isPending;
  const canLeave = !!user?.user_id && !!view && view.you.listed !== false;
  const confirm = async () => {
    if (busy) return;
    setRefusal(null);
    try {
      if (lastManager) {
        if (!selected) return;
        await change.mutateAsync(selected);
      } else if (leaving) {
        if (!user?.user_id) return;
        await change.mutateAsync({ leave: user.user_id });
      } else {
        setDeleting(true);
        await deleteWorkspace(workspaceId);
        refreshBots(queryClient);
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.all });
        void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.list() });
      }
      onRemoved();
    } catch (err) {
      setRefusal(sharedRefusal(err));
    } finally {
      setDeleting(false);
    }
  };
  return (
    <Dialog open onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
      <DialogContent closeDisabled={busy}>
        {leaving && !view ? (
          <DialogHeader>
            <DialogTitle>{t('sharedWorkspace.members.leaveWorkspace')}</DialogTitle>
            <DialogDescription>{t(members.isError ? 'sharedWorkspace.refusal.unavailable' : 'common.loading')}</DialogDescription>
          </DialogHeader>
        ) : lastManager ? (
          <>
            <DialogHeader>
              <DialogTitle>{t('sharedWorkspace.members.lastManagerTitle')}</DialogTitle>
              <DialogDescription className="wrap-anywhere">
                {t(candidates.length ? 'sharedWorkspace.members.transferBody' : 'sharedWorkspace.members.addFirst', { workspace })}
              </DialogDescription>
            </DialogHeader>
            {candidates.length > 0 && (
              <label className="flex min-w-0 flex-col gap-1.5 text-sm font-medium">
                {t('sharedWorkspace.members.newManager')}
                <Select
                  value={selected?.successor ?? ''}
                  disabled={busy}
                  onChange={(e) => {
                    setRefusal(null);
                    setSelection({ successor: e.target.value, revision: view.access_revision ?? 0 });
                  }}
                >
                  <option disabled value="">{t('sharedWorkspace.members.chooseMember')}</option>
                  {candidates.map((m) => (
                    <option key={m.user_id} value={m.user_id}>
                      {[m.name, m.email].filter(Boolean).join(' · ') || m.user_id}
                    </option>
                  ))}
                </Select>
              </label>
            )}
            {candidates.length > 0 && (view.everyone || view.teams?.length || view.team) ? (
              <p className="text-sm text-(--color-text-secondary)">{t('sharedWorkspace.members.inheritedAccess')}</p>
            ) : null}
            {refusal && <SharedRefusalRow refusal={refusal} />}
            <DialogFooter className="gap-2 sm:space-x-0">
              <Button
                className="text-destructive sm:mr-auto"
                variant="ghost"
                size="sm"
                disabled={busy}
                onClick={() => { setRefusal(null); setConfirmDelete(true); }}
              >
                {t('sharedWorkspace.members.deleteWorkspace')}
              </Button>
              <Button variant="ghost" size="sm" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
              {candidates.length ? (
                <Button size="sm" onClick={() => void confirm()} disabled={busy || !selected}>
                  {t('sharedWorkspace.members.transferLeave')}
                </Button>
              ) : (
                <Button size="sm" onClick={onAddPeople} disabled={busy}>{t('sharedWorkspace.members.addPeople')}</Button>
              )}
            </DialogFooter>
          </>
        ) : (
          <>
            <DialogHeader>
              <DialogTitle>{t(leaving ? 'sharedWorkspace.members.leaveWorkspace' : 'sharedWorkspace.members.deleteWorkspace')}</DialogTitle>
              <DialogDescription className="wrap-anywhere">
                {t(leaving ? 'sharedWorkspace.members.leaveConfirm' : 'sharedWorkspace.members.deleteConfirm', { workspace })}
              </DialogDescription>
            </DialogHeader>
            {refusal && <SharedRefusalRow refusal={refusal} />}
            <DialogFooter>
              <Button variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
              <Button variant="destructive" onClick={() => void confirm()} disabled={busy || (leaving && !canLeave)}>
                {t(leaving ? 'sharedWorkspace.members.leave' : 'common.delete')}
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
