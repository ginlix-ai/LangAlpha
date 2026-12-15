import { changeDrive, needsDriveChoice, type DriveDraft } from './driveDraft';
import { useTranslation } from 'react-i18next';
import { Building2, Users, X } from 'lucide-react';
import { LookupFailure } from './LookupFailure';
import { AddChoice } from './SelectionField';
import { Select } from '@/components/ui/select';
import type { useWorkspaceDriveSpaces } from './useWorkspaceDriveSpaces';
import type { DriveGrant, DriveGrantView } from '@/types/sharedWorkspaces';

interface Props {
  teamIds?: string[];
  grants: DriveGrant[];
  connected?: DriveGrantView[];
  canManage: boolean;
  spaces: ReturnType<typeof useWorkspaceDriveSpaces>;
  busy: boolean;
  draft: DriveDraft;
  onChange: (next: DriveDraft) => void;
}

/** Connected spaces stay visible even to a manager who can only disconnect them. */
export function WorkspaceDrive({ teamIds = [], grants, connected = [], canManage, spaces, busy, draft, onChange }: Props) {
  const { t } = useTranslation();
  const { files, failed } = spaces;
  const choices = new Map<string, { name: string; teamId: string | null; eligible: boolean }>();
  for (const grant of connected) {
    choices.set(grant.space_id, { name: grant.name, teamId: grant.team_id, eligible: false });
  }
  const available = new Map<string, string>();
  for (const space of files) {
    const { id, team_id: teamId } = space;
    const name = space.name || space.folder;
    if (teamId && !teamIds.includes(teamId) && draft[id]?.origin !== 'manual' && !choices.has(id) && !grants.some((g) => g.space_id === id)) {
      available.set(id, name);
      continue;
    }
    choices.set(id, { name, teamId, eligible: true });
  }
  // A refresh can drop a space while its grant is still in the edit.
  // Keep that choice reversible without restoring access to its other modes.
  for (const { space_id: id } of grants) {
    const choice = draft[id];
    if (!choices.has(id) && choice?.name) {
      choices.set(id, { name: choice.name, teamId: choice.teamId ?? null, eligible: false });
    }
  }
  if (!choices.size && !available.size && !failed) return null;
  // A newly saved grant moves from files to connected. Keep its row in place.
  const rows = [...choices].sort(([aId, a], [bId, b]) =>
    Number(!!a.teamId) - Number(!!b.teamId) || a.name.localeCompare(b.name) || aId.localeCompare(bId),
  );
  return (
    <section className="flex min-w-0 shrink-0 flex-col gap-1.5 border-t border-(--color-border-muted) pt-4" aria-label={t('sharedWorkspace.drive.title')}>
      <div className="flex min-h-7 items-center justify-between gap-2">
        <h3 className="text-sm font-medium">{t('sharedWorkspace.drive.title')}</h3>
        {available.size > 0 && (
          <AddChoice
            label={t('sharedWorkspace.drive.addTeam')}
            disabled={busy}
            onPick={(id) => onChange({ ...draft, [id]: { origin: 'manual', writable: null } })}
          >
            {[...available].map(([id, name]) => <option key={id} value={id}>{name}</option>)}
          </AddChoice>
        )}
      </div>
      <p className="text-xs text-(--color-text-tertiary)">{t('sharedWorkspace.drive.hint')}</p>
      {failed && (
        <LookupFailure message={t('sharedWorkspace.drive.failed')} busy={busy || spaces.pending} retry={spaces.retry} />
      )}
      <div className="min-w-0">
        {rows.map(([id, { name, teamId, eligible }]) => {
          const grant = grants.find((g) => g.space_id === id);
          const current = connected.find((g) => g.space_id === id);
          const unresolved = eligible && needsDriveChoice(draft[id], teamIds);
          const mode = !grant ? 'off' : grant.writable ? 'write' : 'read';
          const Icon = teamId ? Users : Building2;
          return (
            <div key={id} className="border-b border-(--color-border-muted) py-1 last:border-0">
              <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2 max-[375px]:gap-1.5">
                <div className="flex min-w-0 items-center gap-2 max-[375px]:gap-1.5">
                  <Icon aria-hidden size={15} className="shrink-0 text-(--color-text-tertiary)" />
                  <span className="min-w-0 truncate text-sm max-[375px]:whitespace-normal max-[375px]:wrap-anywhere" title={name}>{name}</span>
                  {draft[id]?.origin === 'manual' && !grant && teamId && !teamIds.includes(teamId) && (
                    <button
                      type="button"
                      className="tap-target flex size-6 shrink-0 items-center justify-center rounded-md text-(--color-text-tertiary) hover:bg-(--color-bg-hover) hover:text-(--color-text-primary) [--tap-target-w:32px]"
                      aria-label={t('sharedWorkspace.removeSelection', { name })}
                      disabled={busy}
                      onClick={() => {
                        const next = { ...draft };
                        delete next[id];
                        onChange(next);
                      }}
                    >
                      <X size={16} />
                    </button>
                  )}
                </div>
                {canManage ? (
                  <Select
                    className="w-[10.75rem] md:w-[9.75rem] max-[375px]:w-40 max-[375px]:[&>select]:pl-2 max-[375px]:[&>select]:pr-7"
                    aria-label={t('sharedWorkspace.drive.access', { name })}
                    value={unresolved ? 'choose' : mode}
                    disabled={busy}
                    onChange={(e) => {
                      const writable = e.target.value === 'off' ? null : e.target.value === 'write';
                      const next = changeDrive(draft, id, writable, name, current, teamId ?? undefined);
                      if (unresolved && writable !== null) next[id].origin = 'manual';
                      onChange(next);
                    }}
                  >
                    {unresolved && <option value="choose" disabled>{t('sharedWorkspace.drive.choose')}</option>}
                    <option value="off">{t('sharedWorkspace.drive.off')}</option>
                    <option value="read" disabled={!eligible && current?.writable !== false}>{t('sharedWorkspace.drive.read')}</option>
                    <option value="write" disabled={!eligible && current?.writable !== true}>{t('sharedWorkspace.drive.write')}</option>
                  </Select>
                ) : <span className="text-sm">{t(`sharedWorkspace.drive.${mode}`)}</span>}
              </div>
              {unresolved && (
                <p role="status" className="text-xs text-(--color-text-secondary)">{t('sharedWorkspace.drive.teamGone')}</p>
              )}
              {!eligible && !current && grant && !failed && !spaces.pending && (
                <p role="status" className="text-xs text-(--color-text-secondary)">{t('sharedWorkspace.drive.unavailable')}</p>
              )}
              {current && (
                <div className="space-y-1 text-xs text-(--color-text-secondary)">
                  {current.outside_team && <p>{t('sharedWorkspace.drive.outside')}</p>}
                  {current.grantor_has_access === false && <p>{t('sharedWorkspace.drive.lost')}</p>}
                  {(current.outside_team === null || current.grantor_has_access === null) && <p>{t('sharedWorkspace.drive.unknown')}</p>}
                </div>
              )}
            </div>
          );
        })}
      </div>
    </section>
  );
}
