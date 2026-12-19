import { useState, useId } from 'react';
import { useTranslation } from 'react-i18next';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { Dialog, DialogFooter } from '@/components/ui/dialog';
import { WorkspaceDrawer } from './WorkspaceDrawer';
import { WorkspaceDetailsFields } from './WorkspaceDetailsFields';
import { Button } from '@/components/ui/button';
import { TeamPicker } from './TeamSection';
import { SelectionChip } from './SelectionField';
import { PeopleInput } from './PeopleInput';
import { useAccount } from '@/hooks/useAccount';
import { useCreateSharedWorkspace } from '@/hooks/useSharedWorkspaces';
import { parseEmails, validAddress } from '@/lib/emailList';
import { sharedRefusal, type SharedRefusal } from '@/lib/sharedWorkspaceRefusal';
import { WorkspaceDrive } from './WorkspaceDrive';
import { useWorkspaceDriveSpaces } from './useWorkspaceDriveSpaces';
import { useDriveWarning } from './useDriveWarning';
import { createGrants, forTeams, needsDriveChoice, type DriveDraft } from './driveDraft';
import { MAX_WORKSPACE_INVITATIONS, type SharedWorkspaceEntry } from '@/types/sharedWorkspaces';
import { SharedRefusalRow } from './SharedRefusalRow';
import { SwitchRow } from './SwitchRow';

interface Props {
  open: boolean;
  allowed?: boolean;
  onClose: () => void;
  onCreated: (entry: SharedWorkspaceEntry) => void;
}

export function CreateSharedWorkspaceDialog({ open, allowed = true, onClose, onCreated }: Props) {
  const { t } = useTranslation();
  const { organizationLabel: org, teams } = useAccount();
  const create = useCreateSharedWorkspace();
  const driveSpaces = useWorkspaceDriveSpaces(open);
  const [overrides, setOverrides] = useState<DriveDraft>({});
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [emails, setEmails] = useState<string[]>([]);
  const [input, setInput] = useState('');
  const [everyone, setEveryone] = useState(false);
  const [selected, setSelected] = useState<string[]>([]);
  const [discardOpen, setDiscardOpen] = useState(false);
  const [refusal, setRefusal] = useState<SharedRefusal | null>(null);
  const ids = { form: useId(), emails: useId(), everyone: useId(), team: useId() };
  // A team chosen and then gone from the account (it was left meanwhile) is not sent.
  const teamIds = selected.filter((id) => teams.some((team) => team.id === id));
  // A team can be picked before the Drive lookup finishes. Remember each
  // suggestion when it first appears, even if the next refresh drops it.
  const suggestions = driveSpaces.files.filter((s) => s.team_id && selected.includes(s.team_id) && !overrides[s.id]);
  if (open && suggestions.length) {
    const next = { ...overrides };
    for (const space of suggestions) {
      next[space.id] = {
        origin: 'suggested', writable: true, teamId: space.team_id ?? undefined, name: space.name || space.folder,
      };
    }
    setOverrides(next);
  }
  const pending = parseEmails(input);
  const { grants, unavailable } = createGrants(driveSpaces.files, teamIds, overrides);
  const members = [...new Set([...emails, ...pending.map((email) => email.toLowerCase())])];
  const tooMany = members.length > MAX_WORKSPACE_INVITATIONS;
  const valid = allowed && !tooMany && !unavailable && pending.every(validAddress) && !driveSpaces.pending && !driveSpaces.failed;
  const busy = create.isPending;
  const trimmed = name.trim();

  const submission = {
    name: trimmed,
    ...(grants.length ? { drive: grants } : {}),
    ...(description.trim() ? { description: description.trim() } : {}),
    everyone,
    members,
    ...(teamIds.length && !everyone ? { team_ids: teamIds } : {}),
  };
  const { warn, warning } = useDriveWarning(!valid || busy, JSON.stringify([submission, unavailable]));
  const changeTeams = (ids: string[]) => {
    setSelected(ids);
    setOverrides((prev) => {
      const next = forTeams(prev, ids);
      // Picking another team must not silently resolve a missing team's Drive.
      for (const [id, choice] of Object.entries(prev)) {
        if (needsDriveChoice(choice, teamIds)) next[id] = choice;
      }
      return next;
    });
  };
  const reset = () => {
    setOverrides({}); setName(''); setDescription(''); setEmails([]); setInput(''); setEveryone(false); setSelected([]); setRefusal(null);
  };
  const discard = () => {
    reset();
    onClose();
  };
  const close = () => {
    if (busy) return;
    const dirty = trimmed || description.trim() || input.trim() || emails.length || selected.length
      || everyone || Object.values(overrides).some((grant) => grant.origin === 'manual' || grant.writable !== true);
    if (dirty) setDiscardOpen(true);
    else discard();
  };

  const submit = async (confirmation?: string) => {
    if (!trimmed || busy || !valid) return;
    setRefusal(null);
    try {
      const entry = await create.mutateAsync({
        ...submission,
        ...(confirmation ? { drive_confirmation: confirmation } : {}),
      });
      reset();
      onCreated(entry);
    } catch (err) {
      if (!warn(err, submit)) setRefusal(sharedRefusal(err));
    }
  };

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!next) close(); }}>
      <WorkspaceDrawer
        title={t('workspaces:sharedWorkspace.create.title')}
        description={t('workspaces:sharedWorkspace.create.description', { organization: org })}
        footer={(
          <>
            {!allowed && <p role="status" className="text-sm">{t('workspaces:sharedWorkspace.create.unavailable')}</p>}
            {refusal && <SharedRefusalRow refusal={refusal} />}
            <DialogFooter className="flex-row justify-end gap-2 sm:space-x-0">
              <Button type="button" variant="ghost" onClick={close} disabled={busy}>{t('common.cancel')}</Button>
              <Button type="submit" form={ids.form} disabled={!trimmed || busy || !valid}>
                {busy ? t('workspaces:sharedWorkspace.create.creating') : t('workspaces:sharedWorkspace.create.submit')}
              </Button>
            </DialogFooter>
          </>
        )}
      >
        <form
          id={ids.form}
          className="flex min-w-0 flex-col gap-3 md:gap-4"
          onSubmit={(e) => { e.preventDefault(); void submit(); }}
        >
          <WorkspaceDetailsFields
            name={name}
            description={description}
            setName={setName}
            setDescription={setDescription}
            disabled={busy}
            autoFocus
          />
          <SwitchRow
            divided
            id={ids.everyone}
            label={t('sharedWorkspace.everyone', { organization: org })}
            description={t('workspaces:sharedWorkspace.create.everyoneBody')}
            disabled={busy}
            checked={everyone}
            onChange={() => { setEveryone((v) => !v); changeTeams([]); }}
          />
          {teams.length > 0 && !everyone && (
            <div className="flex flex-col gap-1.5">
              <label htmlFor={ids.team} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
                {t('sharedWorkspace.team.label')}
                <span className="ml-1.5 font-normal" style={{ color: 'var(--color-text-tertiary)' }}>{t('common.optional')}</span>
              </label>
              <TeamPicker id={ids.team} myTeams={teams} selected={teamIds} busy={busy} onChange={changeTeams}>
                {teamIds.map((id) => (
                  <SelectionChip
                    key={id}
                    name={teams.find((team) => team.id === id)!.name}
                    disabled={busy}
                    onRemove={() => changeTeams(teamIds.filter((other) => other !== id))}
                  />
                ))}
              </TeamPicker>
              <span id={`${ids.team}-hint`} className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('workspaces:sharedWorkspace.create.teamHint')}
              </span>
            </div>
          )}
          <div className="flex flex-col gap-1.5">
            <label htmlFor={ids.emails} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
              {everyone ? t('workspaces:sharedWorkspace.create.alsoManagers') : t('sharedWorkspace.create.people')}
            </label>
            <PeopleInput
              id={ids.emails}
              hint={t('sharedWorkspace.create.peopleHint', { organization: org })}
              value={input}
              onChange={setInput}
              selected={emails}
              onRemove={(email) => setEmails(emails.filter((other) => other !== email))}
              busy={busy}
              onSelect={(picked) => {
                setEmails([...new Set([...emails, ...picked.map((email) => email.toLowerCase())])]);
                setInput('');
              }}
            />
            {tooMany && <p role="alert" className="text-xs text-destructive">{t('sharedWorkspace.refusal.tooMany')}</p>}
          </div>
          <WorkspaceDrive
            teamIds={teamIds}
            spaces={driveSpaces}
            grants={grants}
            canManage
            busy={busy}
            draft={overrides}
            onChange={setOverrides}
          />
        </form>
        {warning}
        {discardOpen && (
          <ConfirmDialog
            open
            title={t('sharedWorkspace.update.discardTitle')}
            message={t('workspaces:sharedWorkspace.create.discardBody')}
            cancelLabel={t('sharedWorkspace.update.keepEditing')}
            confirmLabel={t('sharedWorkspace.update.discard')}
            onOpenChange={setDiscardOpen}
            onConfirm={discard}
          />
        )}
      </WorkspaceDrawer>
    </Dialog>
  );
}
