import { useState, useId, useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { MoreHorizontal, X } from 'lucide-react';
import { apiErrorObject } from '@/api/errors';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { Dialog } from '@/components/ui/dialog';
import { maySetBots, useWorkspaceEdits } from './useWorkspaceEdits';
import { WorkspaceDetailsFields } from './WorkspaceDetailsFields';
import { WorkspaceDrawer } from './WorkspaceDrawer';
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger, DESTRUCTIVE_ITEM,
} from '@/components/ui/dropdown-menu';
import { LookupFailure } from './LookupFailure';
import { PeopleInput } from './PeopleInput';
import { Button } from '@/components/ui/button';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { useAccount } from '@/hooks/useAccount';
import { useUser } from '@/hooks/useUser';
import { WorkspaceDrive } from './WorkspaceDrive';
import { useWorkspaceDriveSpaces } from './useWorkspaceDriveSpaces';
import { useDriveWarning } from './useDriveWarning';
import { type AudienceTeam, useChangeMembers, useSharedEntry, useWorkspaceAudience, useWorkspaceMembers } from '@/hooks/useSharedWorkspaces';
import { sharedRefusal, type SharedRefusal } from '@/lib/sharedWorkspaceRefusal';
import { WorkspaceRemovalDialog, type RemovalAction } from './WorkspaceRemovalDialog';
import { MAX_WORKSPACE_INVITATIONS, type WorkspaceEdits } from '@/types/sharedWorkspaces';
import { SharedRefusalRow } from './SharedRefusalRow';
import { SettingSwitch } from './SettingSwitch';
import { SwitchRow } from './SwitchRow';
import { ShareOutSetting } from './ShareOutSetting';
import { SectionLabel, TeamSection } from './TeamSection';
import { BotMakersSetting } from './BotMakersSetting';
import { useWorkspaceBotsOn } from '@/hooks/useWorkspaceBots';
import { useBotsInSharedAccess } from '@/hooks/useBotSeats';
import { personLabel } from '@/lib/sharedThreads';

interface Props {
  workspaceId: string;
  workspaceName: string;
  focusPeople?: boolean;
  open: boolean;
  onClose: () => void;
}

/**
 * Who is in a shared workspace and what each may do. Everyone sees the list,
 * and anyone added to it may leave; a manager adds people by email, opens it
 * to the whole organization or names teams, chooses who may
 * share its work outside it, whether members may bring their bots, who may
 * make bots in it and whether those answer other workspaces' calls, changes
 * roles and removes people, and deletes the workspace. An organization admin
 * who is not a manager may change only the two bot settings. A workspace that names teams shows them before the
 * people added individually: someone reaches it through either, so a person
 * in both is marked, and taking them off the list keeps them in.
 * Refusals stay visible beside the actions while the member list scrolls.
 */
export function MembersDialog(props: Props) {
  return <WorkspacePeople key={props.workspaceId} {...props} />;
}

function WorkspacePeople({ workspaceId, workspaceName, focusPeople, open, onClose }: Props) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { organizationLabel: org, teams: myTeams } = useAccount();
  const { user } = useUser();
  const me = user?.user_id ?? null;
  const members = useWorkspaceMembers(workspaceId, open);
  const change = useChangeMembers(workspaceId);
  const [refusal, setRefusal] = useState<SharedRefusal | null>(null);
  const [removal, setRemoval] = useState<RemovalAction | null>(null);
  const [discardOpen, setDiscardOpen] = useState(false);
  const [saved, setSaved] = useState(false);
  const [savedRevision, setSavedRevision] = useState<number | null>(null);
  const ids = { email: useId(), everyone: useId() };
  const clearFeedback = () => {
    setSaved(false);
    setRefusal(null);
  };
  const draft = useWorkspaceEdits(members.data, clearFeedback);
  // Keep the submitted values visible while the saved revision is loading.
  const refreshing = savedRevision !== null && (members.data?.access_revision ?? 0) <= savedRevision;
  if (savedRevision !== null && !refreshing) {
    setSavedRevision(null);
    draft.reset();
  }
  const { view, edits, stale, stage } = draft;
  const dirty = draft.dirty && !refreshing;
  const conflict = refusal && apiErrorObject(change.error)?.type === 'workspace_access_changed';
  const awaitingRead = refreshing || (!!conflict && (members.isFetching || members.isError));
  const canManage = !!view?.you.can_manage;
  const [adding, setAdding] = useState(focusPeople);
  useEffect(() => {
    if (!adding || !open || !canManage) return;
    const frame = requestAnimationFrame(() => {
      document.getElementById(ids.email)?.focus();
      setAdding(false);
    });
    return () => cancelAnimationFrame(frame);
  }, [adding, open, canManage, ids.email]);
  const driveSpaces = useWorkspaceDriveSpaces(open && (view?.you.role === 'manager' || !!view?.you.team_admin));
  const busy = change.isPending;
  const locked = busy || stale || awaitingRead;
  const { teams: savedTeams } = useWorkspaceAudience(useSharedEntry(workspaceId), { people: open, roster: open });
  const everyone = !!edits?.everyone;
  const teams: AudienceTeam[] = everyone ? [] : (edits?.team_ids ?? []).map((id) =>
    savedTeams.find((team) => team.id === id) ?? {
      id, name: myTeams.find((team) => team.id === id)?.name ?? view?.teams?.find((team) => team.id === id)?.name ?? null,
      people: undefined, loading: false, failed: false,
    });
  const showTeam = !!view && !everyone && (teams.length > 0 || (canManage && myTeams.length > 0));
  const teamNames = (userId?: string) => teams
    .filter((team) => !userId || team.people?.some((person) => person.active && person.user_id === userId))
    .map((team) => team.name ?? t('sharedWorkspace.team.unnamed')).join(', ');
  const listed = !!view && view.you.listed !== false;
  const botsShared = useBotsInSharedAccess().read;
  const workspaceBotsOn = useWorkspaceBotsOn();
  const canSetBots = !!view && maySetBots(view.you);
  const canSave = canManage || (canSetBots && workspaceBotsOn);

  /** The workspace is no longer the caller's to open: leave it. */
  const goneFromHere = () => {
    onClose();
    navigate('/chat', { replace: true });
  };

  const { input: email, invalidEmail, duplicates, submission } = draft;
  const name = edits?.name ?? view?.name ?? workspaceName;
  const description = edits?.description ?? view?.description ?? '';
  const pendingDuplicates = duplicates.filter((email) => !edits?.add.includes(email));
  const tooMany = (submission?.add.length ?? 0) > MAX_WORKSPACE_INVITATIONS;
  const invalid = tooMany || invalidEmail || duplicates.length > 0 || !name.trim();
  const { warn, warning } = useDriveWarning(
    locked || !canManage || invalid, open && !stale ? JSON.stringify(submission) : '',
  );
  const reset = () => {
    draft.reset();
    clearFeedback();
  };
  const requestClose = () => {
    if (busy) return;
    if (dirty) setDiscardOpen(true);
    else onClose();
  };
  const save = async (body: WorkspaceEdits) => {
    clearFeedback();
    const { bot_makers, bot_outside_calls } = body;
    try {
      // An organization admin who does not manage it may send only the bot settings.
      const result = await change.mutateAsync(canManage ? { edits: body } : { bots: { bot_makers, bot_outside_calls } });
      if (result === undefined) setSavedRevision(body.access_revision);
      else draft.reset();
      if (result === null) goneFromHere();
      else setSaved(true);
    } catch (err) {
      if (!warn(err, (key) => void save({ ...body, drive_confirmation: key }))) {
        setRefusal(sharedRefusal(err));
      }
    }
  };
  const submit = () => {
    if (!submission || locked || !canSave || !dirty || invalid) return;
    void save(submission);
  };

  const addForm = canManage && edits && (
    <>
      <label htmlFor={ids.email} className="sr-only">{t('sharedWorkspace.members.addLabel')}</label>
      <PeopleInput
        id={ids.email}
        value={email}
        busy={locked}
        onChange={(text) => stage({}, text)}
        exclude={view?.members.map((m) => m.email ?? '')}
        selected={edits.add}
        onSelect={(emails) => {
          stage({ add: [...new Set([...edits.add, ...emails.map((item) => item.toLowerCase())])] }, '');
        }}
      />
    </>
  );

  const footer = (refusal || listed || canSave) && (
    <>
      {awaitingRead && !members.isFetching && (
        <LookupFailure message={t('sharedWorkspace.update.reloadFailed')} busy={busy} retry={() => { void members.refetch(); }} />
      )}
      {stale && !busy ? <p role="alert" className="text-sm">{t('sharedWorkspace.update.stale')}</p>
        : refusal && <SharedRefusalRow refusal={refusal} />}
      {canSave ? (
        <div className="flex items-center gap-2">
          {!canManage ? listed && (
            <Button variant="ghost" size="sm" onClick={() => setRemoval('leave')} disabled={locked || dirty}>
              {t('sharedWorkspace.members.leaveWorkspace')}
            </Button>
          ) : <DropdownMenu modal={false}>
            <DropdownMenuTrigger asChild>
              <Button variant="ghost" size="sm" className="w-9 px-0" disabled={locked || dirty}
                aria-label={t('sharedWorkspace.update.actions')} title={t('sharedWorkspace.update.actions')}>
                <MoreHorizontal size={18} />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="start" side="top">
              {listed && (
                <DropdownMenuItem onSelect={() => setRemoval('leave')}>
                  {t('sharedWorkspace.members.leaveWorkspace')}
                </DropdownMenuItem>
              )}
              <DropdownMenuItem className={DESTRUCTIVE_ITEM} onSelect={() => setRemoval('delete')}>
                {t('sharedWorkspace.members.deleteWorkspace')}
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>}
          <span role="status" className="mr-auto min-w-0 truncate text-xs text-(--color-text-secondary)">
            {saved && t('sharedWorkspace.update.saved')}
          </span>
          <Button variant="ghost" size="sm" onClick={reset} disabled={busy || awaitingRead || !draft.hasDraft}>
            {t('sharedWorkspace.update.reset')}
          </Button>
          <Button size="sm" onClick={submit} disabled={locked || !dirty || invalid}>
            {t('sharedWorkspace.update.confirm')}
          </Button>
        </div>
      ) : listed && (
        <Button variant="ghost" size="sm" className="self-start" onClick={() => setRemoval('leave')} disabled={locked}>
          {t('sharedWorkspace.members.leaveWorkspace')}
        </Button>
      )}
    </>
  );

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!next) requestClose(); }}>
      <WorkspaceDrawer
        title={t(canManage ? 'sharedWorkspace.edit' : 'sharedWorkspace.members.title')}
        description={t('sharedWorkspace.members.description', { workspace: view?.name ?? workspaceName })}
        footer={footer}
        onClosed={reset}
      >
        {members.isError && !view ? (
          <SharedRefusalRow refusal={sharedRefusal(members.error)} />
        ) : !view ? (
          <p role="status" className="text-sm text-(--color-text-secondary)">{t('common.loading')}</p>
        ) : (
          <div className="flex min-w-0 flex-col gap-4">
            {canManage && (
              <WorkspaceDetailsFields
                name={name}
                description={description}
                disabled={locked}
                setName={(name) => stage({ name })}
                setDescription={(description) => stage({ description })}
              />
            )}
            <SwitchRow
              divided={canManage}
              id={ids.everyone}
              label={t('sharedWorkspace.everyone', { organization: org })}
              description={canManage
                ? (myTeams.length || teams.length ? t('sharedWorkspace.team.everyoneClears') : t('sharedWorkspace.members.everyoneBody'))
                : view?.everyone
                  ? t('sharedWorkspace.members.everyoneOn')
                  : teams.length
                    ? t('sharedWorkspace.members.everyoneOffTeam', { team: teamNames() })
                    : t('sharedWorkspace.members.everyoneOff')}
              checked={everyone}
              disabled={locked}
              showSwitch={canManage}
              onChange={() => stage({ everyone: !everyone })}
            />

            {showTeam && (
              <TeamSection
                teams={teams}
                canManage={canManage}
                myTeams={myTeams}
                busy={locked}
                onChange={(team_ids) => stage({ team_ids })}
              />
            )}
            <div className="flex min-w-0 flex-col gap-2">
              <SectionLabel>{t('sharedWorkspace.team.individually')}</SectionLabel>
              {addForm}
              {tooMany && <p role="alert" className="text-xs text-destructive">{t('sharedWorkspace.refusal.tooMany')}</p>}
              {pendingDuplicates.length > 0 && (
                <p role="alert" className="wrap-anywhere text-xs text-destructive">
                  {t('sharedWorkspace.update.alreadyListed', { emails: pendingDuplicates.join(', ') })}
                </p>
              )}
              {invalidEmail && <p className="text-xs text-(--color-text-secondary)">{t('sharedWorkspace.update.invalidEmail')}</p>}

              <ul className="flex min-w-0 flex-col" aria-label={t('sharedWorkspace.members.title')} aria-busy={members.isLoading}>
                {(view?.members ?? []).map((m) => {
                  const mine = m.user_id === me;
                  const alsoIn = teamNames(m.user_id);
                  const removed = edits?.roles[m.user_id] === null;
                  const role = edits?.roles[m.user_id] ?? m.role;
                  return (
                    <li key={m.user_id} className="flex min-w-0 items-center gap-3 border-t py-2.5 first:border-t-0" style={{ borderColor: 'var(--color-border-muted)' }}>
                      <PersonAvatar name={m.name} email={m.email} avatarUrl={m.avatar_url} size={28} />
                      <div className="flex min-w-0 flex-1 flex-col">
                        <span className="truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
                          {personLabel(t, { name: m.name || m.email, mine: false })}
                          {mine && <span className="ml-1.5 font-normal" style={{ color: 'var(--color-text-tertiary)' }}>{t('sharedWorkspace.you')}</span>}
                        </span>
                        <span className="truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                          {removed
                            ? t('sharedWorkspace.update.removed')
                            : m.active === false
                              ? t('sharedWorkspace.members.noLongerActive')
                              : alsoIn ? t('sharedWorkspace.team.alsoIn', { team: alsoIn }) : m.email}
                        </span>
                      </div>
                      {removed ? (
                        <Button size="sm" variant="ghost" disabled={locked} onClick={() => draft.role(m.user_id, m.role)}>
                          {t('sharedWorkspace.update.undo')}
                        </Button>
                      ) : <span className="shrink-0 text-xs text-(--color-text-secondary)">{t(`sharedWorkspace.role.${role}`)}</span>}
                      {!removed && (canManage || mine) && (
                        <DropdownMenu modal={false}>
                          <DropdownMenuTrigger asChild>
                            <button
                              type="button"
                              className="tap-target flex h-7 w-7 shrink-0 items-center justify-center rounded-md hover:bg-(--color-bg-hover) focus-visible:ring-2 focus-visible:ring-ring"
                              style={{ color: 'var(--color-text-tertiary)' }}
                              aria-label={t('sharedWorkspace.members.optionsFor', { name: m.name || m.email || '' })}
                              disabled={locked}
                            >
                              <MoreHorizontal className="h-4 w-4" />
                            </button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end" sideOffset={4}>
                            {canManage && (
                              <DropdownMenuItem onSelect={() => draft.role(m.user_id, role === 'member' ? 'manager' : 'member')}>
                                {t(role === 'member' ? 'sharedWorkspace.members.makeManager' : 'sharedWorkspace.members.makeMember')}
                              </DropdownMenuItem>
                            )}
                            {canManage && <DropdownMenuSeparator />}
                            {mine ? (
                              <DropdownMenuItem disabled={dirty} className={DESTRUCTIVE_ITEM} onSelect={() => setRemoval('leave')}>
                                {t('sharedWorkspace.members.leave')}
                              </DropdownMenuItem>
                            ) : (
                              <DropdownMenuItem className={DESTRUCTIVE_ITEM} onSelect={() => draft.role(m.user_id, null)}>
                                {t('sharedWorkspace.members.remove')}
                              </DropdownMenuItem>
                            )}
                          </DropdownMenuContent>
                        </DropdownMenu>
                      )}
                    </li>
                  );
                })}
                {edits?.add.map((address) => (
                  <li key={address} className="flex min-w-0 items-center gap-3 border-t border-(--color-border-muted) py-2.5 first:border-t-0">
                    <PersonAvatar name={null} email={address} size={28} />
                    <div className="flex min-w-0 flex-1 flex-col">
                      <span className="truncate text-sm font-medium">{address}</span>
                      {duplicates.includes(address) ? (
                        <span role="alert" className="text-xs text-destructive">{t('sharedWorkspace.refusal.alreadyMember')}</span>
                      ) : (
                        <span className="text-xs text-(--color-text-tertiary)">{t('sharedWorkspace.update.pending')}</span>
                      )}
                    </div>
                    <button
                      type="button"
                      className="tap-target rounded-md p-1 hover:bg-(--color-bg-hover)"
                      disabled={locked}
                      aria-label={t('sharedWorkspace.removeSelection', { name: address })}
                      onClick={() => stage({ add: edits.add.filter((item) => item !== address) })}
                    >
                      <X size={16} />
                    </button>
                  </li>
                ))}
              </ul>
            </div>
            {view && edits && (
              <WorkspaceDrive
                draft={draft.drive}
                teamIds={teams.map((team) => team.id)}
                grants={draft.grants}
                connected={view.drive}
                canManage={canManage}
                spaces={driveSpaces}
                busy={locked}
                onChange={draft.onDrive}
              />
            )}
            {view && !everyone && (
              <ShareOutSetting
                value={edits?.sharing ?? view.sharing}
                canManage={canManage}
                disabled={locked}
                organization={org}
                onChange={(sharing) => stage({ sharing: sharing === view.sharing ? undefined : sharing })}
              />
            )}
            {view && (view.member_context.organization || (canManage && view.member_context.offered)) && (
              <SettingSwitch
                label={t('sharedWorkspace.memberContext.label')}
                description={t('sharedWorkspace.memberContext.body')}
                on={edits?.member_context ?? view.member_context.workspace}
                canManage={canManage}
                disabled={locked}
                onChange={(on) => stage({ member_context: on === view.member_context.workspace ? undefined : on })}
              />
            )}
            {view && botsShared && (
              <SettingSwitch
                label={t('sharedWorkspace.memberBots.label')}
                description={t('sharedWorkspace.memberBots.body')}
                on={edits?.member_bots ?? view.member_bots}
                canManage={canManage}
                disabled={locked}
                onChange={(on) => stage({ member_bots: on === view.member_bots ? undefined : on })}
              />
            )}
            {view && workspaceBotsOn && (
              <BotMakersSetting
                value={edits?.bot_makers ?? view.bot_makers ?? 'members'}
                canManage={canSetBots}
                disabled={locked}
                onChange={(value) => stage({ bot_makers: value === (view.bot_makers ?? 'members') ? undefined : value })}
              />
            )}
            {view && workspaceBotsOn && (
              <SettingSwitch
                label={t('sharedWorkspace.botOutsideCalls.label')}
                description={t('sharedWorkspace.botOutsideCalls.help')}
                on={edits?.bot_outside_calls ?? view.bot_outside_calls ?? false}
                canManage={canSetBots}
                disabled={locked}
                onChange={(on) => stage({ bot_outside_calls: on === (view.bot_outside_calls ?? false) ? undefined : on })}
              />
            )}
          </div>
        )}
        {warning}
        {removal && (
          <WorkspaceRemovalDialog
            action={removal}
            workspaceId={workspaceId}
            workspaceName={view?.name ?? workspaceName}
            onAddPeople={() => { setRemoval(null); setAdding(true); }}
            onClose={() => setRemoval(null)}
            onRemoved={() => { setRemoval(null); goneFromHere(); }}
          />
        )}
        {discardOpen && (
          <ConfirmDialog
            open
            title={t('sharedWorkspace.update.discardTitle')}
            message={t('sharedWorkspace.update.discardBody', { workspace: view?.name ?? workspaceName })}
            cancelLabel={t('sharedWorkspace.update.keepEditing')}
            confirmLabel={t('sharedWorkspace.update.discard')}
            onOpenChange={setDiscardOpen}
            onConfirm={onClose}
          />
        )}
      </WorkspaceDrawer>
    </Dialog>
  );
}
