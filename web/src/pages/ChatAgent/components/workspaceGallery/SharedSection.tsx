import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Users } from 'lucide-react';
import { AvatarStack } from '@/components/organization/PersonAvatar';
import { RuleRow } from '@/components/organization/RuleRow';
import { ContextMenu, ContextMenuContent, ContextMenuTrigger } from '@/components/ui/context-menu';
import { MembersDialog } from '@/components/sharedWorkspaces/MembersDialog';
import { WorkspaceRemovalDialog, type RemovalAction } from '@/components/sharedWorkspaces/WorkspaceRemovalDialog';
import { SharedWorkspaceMenuItems } from '../sharedNavRows';
import { CardMenu } from './CardMenu';
import { SharedStart } from './GalleryEmptyState';
import { useAccount } from '@/hooks/useAccount';
import { useLocale } from '@/hooks/useLocale';
import { relativeTime } from '@/lib/format';
import { SHARED_WORKSPACES_CREATE, ruleRefusalCopy } from '@/lib/ruleRefusal';
import type { SharedWorkspaceEntry, SharedWorkspaceList } from '@/types/sharedWorkspaces';
import { managesIt } from '@/lib/sharedTeams';
import { Kicker } from './Kicker';
import { GALLERY_GRID } from './layout';
import { CARD_BODY, CARD_SURFACE } from './cardSurface';

/** The rule that keeps "New shared workspace" away, worded as a refusal of
 *  it would be, where the button would be. */
function CreateRuleRow({ organizationName }: { organizationName: string | null }) {
  const { t } = useTranslation();
  const refusal = { rule: SHARED_WORKSPACES_CREATE, setBy: 'organization', message: '' } as const;
  const copy = ruleRefusalCopy(t, refusal, organizationName, (model) => model);
  return <RuleRow title={copy.title} body={copy.body} className="mt-3" />;
}

function SharedCardPeople({ entry, organization }: { entry: SharedWorkspaceEntry; organization: string }) {
  const { t } = useTranslation();
  const { avatars: people = [], teams = [] } = entry.shared;
  const count = entry.shared.member_count ?? undefined;
  const label = entry.shared.everyone
    ? t('sharedWorkspace.everyone', { organization })
    : teams.length
      ? t('workspaces:sharedWorkspace.teamAndPeople', { team: teams.map((team) => team.name ?? t('sharedWorkspace.team.unnamed')).join(', '), count })
      : t('workspaces:sharedWorkspace.peopleCount', { count });
  return (
    <div className="mt-auto flex min-w-0 items-center gap-2 pt-2.5 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
      {people.length > 0 ? <AvatarStack people={people} total={count} size={18} /> : <Users aria-hidden="true" className="h-3.5 w-3.5" />}
      <span className="min-w-0 truncate">{count !== undefined || entry.shared.everyone ? label : ' '}</span>
      {managesIt(entry) && (
        <span className="ml-auto shrink-0">{t('sharedWorkspace.role.manager')}</span>
      )}
    </div>
  );
}

type CardAction = 'people' | 'addPeople' | RemovalAction;
type Target = { action: CardAction; workspace: SharedWorkspaceEntry['workspace'] };

function CardDialog({ target: { workspace, action }, onAddPeople, onClose }: { target: Target; onAddPeople: () => void; onClose: () => void }) {
  const props = { workspaceId: workspace.workspace_id, workspaceName: workspace.name, onClose };
  if (action === 'people' || action === 'addPeople') return <MembersDialog open focusPeople={action === 'addPeople'} {...props} />;
  return <WorkspaceRemovalDialog {...props} action={action} onAddPeople={onAddPeople} onRemoved={onClose} />;
}

function SharedWorkspaceCard({ entry, now, organization, onSelect, onAction }: {
  onAction: (action: CardAction) => void;
  entry: SharedWorkspaceEntry;
  now: number;
  organization: string;
  onSelect: (wsId: string, name?: string, status?: string) => void;
}) {
  const { t } = useTranslation();
  const [contextOpen, setContextOpen] = useState(false);
  const locale = useLocale();
  const ws = entry.workspace;
  const when = relativeTime(ws.last_activity_at ?? ws.updated_at, locale, now);
  const open = () => { if (!contextOpen) onSelect(ws.workspace_id, ws.name, ws.status); };
  const items = (menu: 'context' | 'dropdown') => (
    <SharedWorkspaceMenuItems
      workspaceId={ws.workspace_id}
      menu={menu}
      canManage={entry.shared.can_manage}
      onOpenPeople={() => onAction('people')}
      onLeave={entry.shared.listed !== false ? () => onAction('leave') : undefined}
      onDelete={entry.shared.can_manage ? () => onAction('delete') : undefined}
    />
  );
  return (
    <ContextMenu onOpenChange={setContextOpen}>
      <ContextMenuTrigger asChild>
        <div className="group relative h-full rounded-xl hover-lift" data-testid="shared-workspace-card">
          <div
            role="button"
            tabIndex={0}
            aria-label={ws.name}
            onClick={open}
            onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(); } }}
            className={`${CARD_BODY} cursor-pointer press`}
            style={CARD_SURFACE}
          >
            <div className="pf-card-head flex items-start gap-2 min-w-0 pointer-coarse:pr-9 max-md:pr-9">
              <div data-bracket="title" className="pf-card-title font-medium flex-1 min-w-0 line-clamp-1 break-words" style={{ color: 'var(--color-text-primary)' }} title={ws.name}>
                <span className="pf-card-name">{ws.name}</span>
              </div>
              {when && (
                <span className="pf-card-meta shrink-0 pt-0.5 text-xs whitespace-nowrap transition-opacity duration-quick md:pointer-fine:group-hover:opacity-0 md:pointer-fine:group-focus-within:opacity-0" style={{ color: 'var(--color-text-tertiary)' }}>{when}</span>
              )}
            </div>
            <div className="pf-card-body text-sm line-clamp-2 min-h-[2lh]" style={{ color: 'var(--color-text-tertiary)' }}>
              {ws.description}
            </div>
            <SharedCardPeople entry={entry} organization={organization} />
          </div>
          <CardMenu label={t('sharedWorkspace.members.optionsFor', { name: ws.name })}>
            {items('dropdown')}
          </CardMenu>
        </div>
      </ContextMenuTrigger>
      <ContextMenuContent>{items('context')}</ContextMenuContent>
    </ContextMenu>
  );
}

/**
 * The organization's workspaces the caller is in, below their own: a section
 * of its own, labeled with the organization, so a personal workspace never
 * reads as shared or the other way round. Absent unless shared workspaces
 * are on for the account.
 */
export function SharedSection({ data, now, query, onWorkspaceSelect, onNewSharedWorkspace }: {
  data: SharedWorkspaceList;
  onNewSharedWorkspace?: () => void;
  now: number;
  /** The gallery's search, which narrows these cards too. */
  query: string;
  onWorkspaceSelect: (wsId: string, name?: string, status?: string) => void;
}) {
  const { t } = useTranslation();
  const { organizationName, organizationLabel: organization } = useAccount();
  // Keep the editor mounted if an optimistic rename stops matching the search.
  const [target, setTarget] = useState<Target | null>(null);
  const dialog = target && (
    <CardDialog
      target={target}
      onClose={() => setTarget(null)}
      onAddPeople={() => setTarget({ ...target, action: 'addPeople' })}
    />
  );

  const q = query.trim().toLowerCase();
  const entries = data.workspaces.filter((e) => !q || e.workspace.name.toLowerCase().includes(q));
  const showSection = entries.length > 0 || (!q && data.can_create);
  return (
    <>
      {showSection && (
        <section className="mt-6 md:mt-7" aria-label={t('sharedWorkspace.sectionLabel', { organization })} data-testid="shared-workspaces-section">
          <Kicker className="mb-2.5 min-w-0 truncate">
            {t('sharedWorkspace.kicker', { organization })}{entries.length > 0 ? ` · ${entries.length}` : ''}
          </Kicker>
          {entries.length > 0 ? (
            <>
              <div className={GALLERY_GRID}>
                {entries.map((entry) => (
                  <SharedWorkspaceCard
                    key={entry.workspace.workspace_id}
                    entry={entry}
                    now={now}
                    organization={organization}
                    onSelect={onWorkspaceSelect}
                    onAction={(action) => setTarget({ action, workspace: entry.workspace })}
                  />
                ))}
              </div>
              {/* Where "New shared workspace" would be, the rule that keeps it
                  away, as any rule-refused action says. */}
              {!data.can_create && <CreateRuleRow organizationName={organizationName} />}
            </>
          ) : onNewSharedWorkspace && (
            <SharedStart onCreate={onNewSharedWorkspace} />
          )}
        </section>
      )}
      {dialog}
    </>
  );
}
