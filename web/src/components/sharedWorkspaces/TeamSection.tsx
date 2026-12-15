import { useState, useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Users, X } from 'lucide-react';
import { MentionField } from './MentionField';
import { SelectionField } from './SelectionField';
import type { AccountTeam } from '@/types/api';
import type { AudienceTeam } from '@/hooks/useSharedWorkspaces';

/** A section's small label in the People dialog, in the data face the app's
 *  kickers use. */
export function SectionLabel({ children }: { children: ReactNode }) {
  return (
    <div
      className="font-['JetBrains_Mono','Menlo',monospace] text-[11px] font-medium uppercase tracking-[0.06em]"
      style={{ color: 'var(--color-text-tertiary)' }}
    >
      {children}
    </div>
  );
}

/** The people mark in the avatar column, so the team's row starts where each
 *  person's does. */
function TeamMark({ size }: { size: number }) {
  return (
    <span
      aria-hidden="true"
      className="inline-flex shrink-0 items-center justify-center rounded-full"
      style={{
        width: size,
        height: size,
        background: 'linear-gradient(var(--color-accent-soft), var(--color-accent-soft)), var(--color-bg-page)',
        color: 'var(--color-accent-light)',
      }}
    >
      <Users style={{ width: size * 0.5, height: size * 0.5 }} />
    </span>
  );
}

export function TeamPicker({ id, myTeams, selected, busy, onChange, children }: {
  id: string;
  myTeams: AccountTeam[];
  selected: string[];
  busy: boolean;
  onChange: (ids: string[]) => void;
  children?: ReactNode;
}) {
  const { t } = useTranslation();
  const [value, setValue] = useState('');
  const [open, setOpen] = useState(false);
  const available = myTeams.filter((team) => !selected.includes(team.id));
  if (!available.length || selected.length >= 32) {
    return (
      <SelectionField>
        {children ?? (
          <input id={id} disabled className="h-7 min-w-0 flex-1 bg-transparent px-1.5 text-base placeholder:text-muted-foreground sm:text-sm"
            placeholder={t(available.length ? 'sharedWorkspace.update.teamLimit' : 'sharedWorkspace.update.allTeams')} />
        )}
      </SelectionField>
    );
  }

  const query = value.trim().replace(/^@/, '').trim().toLowerCase();
  const matches = open ? available.filter((team) => team.name.toLowerCase().includes(query)) : [];
  return (
    <MentionField
      id={id}
      label={t('sharedWorkspace.team.label')}
      placeholder={t(children && selected.length ? 'sharedWorkspace.create.shortPlaceholder' : 'sharedWorkspace.team.placeholder')}
      busy={busy}
      open={open}
      setOpen={(next) => {
        setOpen(next);
        if (!next) setValue('');
      }}
      value={value}
      onChange={setValue}
      onEnter={() => setOpen(true)}
      onPick={(teamId) => onChange([...selected, teamId])}
      empty={t('sharedWorkspace.team.noMatches')}
      options={matches.map((team) => ({
        id: team.id,
        content: (
          <>
            <TeamMark size={26} />
            <span className="truncate">{team.name}</span>
          </>
        ),
      }))}
    >
      {children}
    </MentionField>
  );
}

export function TeamSection({ teams, canManage, myTeams, busy, onChange }: {
  teams: AudienceTeam[];
  canManage: boolean;
  myTeams: AccountTeam[];
  busy: boolean;
  onChange: (teamIds: string[]) => void;
}) {
  const { t } = useTranslation();
  const pickerId = useId();
  const selected = teams.map((team) => team.id);
  return (
    <div className="flex min-w-0 flex-col gap-2">
      <SectionLabel><label htmlFor={pickerId}>{t('sharedWorkspace.team.label')}</label></SectionLabel>
      {canManage && <TeamPicker id={pickerId} myTeams={myTeams} selected={selected} busy={busy} onChange={onChange} />}
      {teams.map((team) => {
        const name = team.name ?? t('sharedWorkspace.team.unnamed');
        return (
          <div key={team.id} className="flex min-w-0 items-center gap-3 py-2" data-testid="shared-team-row">
            <TeamMark size={28} />
            <div className="flex min-w-0 flex-1 flex-col">
              <span className="truncate text-sm font-medium">{name}</span>
              <span className="min-h-4 text-xs text-(--color-text-tertiary)" aria-live="polite">
                {team.failed ? t('sharedWorkspace.team.loadFailed')
                  : team.people ? t('sharedWorkspace.team.people', { count: team.people.length })
                    : !team.loading && t('sharedWorkspace.update.pending')}
              </span>
            </div>
            {canManage && (
              <button
                type="button"
                className="tap-target rounded-md p-1 hover:bg-(--color-bg-hover)"
                disabled={busy}
                aria-label={t('sharedWorkspace.removeSelection', { name })}
                onClick={() => onChange(selected.filter((id) => id !== team.id))}
              >
                <X size={16} />
              </button>
            )}
          </div>
        );
      })}
    </div>
  );
}
