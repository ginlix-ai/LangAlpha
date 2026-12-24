import { useId } from 'react';
import { Building2, Globe, Users } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { AudienceTeam, FileAudience, ShareAudience } from '@/types/api';
import { useAccount } from '@/hooks/useAccount';

interface Option {
  key: string;
  label: string;
  Icon: typeof Globe;
  checked: boolean;
  /** Shown for what it is, not chosen. */
  off?: boolean;
  onPick: () => void;
}

/**
 * Who a link opens to: anyone with it, only members of the owner's
 * organization, who sign in to open it, or for a file the members of one team
 * (`teams`). Shown only where the server offers the organization
 * (`audiences`), so a personal account never sees it.
 * A rule against public links leaves the members choice open: it is the
 * organization sharing inside itself.
 */
export function AudiencePicker({ value, publicAllowed, publicOffered = true, team = null, teams = [], disabled, onChange, onTeam }: {
  value: FileAudience;
  /** False under a rule against public links: "Anyone" is shown, not chosen. */
  publicAllowed: boolean;
  /** False where the content never opens to anyone (a shared Drive's), whatever the rules: "Anyone" is left out. */
  publicOffered?: boolean;
  /** The team the link opens to; its name null where the reader is not in it. */
  team?: { id: string; name: string | null } | null;
  /** The teams the reader may choose: their own. */
  teams?: readonly AudienceTeam[];
  disabled?: boolean;
  onChange: (audience: ShareAudience) => void;
  onTeam?: (teamId: string) => void;
}) {
  const { t } = useTranslation();
  const { orgT } = useAccount();
  const name = useId();
  const teamOption = ({ id, name: called }: { id: string; name: string | null }): Option => ({
    key: id,
    label: called ? t('org:organization.share.audienceTeam', { team: called }) : t('org:organization.share.audienceOtherTeam'),
    Icon: Users,
    checked: value === 'team' && team?.id === id,
    off: called === null,
    onPick: () => onTeam?.(id),
  });
  const options: Option[] = [
    ...(publicOffered ? [{
      key: 'public', label: t('org:organization.share.audienceAnyone'), Icon: Globe,
      checked: value === 'public', off: !publicAllowed, onPick: () => onChange('public'),
    }] : []),
    {
      key: 'organization', label: orgT('org:organization.share.audienceMembers'), Icon: Building2,
      checked: value === 'organization', onPick: () => onChange('organization'),
    },
    ...teams.map(teamOption),
    // Chosen by someone in it: shown to the rest as what the link is now.
    ...(value === 'team' && team && teams.every(({ id }) => id !== team.id) ? [teamOption({ ...team, name: null })] : []),
  ];
  const legend = t('org:organization.share.audienceLabel');
  const line = ({ Icon, label }: Option) => (
    <>
      <Icon aria-hidden="true" className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} />
      <span className="min-w-0 text-xs wrap-anywhere" style={{ color: 'var(--color-text-secondary)' }}>{label}</span>
    </>
  );
  // Nothing to choose between: said, with no control that does nothing.
  if (options.length === 1) {
    return (
      <div className="space-y-1.5">
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{legend}</p>
        <p className="flex items-center gap-2">{line(options[0])}</p>
      </div>
    );
  }
  return (
    <fieldset className="min-w-0 space-y-1.5" disabled={disabled}>
      <legend className="text-xs mb-1.5" style={{ color: 'var(--color-text-tertiary)' }}>
        {legend}
      </legend>
      {/* Someone in many teams scrolls them here rather than push the review off the dialog. */}
      <div className="max-h-40 space-y-1.5 overflow-y-auto">
        {options.map((option) => (
          <label
            key={option.key}
            className="flex items-center gap-2 cursor-pointer has-disabled:cursor-default"
            style={{ opacity: option.off && !option.checked ? 0.5 : 1 }}
          >
            <input
              type="radio"
              name={name}
              value={option.key}
              checked={option.checked}
              disabled={option.off}
              onChange={option.onPick}
            />
            {line(option)}
          </label>
        ))}
      </div>
    </fieldset>
  );
}
