import { useTranslation } from 'react-i18next';
import { CheckboxChoice } from '@/components/ui/choice';
import type { CatalogTeam } from '@/types/orgCatalog';

/** An audience being chosen: the whole organization, and or some teams. */
export interface AudienceChoice {
  org: boolean;
  teamIds: readonly string[];
}

/**
 * "Whole organization" and a box per team: a deployer setting who an item
 * reaches, or a maintainer asking for more. What the viewer may not change is
 * shown and held.
 */
export function AudiencePicker({
  value,
  onChange,
  teams,
  showOrg = true,
  canSetOrg = true,
  canSetTeam = () => true,
  disabled = false,
}: {
  value: AudienceChoice;
  onChange: (next: AudienceChoice) => void;
  teams: readonly CatalogTeam[];
  showOrg?: boolean;
  canSetOrg?: boolean;
  canSetTeam?: (teamId: string) => boolean;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  function setTeam(id: string, on: boolean) {
    const rest = value.teamIds.filter((teamId) => teamId !== id);
    onChange({ ...value, teamIds: on ? [...rest, id] : rest });
  }
  return (
    <div className="org-audience" role="group" aria-label={t('plugins:orgCatalog.audience.title')}>
      {showOrg && (
        <CheckboxChoice
          checked={value.org}
          disabled={disabled || !canSetOrg}
          onCheckedChange={(org) => onChange({ ...value, org })}
          className="org-choice"
        >
          {t('plugins:orgCatalog.audience.org')}
        </CheckboxChoice>
      )}
      {teams.map((team) => (
        <CheckboxChoice
          key={team.id}
          checked={value.teamIds.includes(team.id)}
          disabled={disabled || !canSetTeam(team.id)}
          onCheckedChange={(on) => setTeam(team.id, on)}
          className="org-choice"
        >
          {team.name || t('plugins:orgCatalog.audience.unnamedTeam')}
        </CheckboxChoice>
      ))}
    </div>
  );
}
