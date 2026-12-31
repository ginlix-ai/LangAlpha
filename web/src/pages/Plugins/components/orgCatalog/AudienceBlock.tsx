import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { apiErrorObject } from '@/api/errors';
import { useLocale } from '@/hooks/useLocale';
import { useSetCatalogAudience } from '@/hooks/useOrgCatalog';
import type { CatalogItemDetail } from '@/types/orgCatalog';
import { PageButton } from '../pluginsPage/parts';
import { AudiencePicker, type AudienceChoice } from './AudiencePicker';
import { AudienceRequests } from './AudienceRequests';
import { audienceLabel } from './catalogText';

/**
 * Who an item reaches, on its page. A deployer edits it: an organization
 * admin may choose the whole organization and any team they can name, and
 * take off any team the audience holds; a team admin only the teams they run,
 * leaving the rest as they are. What maintainers asked for comes above the
 * choice it fills in, and the save stands there from the start, so neither
 * ticking a team nor taking an ask moves what was pressed. A maintainer who
 * cannot deploy asks for more here.
 */
export function AudienceBlock({ item }: { item: CatalogItemDetail }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { rights, audience } = item;
  const save = useSetCatalogAudience();
  // The deployer's edit, until saved or dropped; null shows the saved audience.
  // `from` is the audience it started from, kept while the edit lasts so a
  // read that lands under it cannot hide another deployer's save from the server.
  const [draft, setDraft] = useState<{ choice: AudienceChoice; from: { org: boolean; team_ids: string[] } } | null>(
    null,
  );

  if (!rights.deploy_org && rights.deploy_teams.length === 0) {
    return (
      <>
        <p className="org-audience-now">{audienceLabel(t, audience, locale)}</p>
        <AudienceRequests item={item} />
      </>
    );
  }

  const saved = { org: audience.org, team_ids: audience.teams.map((team) => team.id) };
  const shown = draft?.choice ?? { org: saved.org, teamIds: saved.team_ids };
  const edit = (choice: AudienceChoice) => setDraft({ choice, from: draft?.from ?? saved });
  const may = new Set(rights.deploy_teams.map((team) => team.id));
  const held = new Set(audience.teams.map((team) => team.id));
  // The teams they deploy to, then those the audience holds that they do not
  // (shown, and held, for a team admin of another team).
  const choices = [...rights.deploy_teams, ...audience.teams.filter((team) => !may.has(team.id))];

  function apply() {
    if (!draft) return;
    save.mutate(
      { itemId: item.item_id, org: draft.choice.org, team_ids: [...draft.choice.teamIds], expected: draft.from },
      {
        onSuccess: () => setDraft(null),
        // Someone else saved first: drop the edit so the audience read again
        // shows, for them to review and choose from.
        onError: (err) => {
          if (apiErrorObject(err)?.type === 'audience_changed') setDraft(null);
        },
      },
    );
  }

  return (
    <>
      <AudienceRequests
        item={item}
        applyDisabled={save.isPending}
        // An ask ticks what it names, of what this deployer may set, for them to save.
        onApply={(ask) =>
          edit({
            org: shown.org || (ask.org && rights.deploy_org),
            teamIds: [...new Set([...shown.teamIds, ...ask.teams.map((team) => team.id).filter((id) => may.has(id))])],
          })
        }
      />
      <AudiencePicker
        value={shown}
        onChange={edit}
        teams={choices}
        canSetOrg={rights.deploy_org}
        canSetTeam={(id) => may.has(id) || (rights.deploy_org && held.has(id))}
        disabled={save.isPending}
      />
      {!rights.deploy_org && <p className="pp-note">{t('plugins:orgCatalog.audience.teamAdminNote')}</p>}
      {rights.deploy_org && choices.length === 0 && (
        <p className="pp-note">{t('plugins:orgCatalog.audience.noTeamsNote')}</p>
      )}
      {!audience.org && audience.teams.length === 0 && (
        <p className="pp-note">{t('plugins:orgCatalog.audience.emptyNote')}</p>
      )}
      <div className="org-audience-verbs">
        <PageButton variant={draft ? 'primary' : 'outline'} onClick={apply} disabled={!draft || save.isPending}>
          {save.isPending ? t('plugins:orgCatalog.audience.saving') : t('plugins:orgCatalog.audience.save')}
        </PageButton>
        {draft && (
          <PageButton onClick={() => setDraft(null)} disabled={save.isPending}>
            {t('common.cancel')}
          </PageButton>
        )}
      </div>
    </>
  );
}
