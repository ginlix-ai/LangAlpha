import { useState } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { Check } from 'lucide-react';
import { RuleNote } from '@/components/organization/RuleRow';
import { CheckboxChoice } from '@/components/ui/choice';
import { Textarea } from '@/components/ui/textarea';
import { useAccount } from '@/hooks/useAccount';
import { useLocale } from '@/hooks/useLocale';
import { useOrgCatalog, useOrgCatalogEnabled, usePublishToCatalog } from '@/hooks/useOrgCatalog';
import type { SkillInfo } from '@/pages/ChatAgent/utils/api';
import type { CatalogItemSummary, CatalogPublishResult } from '@/types/orgCatalog';
import { useSectionNav } from '../../hooks/useSectionNav';
import { MetaLine, PageButton } from '../pluginsPage/parts';
import { audienceLabel, publishRefusal, standingParts } from './catalogText';

const RULE_PUBLISH = 'org_library.publish';
const NOTE_MAX = 500;

/** What a publish did, stated plainly: live for whom, a draft, or waiting for someone to deploy it. */
function outcome(t: TFunction, result: CatalogPublishResult, draft: boolean, locale: string): string {
  const v = result.version;
  if (draft) return t('plugins:orgCatalog.publish.outcomeDraft', { v });
  const { audience } = result.item;
  if (!audience.org && audience.teams.length === 0) return t('plugins:orgCatalog.publish.outcomeWaiting', { v });
  return t('plugins:orgCatalog.publish.outcomeLive', { v, audience: audienceLabel(t, audience, locale) });
}

/** Where the skill stands in the catalog, above the form, once it is there. */
function Standing({ item }: { item: CatalogItemSummary }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { openDetail } = useSectionNav();
  return (
    <p className="pp-note org-standing">
      <MetaLine
        parts={[
          ...standingParts(t, item, locale),
          <button key="open" type="button" className="pp-note-link" onClick={() => openDetail({ kind: 'org', name: item.item_id })}>
            {t('plugins:orgCatalog.publish.open')}
          </button>,
        ]}
      />
    </p>
  );
}

/**
 * A skill of the viewer's own, published to the organization's catalog from
 * its page: a note on what changed, and whether it goes live or waits as a
 * draft for the publisher to try. A new name becomes a new item, which
 * waits for an admin to choose who gets it; a name the catalog holds takes a
 * new version, which only its maintainers and the organization's admins may
 * publish.
 */
export function PublishToOrgRow({ skill }: { skill: SkillInfo }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { setterName } = useAccount();
  const enabled = useOrgCatalogEnabled();
  const { data } = useOrgCatalog(enabled);
  const publish = usePublishToCatalog();
  const [note, setNote] = useState('');
  const [draft, setDraft] = useState(false);
  if (!enabled || !data) return null;

  const item = data.items.find((i) => i.kind === 'skill' && i.name === skill.name) ?? null;
  if (!(item ? item.may_publish : data.can_publish)) {
    return item ? (
      <>
        <Standing item={item} />
        <p className="pp-note">{t('plugins:orgCatalog.publish.maintainersOnly', { name: item.name })}</p>
      </>
    ) : (
      <RuleNote>{t('plugins:orgCatalog.publish.notAllowed', { who: setterName(RULE_PUBLISH).start })}</RuleNote>
    );
  }

  const trimmed = note.trim();
  // The last answer, worded as it renders so a language switch rewords it.
  const done = publish.data && publish.variables ? outcome(t, publish.data, publish.variables.draft, locale) : null;
  const refused = publish.error ? publishRefusal(t, publish.error, locale) : null;

  function submit() {
    publish.mutate(
      {
        skill_name: skill.name,
        workspace_id: skill.origin === 'workspace' ? (skill.workspace_id ?? null) : null,
        note: trimmed,
        draft,
        ...(item ? { expected_last_version: item.last_version } : {}),
      },
      { onSuccess: () => setNote('') },
    );
  }

  return (
    <div className="org-publish">
      {item && <Standing item={item} />}
      <Textarea
        className="org-note-input"
        rows={3}
        maxLength={NOTE_MAX}
        value={note}
        onChange={(e) => {
          setNote(e.target.value);
          if (publish.error) publish.reset();
        }}
        placeholder={item ? t('plugins:orgCatalog.publish.notePlaceholderUpdate') : t('plugins:orgCatalog.publish.notePlaceholder')}
        aria-label={t('plugins:orgCatalog.publish.noteLabel')}
        disabled={publish.isPending}
      />
      <CheckboxChoice checked={draft} onCheckedChange={setDraft} disabled={publish.isPending} className="org-choice">
        {t('plugins:orgCatalog.publish.asDraft')}
      </CheckboxChoice>
      <PageButton onClick={submit} disabled={!trimmed || publish.isPending}>
        {publish.isPending
          ? t('plugins:orgCatalog.publish.publishing')
          : item
            ? t('plugins:orgCatalog.publish.publishVersion', { v: item.last_version + 1 })
            : t('plugins:orgCatalog.publish.publish')}
      </PageButton>
      {refused && (
        <p className="pp-note org-refusal" role="alert">
          {refused}
        </p>
      )}
      {done && (
        <p className="pp-note org-outcome" role="status">
          <Check aria-hidden className="h-3.5 w-3.5" />
          <span>{done}</span>
        </p>
      )}
      {!item && !done && <p className="pp-note">{t('plugins:orgCatalog.publish.newItemNote')}</p>}
    </div>
  );
}
