import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Textarea } from '@/components/ui/textarea';
import { toast } from '@/components/ui/use-toast';
import { useAccount } from '@/hooks/useAccount';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useDismissCatalogRequest, useRequestCatalogAudience } from '@/hooks/useOrgCatalog';
import { relativeTime } from '@/lib/format';
import type { CatalogItemDetail, CatalogRequest } from '@/types/orgCatalog';
import { PageButton } from '../pluginsPage/parts';
import { AudiencePicker, type AudienceChoice } from './AudiencePicker';
import { audienceLabel } from './catalogText';
import { OrgVerb } from './OrgVerb';

const NOTE_MAX = 500;

/**
 * What maintainers asked the deployers for, and the way to ask. A deployer
 * reads each open ask with Apply, which ticks what it names in the editor
 * above for them to save, and Dismiss. A maintainer who cannot set the
 * audience asks for the whole organization or for teams they are in.
 */
export function AudienceRequests({
  item,
  onApply,
  applyDisabled = false,
}: {
  item: CatalogItemDetail;
  /** A deployer's editor takes the ask in; absent, the asks are only read. */
  onApply?: (ask: CatalogRequest) => void;
  /** The editor is saving, so an ask cannot change what it holds. */
  applyDisabled?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const dismiss = useDismissCatalogRequest();
  const [asking, setAsking] = useState(false);

  return (
    <>
      {item.requests.length > 0 && (
        <ul className="org-requests">
          {item.requests.map((req) => (
            <li key={req.request_id} className="org-request">
              <p>
                {t('plugins:orgCatalog.requests.asked', {
                  who: req.requested_by_name ?? t('plugins:orgCatalog.history.someone'),
                  audience: audienceLabel(t, req, locale),
                  when: relativeTime(req.requested_at, locale, now),
                })}
              </p>
              {req.note && <p className="org-request-note">{req.note}</p>}
              {onApply && (
                <span className="org-request-verbs">
                  <OrgVerb disabled={applyDisabled} onClick={() => onApply(req)}>{t('plugins:orgCatalog.requests.apply')}</OrgVerb>
                  <OrgVerb
                    disabled={dismiss.isPending}
                    onClick={() => dismiss.mutate({ itemId: item.item_id, requestId: req.request_id })}
                  >
                    {t('plugins:orgCatalog.requests.dismiss')}
                  </OrgVerb>
                </span>
              )}
            </li>
          ))}
        </ul>
      )}
      {/* An item that reaches the whole organization has no wider audience to ask for. */}
      {item.rights.publish && !item.rights.deploy_org && !item.audience.org && (
        asking ? (
          <AskForm item={item} onDone={() => setAsking(false)} />
        ) : (
          <button type="button" className="pp-note-link org-ask-link" onClick={() => setAsking(true)}>
            {t('plugins:orgCatalog.requests.ask')}
          </button>
        )
      )}
    </>
  );
}

function AskForm({ item, onDone }: { item: CatalogItemDetail; onDone: () => void }) {
  const { t } = useTranslation();
  const { teams } = useAccount();
  const ask = useRequestCatalogAudience();
  const has = new Set(item.audience.teams.map((team) => team.id));
  const offered = teams.filter((team) => !has.has(team.id));
  const [choice, setChoice] = useState<AudienceChoice>({ org: false, teamIds: [] });
  const [note, setNote] = useState('');

  function send() {
    ask.mutate(
      { itemId: item.item_id, org: choice.org, team_ids: [...choice.teamIds], note: note.trim() },
      {
        onSuccess: () => {
          toast({ title: t('plugins:orgCatalog.requests.sent') });
          onDone();
        },
      },
    );
  }

  return (
    <div className="org-ask">
      <AudiencePicker
        value={choice}
        onChange={setChoice}
        teams={offered}
        showOrg={!item.audience.org}
        disabled={ask.isPending}
      />
      <Textarea
        className="org-note-input"
        rows={2}
        maxLength={NOTE_MAX}
        value={note}
        placeholder={t('plugins:orgCatalog.requests.notePlaceholder')}
        aria-label={t('plugins:orgCatalog.requests.noteLabel')}
        onChange={(e) => setNote(e.target.value)}
        disabled={ask.isPending}
      />
      <div className="pp-verbs-row">
        <PageButton onClick={onDone} disabled={ask.isPending}>
          {t('common.cancel')}
        </PageButton>
        <PageButton variant="primary" onClick={send} disabled={(!choice.org && choice.teamIds.length === 0) || ask.isPending}>
          {t('plugins:orgCatalog.requests.send')}
        </PageButton>
      </div>
    </div>
  );
}
