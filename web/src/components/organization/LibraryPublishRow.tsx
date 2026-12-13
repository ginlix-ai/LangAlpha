import { LibraryBig } from 'lucide-react';
import { Link } from 'react-router';
import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { useAccount } from '@/hooks/useAccount';
import { useLibraryEnabled, usePublished, usePublishToLibrary, useRemoveFromLibrary } from '@/hooks/useOrgLibrary';
import { RuleNote } from './RuleRow';

const RULE_LIBRARY_PUBLISH = 'org_library.publish';
/** Where members find the organization's skills: "From your organization" in the skills' Discover. */
const SKILLS_DISCOVER = '/plugins?tab=skills&view=discover';

/**
 * A skill's place in the organization library, on its page: publish it, or
 * see that it is there and take it out. Shown only where the library is on
 * for the account. (Threads and files go to a knowledge base instead.)
 */
export function LibraryPublishRow({ skillName, hint }: { skillName: string; hint: string }) {
  const { t } = useTranslation();
  const { orgT, setterName } = useAccount();
  const enabled = useLibraryEnabled();
  const { data } = usePublished(skillName, enabled);
  const publish = usePublishToLibrary();
  const remove = useRemoveFromLibrary();
  if (!enabled || !data) return null;

  const item = data.item;
  const busy = publish.isPending || remove.isPending;
  const failed = (key: string) => () => toast({ variant: 'destructive', title: t(key) });

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1">
        {item && (
          <span className="flex items-start gap-2 min-w-0 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            <LibraryBig aria-hidden="true" className="h-3.5 w-3.5 shrink-0 mt-px" style={{ color: 'var(--color-icon-muted)' }} />
            <span className="min-w-0 wrap-break-word">{orgT('organization.library.inLibrary')}</span>
          </span>
        )}
        {item ? (
          <span className="flex items-center gap-2 shrink-0">
            <Link to={SKILLS_DISCOVER} className="text-xs hover:underline" style={{ color: 'var(--color-text-secondary)' }}>
              {t('organization.library.view')}
            </Link>
            <button
              type="button"
              disabled={busy}
              onClick={() => remove.mutate(item.item_id, { onError: failed('organization.library.removeFailed') })}
              className="text-xs px-1.5 py-0.5 rounded-md disabled:opacity-50 hover:underline"
              style={{ color: 'var(--color-text-secondary)' }}
            >
              {t('organization.library.removeShort')}
            </button>
          </span>
        ) : data.can_publish ? (
          <button
            type="button"
            disabled={busy}
            onClick={() => publish.mutate({ skillName }, { onError: failed('organization.library.publishFailed') })}
            className="text-xs px-2 py-1 rounded-md shrink-0 transition-colors hover:bg-foreground/10 disabled:opacity-50"
            style={{ color: 'var(--color-text-primary)', border: '1px solid var(--color-border-muted)' }}
          >
            {publish.isPending ? t('organization.library.publishing') : t('organization.library.publish')}
          </button>
        ) : null}
      </div>
      {!item && data.can_publish && (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{hint}</p>
      )}
      {!item && !data.can_publish && (
        <RuleNote>
          {t('organization.library.publishNotAllowed', { who: setterName(RULE_LIBRARY_PUBLISH).start })}
        </RuleNote>
      )}
    </div>
  );
}
