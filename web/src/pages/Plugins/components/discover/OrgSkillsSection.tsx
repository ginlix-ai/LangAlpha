import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Sparkles, Trash2 } from 'lucide-react';
import { ConfirmStrip, HeaderButton, KebabTrigger } from '@/components/mcp/McpPrimitives';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useInstallFromLibrary, useLibrary, useLibraryEnabled, useRemoveFromLibrary } from '@/hooks/useOrgLibrary';
import { apiErrorObject, apiErrorStatus } from '@/api/errors';
import { relativeTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import { publishedBy } from '@/lib/publishedBy';
import type { LibraryItem } from '@/types/orgLibrary';
import { CellAction, CellState, SurfaceSection } from '../surface/Surface';

const BY = { you: 'organization.library.byYou', named: 'organization.library.byName', unnamed: 'organization.library.byUnnamed' };

function OrgSkillCard({ item }: { item: LibraryItem }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const install = useInstallFromLibrary();
  const remove = useRemoveFromLibrary();
  const [confirming, setConfirming] = useState(false);
  const onRemove = () =>
    remove.mutate(item.item_id, {
      onSuccess: () => toast({ title: t('organization.library.removed', { title: item.title }) }),
      onError: () => {
        setConfirming(false);
        toast({ variant: 'destructive', title: t('organization.library.removeFailed') });
      },
    });
  const onInstall = () =>
    install.mutate(item.item_id, {
      onSuccess: () =>
        toast({
          title: item.installed
            ? t('organization.library.updatedToast', { name: item.skill_name })
            : t('organization.library.installedToast', { name: item.skill_name }),
        }),
      onError: (err) => {
        const taken = apiErrorStatus(err) === 409 && apiErrorObject(err)?.type === 'name_taken';
        toast({
          variant: 'destructive',
          title: taken
            ? t('organization.library.nameTaken', { name: item.skill_name })
            : t('organization.library.installFailed'),
        });
      },
    });
  const by = publishedBy(t, BY, { yours: item.mine, name: item.publisher_name }, relativeTime(item.published_at, locale, now));
  const current = item.installed && !item.update_available;
  return (
    <article className={cn('discover-card', confirming && 'flex-wrap')} data-testid={`org-skill-${item.item_id}`}>
      <div className="surface-cell-mark">
        <Sparkles aria-hidden="true" className="h-4 w-4" style={{ color: 'var(--color-icon-muted)' }} />
      </div>
      <div className="surface-cell-text">
        <div className="surface-cell-l1">
          <span className="surface-cell-name">{item.title}</span>
        </div>
        {item.summary && <p className="surface-cell-l2 is-two discover-card-desc">{item.summary}</p>}
        <span className="surface-cell-l2">{by}</span>
      </div>
      <div className="surface-cell-end">
        {current ? (
          <CellState state="on" label={t('organization.library.installed')} />
        ) : (
          <CellAction onClick={onInstall} disabled={install.isPending}>
            {install.isPending
              ? t('organization.library.installing')
              : item.update_available
                ? t('organization.library.update')
                : t('organization.library.install')}
          </CellAction>
        )}
        {item.mine && (
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <KebabTrigger busy={remove.isPending} aria-label={t('organization.library.actions', { title: item.title })} />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onSelect={() => setConfirming(true)} variant="destructive">
                <Trash2 className="h-3.5 w-3.5 mr-2" />
                {t('organization.library.remove')}
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        )}
      </div>
      {confirming && (
        <div className="basis-full">
          <ConfirmStrip
            message={t('organization.library.removeConfirm', { title: item.title })}
            confirmLabel={t('organization.library.remove')}
            cancelLabel={t('common.cancel')}
            pending={remove.isPending}
            onConfirm={onRemove}
            onCancel={() => setConfirming(false)}
          />
        </div>
      )}
    </article>
  );
}

/**
 * Skills the viewer's organization published, on Plugins > Skills > Discover.
 * Renders nothing when the library is off for the account, or when its list is
 * empty or failed to load: it is an extra on top of the catalog, not a page.
 */
export function OrgSkillsSection() {
  const { t } = useTranslation();
  const enabled = useLibraryEnabled();
  const { data, hasNextPage, isFetchingNextPage, isFetchNextPageError, fetchNextPage } = useLibrary(enabled);
  const items = enabled ? (data?.pages ?? []).flatMap((page) => page.items) : [];
  if (items.length === 0) return null;
  return (
    <SurfaceSection title={t('plugins:discoverPage.sectionOrganization')} count={items.length}>
      <div className="discover-grid">
        {items.map((item) => (
          <OrgSkillCard key={item.item_id} item={item} />
        ))}
      </div>
      {hasNextPage && (
        <div className="flex justify-center mt-3">
          <HeaderButton variant="secondary" onClick={() => void fetchNextPage()} disabled={isFetchingNextPage}>
            {isFetchingNextPage
              ? t('organization.library.loading')
              : isFetchNextPageError
                ? t('common.retry')
                : t('organization.library.loadMore')}
          </HeaderButton>
        </div>
      )}
    </SurfaceSection>
  );
}
