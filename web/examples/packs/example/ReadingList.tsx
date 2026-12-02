import { useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { Trash2 } from 'lucide-react';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { Button } from '@/components/ui/button';
import { SkeletonBar } from '@/components/ui/skeleton';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { useScrollMemory } from '@/lib/scrollMemory';
import type { ReadingItem } from './api';
import { useReadingList, useRemoveReadingItem } from './useReadingList';

/** The address's host, or the address itself when it does not parse. */
function hostOf(url: string): string {
  try {
    return new URL(url).hostname || url;
  } catch {
    return url;
  }
}

/** Only a web page opens: the address is whatever the agent was given. */
const opensAsPage = (url: string) => /^https?:\/\//i.test(url);

// The page is built from the app's shared primitives alone, so a pack copied
// from this one depends on nothing another page owns.

function ReadingRow({ item }: { item: ReadingItem }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const remove = useRemoveReadingItem();
  const title = item.title || item.url;
  const onRemove = () =>
    remove.mutate(item.id, {
      onError: () => toast({ variant: 'destructive', title: t('example:removeFailed') }),
    });
  return (
    <li
      data-testid={`reading-item-${item.id}`}
      className="flex items-start justify-between gap-3 rounded-lg px-3 py-2.5 bg-(--color-bg-card)"
    >
      <div className="flex min-w-0 flex-1 flex-col gap-1">
        {opensAsPage(item.url) ? (
          <a
            href={item.url}
            target="_blank"
            rel="noopener noreferrer"
            className="truncate text-sm font-medium underline-offset-2 hover:underline"
            style={{ color: 'var(--color-text-primary)' }}
          >
            {title}
          </a>
        ) : (
          <span className="truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
            {title}
          </span>
        )}
        <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }} title={item.url}>
          {hostOf(item.url)} · {t('example:added', { date: relativeTime(item.added_at, locale, now) })}
        </span>
      </div>
      <Button
        variant="outline"
        size="sm"
        className="shrink-0 gap-1.5"
        onClick={onRemove}
        disabled={remove.isPending}
        aria-label={t('example:removeLabel', { title })}
      >
        <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
        {remove.isPending ? t('example:removing') : t('example:remove')}
      </Button>
    </li>
  );
}

/** /example: the pages the agent kept for the user, which they can remove. */
function ReadingList() {
  const { t } = useTranslation();
  const pageRef = useRef<HTMLDivElement>(null);
  useScrollMemory(pageRef, 'page:example');
  const { data: items, error, isLoading } = useReadingList();

  return (
    <div className="h-full flex flex-col bg-(--color-bg-page)">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div ref={pageRef} className="flex-1 min-h-0 overflow-y-auto pt-(--page-top) px-[clamp(16px,3vw,32px)] pb-12">
        <div className="max-w-[760px] mx-auto">
          <div className="mb-6">
            <div className="flex items-center gap-3 mb-1">
              <SidebarReveal />
              <h1 className="text-xl leading-7 font-semibold" style={{ color: 'var(--color-text-primary)' }}>
                {t('example:title')}
              </h1>
            </div>
            <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('example:description')}
            </p>
          </div>
          {error && !items ? (
            <p role="alert" className="text-sm" style={{ color: 'var(--color-loss)' }}>
              {t('example:loadFailed')}
            </p>
          ) : isLoading || !items ? (
            <div className="flex flex-col gap-2">
              {[0, 1, 2, 3].map((row) => (
                <SkeletonBar key={row} className="block h-14 w-full rounded-lg" />
              ))}
            </div>
          ) : items.length === 0 ? (
            <p
              className="rounded-lg border px-6 py-10 text-center text-sm"
              style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
            >
              {t('example:empty')}
            </p>
          ) : (
            <ul className="flex flex-col gap-2">
              {items.map((item) => (
                <ReadingRow key={item.id} item={item} />
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
}

export default ReadingList;
