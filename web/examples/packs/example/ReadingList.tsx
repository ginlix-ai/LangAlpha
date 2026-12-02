import { useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { Trash2 } from 'lucide-react';
import {
  HeaderButton,
  ListError,
  ListSkeleton,
  MetaText,
  ServerNameLine,
  ServerRowShell,
} from '@/components/mcp/McpPrimitives';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { useScrollMemory } from '@/lib/scrollMemory';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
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

function ReadingRow({ item }: { item: ReadingItem }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const remove = useRemoveReadingItem();
  const title = item.title || item.url;
  const open = opensAsPage(item.url) ? () => window.open(item.url, '_blank', 'noopener') : undefined;
  const onRemove = () =>
    remove.mutate(item.id, {
      onError: () => toast({ variant: 'destructive', title: t('example:removeFailed') }),
    });
  return (
    <ServerRowShell
      testid={`reading-item-${item.id}`}
      onOpen={open}
      main={
        <>
          <ServerNameLine name={title} onOpen={open} />
          <MetaText title={item.url}>
            {hostOf(item.url)} · {t('example:added', { date: relativeTime(item.added_at, locale, now) })}
          </MetaText>
        </>
      }
      actions={
        <HeaderButton
          variant="secondary"
          icon={Trash2}
          onClick={onRemove}
          disabled={remove.isPending}
          aria-label={t('example:removeLabel', { title })}
        >
          {remove.isPending ? t('example:removing') : t('example:remove')}
        </HeaderButton>
      }
    />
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
            <ListError>{t('example:loadFailed')}</ListError>
          ) : isLoading || !items ? (
            <ListSkeleton rows={4} />
          ) : items.length === 0 ? (
            <EmptyState message={t('example:empty')} />
          ) : (
            <div className="flex flex-col gap-2">
              {items.map((item) => (
                <ReadingRow key={item.id} item={item} />
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

export default ReadingList;
