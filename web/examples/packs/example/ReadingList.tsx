import { useId, useRef, useState, type FormEvent } from 'react';
import { useTranslation } from 'react-i18next';
import { Plus, Trash2 } from 'lucide-react';
import { formatApiErrorDetail } from '@/api/errors';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { SkeletonBar } from '@/components/ui/skeleton';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { isImeComposing } from '@/lib/ime';
import { useScrollMemory } from '@/lib/scrollMemory';
import type { ReadingItem } from './api';
import { useAddReadingItem, useReadingList, useRemoveReadingItem } from './useReadingList';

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

/**
 * Adds a page by its address. A refusal reads through base's formatter, so a
 * full list shows in the words the pack's `refusals` slot gives its code, and
 * a refusal with a plain detail shows the server's sentence.
 */
function AddPage() {
  const { t } = useTranslation();
  const fieldId = useId();
  const [url, setUrl] = useState('');
  const add = useAddReadingItem();
  const address = url.trim();
  const onSubmit = (event: FormEvent) => {
    event.preventDefault();
    if (!address || add.isPending) return;
    add.mutate({ url: address }, { onSuccess: () => setUrl('') });
  };
  return (
    <form onSubmit={onSubmit} className="mb-4 flex flex-col gap-1.5">
      <label htmlFor={fieldId} className="sr-only">
        {t('example:addLabel')}
      </label>
      <div className="flex items-center gap-2">
        <Input
          id={fieldId}
          value={url}
          onChange={(event) => {
            setUrl(event.target.value);
            if (add.isError) add.reset();
          }}
          // The Enter that commits an input method's text is not a submit.
          onKeyDown={(event) => {
            if (event.key === 'Enter' && isImeComposing(event)) event.preventDefault();
          }}
          placeholder={t('example:addPlaceholder')}
          inputMode="url"
          autoComplete="off"
          spellCheck={false}
          className="h-8"
        />
        <Button type="submit" variant="outline" size="sm" className="shrink-0 gap-1.5" disabled={!address || add.isPending}>
          <Plus aria-hidden="true" className="h-3.5 w-3.5" />
          {add.isPending ? t('example:adding') : t('example:add')}
        </Button>
      </div>
      {add.error ? (
        <p role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>
          {formatApiErrorDetail(add.error, t)}
        </p>
      ) : null}
    </form>
  );
}

/** The form and the list, for each place the app shows them. */
export function ReadingPages() {
  const { t } = useTranslation();
  const { data: items, error, isLoading } = useReadingList();
  return (
    <>
      <AddPage />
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
    </>
  );
}

/** /example: the pages kept for the user to read, which they can add to and remove. */
function ReadingList() {
  const { t } = useTranslation();
  const pageRef = useRef<HTMLDivElement>(null);
  useScrollMemory(pageRef, 'page:example');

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
          <ReadingPages />
        </div>
      </div>
    </div>
  );
}

export default ReadingList;
