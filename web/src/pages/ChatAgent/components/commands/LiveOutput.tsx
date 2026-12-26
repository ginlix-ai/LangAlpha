import React, { useLayoutEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import { CopyCodeButton } from '../Markdown';

/** How near its end the box still counts as at it, so a line half scrolled past keeps following. */
const END_SLACK_PX = 24;

/**
 * A command's output watched as it prints: a box of its own that keeps to its
 * newest line until the reader scrolls up to read. It stays when the command
 * ends, so the last lines do not jump away. Plain text, never highlighted,
 * since it is drawn afresh every read. `fill` has it take the height its
 * parent leaves; without it, it stops at what a phone's sheet leaves below the input.
 */
export function LiveOutput({ text, truncated, fill }: { text: string; truncated: boolean; fill: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const box = useRef<HTMLPreElement>(null);
  const atEnd = useRef(true);
  useLayoutEffect(() => {
    if (box.current && atEnd.current) box.current.scrollTop = box.current.scrollHeight;
  }, [text]);
  return (
    <div className={cn('flex flex-col overflow-hidden rounded-lg border border-(--color-border-muted) bg-(--color-bg-code)', fill ? 'max-h-full min-h-0' : 'max-h-[34vh]')}>
      <div className="flex shrink-0 items-center justify-between gap-3 border-b border-(--color-border-muted) px-3 py-1.5">
        <span className="truncate font-mono text-xs text-(--color-text-tertiary)">
          {truncated ? t('toolArtifact:latestOutputOnly') : 'text'}
        </span>
        <CopyCodeButton code={text} />
      </div>
      <pre
        ref={box}
        tabIndex={0}
        aria-label={t('toolArtifact:output')}
        onScroll={({ currentTarget: el }) => {
          atEnd.current = el.scrollHeight - el.scrollTop - el.clientHeight < END_SLACK_PX;
        }}
        className="m-0 min-h-0 overflow-auto p-4 font-mono text-[0.8125rem] leading-normal break-words whitespace-pre-wrap text-(--color-text-primary) outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-(--color-focus-ring)"
      >
        {text}
      </pre>
    </div>
  );
}

/** The output box with no output in it: one quiet line saying when there will be, or that there is none. */
export function OutputNote({ children }: { children?: React.ReactNode }): React.ReactElement {
  return (
    <p className="m-0 min-h-[3.25rem] rounded-lg border border-(--color-border-muted) bg-(--color-bg-code) p-4 text-[0.8125rem] leading-normal text-(--color-text-tertiary)">
      {children}
    </p>
  );
}
