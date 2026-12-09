import React, { useEffect, useRef } from 'react';
import { Globe, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import type { BrowserNavigation } from '../../utils/api/sandbox';
import { showAddress } from './browserAddress';
import { isBlankPage } from './browserPhase';
import type { BrowserTab } from './browserProtocol';
import { pendingTabs } from './browserTabs';

/**
 * The browser's tabs in a row under its toolbar, once there is more than one.
 * The panel shows one tab at a time, so a link that opens a tab leaves the one
 * before running out of sight, using the computer's memory; here each stays in
 * view. Switching or closing one takes the page from the agent, as going to an
 * address does, and shows at once, before the computer has done it.
 */
export function BrowserTabStrip({
  tabs,
  pending,
  held,
  onShow,
  onClose,
}: {
  tabs: BrowserTab[];
  /** The person's navigations on their way to the computer. */
  pending: BrowserNavigation[];
  /** The person holds the page already; otherwise a switch or close takes it. */
  held: boolean;
  onShow: (tab: string) => void;
  onClose: (tab: string) => void;
}): React.ReactElement | null {
  const { t } = useTranslation();
  const strip = useRef<HTMLDivElement>(null);
  const listed = pendingTabs(tabs, pending);
  const open = listed.filter((tab) => !tab.closing).length;
  const shown = listed.find((tab) => tab.shown)?.id ?? null;

  // The tab shown stays in sight however many there are.
  useEffect(() => {
    if (shown === null) return;
    const node = strip.current?.querySelector<HTMLElement>(`[data-tab="${CSS.escape(shown)}"]`);
    node?.scrollIntoView?.({ block: 'nearest', inline: 'nearest' });
  }, [shown]);

  if (tabs.length < 2) return null;
  // The arrows move between tabs as a tab list's do, past one closing; only
  // Enter or Space switches, since a switch takes the page from the agent.
  const moveFocus = (event: React.KeyboardEvent<HTMLDivElement>) => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
    const edge = { Home: 'first', End: 'last' }[event.key];
    if (step === undefined && edge === undefined) return;
    const all = [...(strip.current?.querySelectorAll<HTMLButtonElement>('.browser-tab-main:not(:disabled)') ?? [])];
    const at = all.indexOf(document.activeElement as HTMLButtonElement);
    if (at < 0) return;
    event.preventDefault();
    const next = edge === 'first' ? 0 : edge === 'last' ? all.length - 1 : (at + (step ?? 0) + all.length) % all.length;
    all[next]?.focus();
  };
  const name = (tab: BrowserTab) =>
    tab.title || (isBlankPage(tab.url) ? '' : showAddress(tab.url)?.host) || t('filePanel:browser.newTab', 'New tab');
  const hint = held ? null : t('filePanel:browser.tabsHint', 'Switching or closing a tab takes control from the agent. Shift+Esc hands it back.');
  const closeLabel = t('filePanel:browser.closeTab', 'Close tab');
  return (
    <div
      ref={strip}
      className="browser-tab-strip"
      role="tablist"
      aria-label={t('filePanel:browser.tabsLabel', 'Browser tabs')}
      onKeyDown={moveFocus}
    >
      {listed.map((tab) => {
        const { closing: going, shown: active } = tab;
        return (
          <div
            key={tab.id}
            data-tab={tab.id}
            className="browser-tab"
            data-active={active || undefined}
            data-closing={going || undefined}
            title={hint ? `${name(tab)}\n${hint}` : name(tab)}
          >
            <button
              type="button"
              role="tab"
              aria-selected={active}
              className="browser-tab-main tap-target"
              disabled={going}
              onClick={() => { if (!active) onShow(tab.id); }}
            >
              {tab.busy
                ? <Loader size={12} className="shrink-0 text-current" />
                : <Globe className="h-3 w-3 shrink-0" aria-hidden="true" />}
              <span className="min-w-0 truncate">{name(tab)}</span>
            </button>
            {/* The last tab open closes with the browser, from the menu. */}
            {!going && open > 1 && (
              <button
                type="button"
                className="browser-tab-close tap-target"
                title={closeLabel}
                aria-label={`${closeLabel}: ${name(tab)}`}
                onClick={() => onClose(tab.id)}
              >
                <X className="h-3 w-3" />
              </button>
            )}
          </div>
        );
      })}
    </div>
  );
}
