import React, { useEffect, useRef } from 'react';
import { Globe, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import type { BrowserNavigation } from '../../utils/api/sandbox';
import { showAddress } from './browserAddress';
import { isBlankPage } from './browserPhase';
import type { BrowserTab } from './browserProtocol';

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
  const closing = new Set(pending.flatMap((one) => (one.action === 'close_tab' ? [one.tab] : [])));
  const switching = pending.flatMap((one) => (one.action === 'show_tab' ? [one.tab] : [])).at(-1) ?? null;
  const open = tabs.filter((tab) => !closing.has(tab.id));
  const shown = (switching !== null && open.some((tab) => tab.id === switching) ? switching : null)
    ?? open.find((tab) => tab.active)?.id
    ?? null;

  // The tab shown stays in sight however many there are.
  useEffect(() => {
    if (shown === null) return;
    const node = strip.current?.querySelector<HTMLElement>(`[data-tab="${CSS.escape(shown)}"]`);
    node?.scrollIntoView?.({ block: 'nearest', inline: 'nearest' });
  }, [shown]);

  if (tabs.length < 2) return null;
  const name = (tab: BrowserTab) =>
    tab.title || (isBlankPage(tab.url) ? '' : showAddress(tab.url)?.host) || t('filePanel:browser.newTab', 'New tab');
  const hint = held ? null : t('filePanel:browser.tabsHint', 'Switching or closing a tab takes control from the agent. Shift+Esc hands it back.');
  const closeLabel = t('filePanel:browser.closeTab', 'Close tab');
  return (
    <div ref={strip} className="browser-tab-strip" role="tablist" aria-label={t('filePanel:browser.tabsLabel', 'Browser tabs')}>
      {tabs.map((tab) => {
        const going = closing.has(tab.id);
        const active = tab.id === shown;
        // Spinning while its page loads, and while the person's switch is on its way.
        const busy = tab.loading || (tab.id === switching && !tab.active) || going;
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
              className="browser-tab-main"
              disabled={going}
              onClick={() => { if (!active) onShow(tab.id); }}
            >
              {busy
                ? <Loader size={12} className="shrink-0 text-current" />
                : <Globe className="h-3 w-3 shrink-0" aria-hidden="true" />}
              <span className="min-w-0 truncate">{name(tab)}</span>
            </button>
            {/* The last tab open closes with the browser, from the menu. */}
            {!going && open.length > 1 && (
              <button
                type="button"
                className="browser-tab-close"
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
