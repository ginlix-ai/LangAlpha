import React from 'react';
import { Check, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { showAddress } from './browserAddress';
import { isBlankPage } from './browserPhase';
import type { BrowserTab } from './browserProtocol';

/**
 * The browser's tabs, which the panel shows one at a time: a link that opens a
 * tab leaves the one before running out of sight, and each one open takes the
 * computer's CPU. Shown once there is more than one. Switching and closing are
 * the person's only while they hold the page, as back and forward are.
 */
export function BrowserTabsMenu({
  tabs,
  steering,
  onShow,
  onClose,
}: {
  tabs: BrowserTab[];
  /** The person holds the page, so the tabs are theirs to switch and close. */
  steering: boolean;
  onShow: (tab: string) => void;
  onClose: (tab: string) => void;
}): React.ReactElement | null {
  const { t } = useTranslation();
  if (tabs.length < 2) return null;
  const title = t('filePanel:browser.tabs', { count: tabs.length, defaultValue: '{{count}} tabs' });
  const shown = tabs.find((tab) => tab.active) ?? null;
  const name = (tab: BrowserTab) =>
    tab.title || (isBlankPage(tab.url) ? '' : showAddress(tab.url)?.host) || t('filePanel:browser.newTab', 'New tab');
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button type="button" className="file-panel-icon-btn shrink-0" title={title} aria-label={title}>
          {/* A count in a box, as a phone's browser shows its tabs. */}
          <span className="browser-tabs-count" aria-hidden="true">{tabs.length > 99 ? '99+' : tabs.length}</span>
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-72">
        {tabs.map((tab) => (
          <DropdownMenuItem
            key={tab.id}
            disabled={!steering}
            onSelect={() => { if (!tab.active) onShow(tab.id); }}
            className="group"
          >
            <Check className="h-3.5 w-3.5 shrink-0" style={{ opacity: tab.active ? 1 : 0 }} aria-hidden="true" />
            <span className="min-w-0 flex-1 truncate">{name(tab)}</span>
            {steering && (
              <button
                type="button"
                // Mouse only: the keyboard closes the tab shown, from the item below.
                tabIndex={-1}
                className="file-panel-icon-btn -my-1 shrink-0 opacity-0 group-hover:opacity-100 group-focus:opacity-100"
                title={t('filePanel:browser.closeTab', 'Close tab')}
                aria-label={t('filePanel:browser.closeTab', 'Close tab')}
                onPointerDown={(e) => e.stopPropagation()}
                onClick={(e) => {
                  e.preventDefault();
                  e.stopPropagation();
                  onClose(tab.id);
                }}
              >
                <X className="h-3.5 w-3.5" />
              </button>
            )}
          </DropdownMenuItem>
        ))}
        <DropdownMenuSeparator />
        {steering ? (
          <DropdownMenuItem disabled={!shown} onSelect={() => { if (shown) onClose(shown.id); }}>
            <X className="h-4 w-4" />
            {t('filePanel:browser.closeShownTab', 'Close this tab')}
          </DropdownMenuItem>
        ) : (
          <p className="px-2.5 py-1.5 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('filePanel:browser.tabsHint', 'Take control to switch or close tabs.')}
          </p>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
