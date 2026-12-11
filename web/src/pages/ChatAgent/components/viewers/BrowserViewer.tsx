import React, { useState, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { Hand } from 'lucide-react';
import { isPageUnseen, onPageUnseenChange } from '@/lib/pageVisibility';
import { isTransient, startStateOf, type BrowserPhase, type BrowserStartState } from '../filePanel/browserPhase';
import { openTabFor } from '../filePanel/browserRefusal';
import { cardOf } from './browserPhaseCards';
import type { BrowserViewSession } from '../filePanel/browserStream';
import { useBrowserViewState } from '../filePanel/useBrowserView';
import { BrowserNativeStage } from './BrowserNativeStage';
import { BrowserStartPage } from './BrowserStartPage';
import { BrowserStreamStage } from './BrowserStreamStage';
import { XvfbStrip } from './XvfbStrip';
import { isNewTabKey } from './browserInput';
import { StatusCard } from './StatusCard';
import './BrowserViewer.css';

/** The browser's page, streamed or drawn natively by the desktop app, with
 *  the start page or a notice where there is no page to show. */
export function BrowserViewer({
  view,
  computerName,
}: {
  view: BrowserViewSession;
  /** The computer the browser runs on, for the start page; null where not shown. */
  computerName: string | null;
}): React.ReactElement {
  const { t } = useTranslation();
  const { phase, control, pageUrl, visiting, native, tabs, noXvfb } = useBrowserViewState(view);
  // The note goes for the rest of this view once the person has seen it.
  const [xvfbDismissed, setXvfbDismissed] = useState(false);
  const pageHidden = useSyncExternalStore(onPageUnseenChange, isPageUnseen);

  // No page to show: a blank tab, no browser open, or no computer running,
  // which going somewhere opens. The start page stays while a visit is on its
  // way through the phases that open the browser, saying where it set out from.
  const startNow = startStateOf(phase, pageUrl);
  const [setOutFrom, setSetOutFrom] = useState<BrowserStartState | null>(startNow);
  if (startNow !== null && startNow !== setOutFrom) setSetOutFrom(startNow);
  const start = startNow ?? (visiting !== null && isTransient(phase) ? setOutFrom : null);
  const showing = (phase === 'live' || phase === 'reconnecting') && start === null;
  const over = start
    ? <BrowserStartPage view={view} state={start} computerName={computerName} />
    : <BrowserNotice view={view} phase={phase} />;
  // Cmd+T opens a tab from anywhere in the view while a browser is open. The
  // page's keys and the start page's field stop here, and catch it themselves.
  const onKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (!isNewTabKey(e) || phase !== 'live' || tabs.length === 0) return;
    e.preventDefault();
    if (!e.repeat) void openTabFor(t, view);
  };
  return (
    <div className="browser-viewer" onKeyDown={onKeyDown}>
      {control === 'held' && (
        <div className="browser-viewer-strip" role="status">
          <Hand className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
          <span className="min-w-0 truncate">
            {t('filePanel:browser.heldNote', 'You have the browser. The agent waits until you hand it back.')}
          </span>
          <span className="browser-viewer-strip-keys">{t('filePanel:browser.heldKeys', 'Shift+Esc to hand back')}</span>
        </div>
      )}
      {noXvfb && !xvfbDismissed && <XvfbStrip installer={noXvfb} onDismiss={() => setXvfbDismissed(true)} />}
      {native
        ? <BrowserNativeStage view={view} native={native} shown={showing && !pageHidden}>{over}</BrowserNativeStage>
        : <BrowserStreamStage view={view} showing={showing}>{over}</BrowserStreamStage>}
    </div>
  );
}

function BrowserNotice({ view, phase }: { view: BrowserViewSession; phase: BrowserPhase }): React.ReactElement | null {
  const { t } = useTranslation();
  const card = cardOf(phase);
  if (!card) return null;
  const { action } = card;
  return (
    <StatusCard
      icon={card.icon}
      title={t(card.titleKey)}
      body={card.bodyKey && t(card.bodyKey)}
      action={action && { label: t(action.labelKey), run: { open: () => view.open(), retry: () => view.retry(), chrome: () => view.getChrome() }[action.run] }}
    />
  );
}
