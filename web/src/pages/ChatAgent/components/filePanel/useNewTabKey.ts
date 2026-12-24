import type React from 'react';
import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { isImeComposing } from '@/lib/ime';
import { isNewTabKey } from '../viewers/browserInput';
import { openTabFor } from './browserRefusal';
import type { BrowserViewSession } from './browserStream';

export interface NewTabKey {
  /** Open a blank tab, as the key does, for a button. */
  open: () => void;
  onKeyDownCapture: (e: React.KeyboardEvent) => void;
  onKeyUpCapture: (e: React.KeyboardEvent) => void;
}

/**
 * Cmd+T (Ctrl+T off a Mac) opening a blank tab in *view*'s browser from the
 * element given the handlers, as a browser's does. They take the key on its
 * way down, before the page's keys or a field, which stop every key, see it,
 * so the page never gets it, nor its release. With `native`, the key from
 * the desktop app's native page, which takes the keys itself, opens one too:
 * mounted once, where that page is. A tab already on its way opens no second
 * (`openTab`), so a key pressed twice opens one.
 */
export function useNewTabKey(view: BrowserViewSession, { native = false }: { native?: boolean } = {}): NewTabKey {
  const { t } = useTranslation();
  useEffect(
    () => (native ? view.native.subscribeNewTab(() => void openTabFor(t, view)) : undefined),
    [native, t, view],
  );
  const open = () => void openTabFor(t, view);
  const taken = (e: React.KeyboardEvent) => {
    // Keys belong to an input method while it composes.
    if (isImeComposing(e) || !isNewTabKey(e)) return false;
    e.preventDefault();
    e.stopPropagation();
    return true;
  };
  return {
    open,
    onKeyDownCapture: (e) => { if (taken(e) && !e.repeat) open(); },
    onKeyUpCapture: (e) => { taken(e); },
  };
}
