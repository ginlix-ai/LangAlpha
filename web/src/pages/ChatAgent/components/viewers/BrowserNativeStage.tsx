import React, { useEffect, useRef, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import type { NativeView } from '../filePanel/browserNativeSurface';
import { openTabFor } from '../filePanel/browserRefusal';
import type { BrowserViewSession } from '../filePanel/browserStream';
import { ChromeSigninStrip } from './ChromeSigninStrip';

/**
 * The stage the desktop app draws the page over natively while `shown`. It
 * draws nothing of its own and takes no input: the app's view sits above it,
 * and `children` show only where the view is not placed.
 */
export function BrowserNativeStage({
  view,
  native,
  shown,
  children,
}: {
  view: BrowserViewSession;
  native: NativeView;
  shown: boolean;
  children: React.ReactNode;
}): React.ReactElement {
  const { t } = useTranslation();
  const surface = view.native;
  const stage = useRef<HTMLDivElement>(null);
  useEffect(() => surface.subscribeNewTab(() => void openTabFor(t, view)), [surface, t, view]);
  const still = useSyncExternalStore(surface.subscribeStill, surface.getStill);
  useEffect(() => {
    const element = stage.current;
    return shown && element ? surface.place(element) : undefined;
  }, [surface, shown]);
  return (
    <>
      <ChromeSigninStrip native={native} onOpen={() => void surface.openChromeSignin()} />
      <div ref={stage} className="browser-viewer-stage" tabIndex={-1}>
        {/* A menu or dialog over the page: the app took the page out so the
            overlay can draw, and this still stands where it was. */}
        {still && <img src={still} alt="" className="browser-viewer-canvas" draggable={false} />}
        {children}
      </div>
    </>
  );
}
