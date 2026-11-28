import React from 'react';
import { useTranslation } from 'react-i18next';
import { LogIn } from 'lucide-react';
import type { NativeView } from '../filePanel/browserNativeSurface';

/**
 * Google refuses to sign a person in to the app's own browser, so on its sign-in
 * page the person is offered their Chrome instead; while that window is open the
 * strip says the page goes on from there by itself.
 */
export function ChromeSigninStrip({ native, onOpen }: { native: NativeView; onOpen: () => void }) {
  const { t } = useTranslation();
  if (native.signin === 'none') return null;
  const noChrome = native.reason === 'no_chrome';
  let note = t('filePanel:browser.needsChrome', 'Google signs in only in Chrome.');
  if (native.signin === 'open') note = t('filePanel:browser.chromeSigningIn', "Sign in in the Chrome window. This page goes on once you're signed in.");
  else if (noChrome) note = t('filePanel:browser.noChrome', 'Google signs in only in Chrome, and this Mac has no Chrome.');
  return (
    <div className="browser-viewer-strip" role="status">
      <LogIn className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      <span className="min-w-0 truncate">{note}</span>
      {native.signin === 'needed' && !noChrome && (
        <button type="button" className="browser-viewer-strip-action tap-target" onClick={onOpen}>
          {t('filePanel:browser.openChrome', 'Open Chrome')}
        </button>
      )}
    </div>
  );
}
