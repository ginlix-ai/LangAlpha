/**
 * `/desktop/menubar`: the page the desktop shell keeps loaded in its hidden
 * menu bar window for as long as the app runs. Shown, it is the panel under
 * the icon; hidden, it is the app's background presence, holding the user
 * feed that notifications and the dock badge come from.
 *
 * None of the app shell: no sidebar, no setup gate, no onboarding, and no
 * sign-in of its own. A window this small cannot host a sign-in, and sending
 * it to the portal's page would take over the panel, so signed out it says so
 * and hands the sign-in to the main window.
 */
import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useAuth } from '@/contexts/AuthContext';
import { desktop, hideMenubar, openInMain, setTrayItems } from '@/lib/desktop';
import { DesktopNotifier } from '@/lib/desktopNotifications/DesktopNotifier';
import { ThreadLifecycleFeed } from '@/lib/threadLifecycle/ThreadLifecycleFeed';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useDesktopPacks } from '@/hooks/useDesktopPacks';
import { useFeatures } from '@/hooks/useFeatures';
import { menubarPartsFor } from './menubarParts';
import { MenubarPanel } from './MenubarPanel';
import './MenubarPage.css';

function SignedIn() {
  // None of the app shell reads the flags here, and they say which packs the
  // server runs: without them the panel would draw sections of a pack the
  // server lacks and ask it for their data.
  useFeatures();
  useDesktopPacks();
  const { trays } = menubarPartsFor(useServerPacks());
  // Cleared here too: when another account takes over, this page loads again and no signed-out page shows.
  useEffect(() => () => setTrayItems([], { refreshMs: 300_000 }), []);
  // The trays last, so they start after the panel as they always have.
  return (
    <>
      <ThreadLifecycleFeed />
      <DesktopNotifier />
      <MenubarPanel />
      {trays.map(({ pack, Tray }) => (
        <Tray key={pack} />
      ))}
    </>
  );
}

function SignedOut() {
  const { t } = useTranslation();
  // Lines left from the account that signed out would speak for it.
  useEffect(() => {
    setTrayItems([], { refreshMs: 300_000 });
  }, []);
  return (
    <div className="mb-signed-out">
      <h1 className="mb-signed-out-title title-font">{t('settings:menubar.signedOut.title')}</h1>
      <p className="mb-signed-out-body">{t('settings:menubar.signedOut.body')}</p>
      <button type="button" className="mb-open" onClick={() => openInMain('/')}>
        {t('settings:menubar.signedOut.action')}
      </button>
    </div>
  );
}

export default function MenubarPage() {
  const { isLoggedIn, userId } = useAuth();

  // The shell closes its panel on Escape itself; this covers a shell that does not.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && !event.defaultPrevented) hideMenubar();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  // Keyed on the account: a sign-out and the next account's sign-in can reach
  // React together, and the last one's feed and tray lines would stay.
  return (
    <div className="mb-root" data-look={desktop?.platform === 'darwin' ? 'mac' : undefined}>
      {isLoggedIn ? <SignedIn key={userId ?? ''} /> : <SignedOut />}
    </div>
  );
}
