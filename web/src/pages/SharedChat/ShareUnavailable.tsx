import { BRAND_NAME } from '@/config/brand';
import React from 'react';
import { Link, useLocation, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { useAuth } from '../../contexts/AuthContext';
import { useTheme } from '../../contexts/ThemeContext';
import { APP_ENTRY_PATH, isPlatformMode } from '@/config/hostMode';
import { logoOnDark, logoOnLight } from '@/config/brandAssets';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { cn } from '@/lib/utils';
import { useShareInApp } from './shareInApp';

interface ShareUnavailableProps {
  /** `unavailable` is the uniform 404; `membersOnly` a signed-out visitor of a
   *  link that opens to members of an organization; `failed` is any other
   *  error, with a retry. */
  variant?: 'unavailable' | 'membersOnly' | 'failed';
  onRetry?: () => void;
}

/**
 * The branded end of a link that did not resolve.
 *
 * A 404 says nothing about why, on purpose: an unknown code, a link whose
 * sharing was stopped and a private link seen by someone else all look the
 * same. The one thing the page can offer is a sign-in, since the owner of a
 * private link is only recognised once signed in, and it returns here after.
 */
export default function ShareUnavailable({ variant = 'unavailable', onRetry }: ShareUnavailableProps): React.ReactElement {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { pathname, search, hash } = useLocation();
  const { theme } = useTheme();
  const { isLoggedIn, isInitialized } = useAuth();
  const inApp = useShareInApp();
  const logo = theme === 'light' ? logoOnLight : logoOnDark;
  const offerSignIn = variant !== 'failed' && isPlatformMode && isInitialized && !isLoggedIn;

  // The whole link comes back, so an app opened at a page reopens there.
  const signIn = () => {
    const params = new URLSearchParams({ redirect: pathname + search + hash });
    navigate(`${APP_ENTRY_PATH}?${params.toString()}`);
  };

  return (
    <div
      className={cn('flex flex-col items-center justify-center gap-4 px-4 text-center', inApp ? 'relative h-full' : 'min-h-screen')}
      style={{ backgroundColor: 'var(--color-bg-page)' }}
    >
      {inApp
        ? <div className="absolute left-4 top-2" data-chrome="drag"><SidebarReveal titlebar /></div>
        : <img src={logo} alt={BRAND_NAME} className="h-8 opacity-60" />}
      <h1 className="text-lg font-semibold title-font" style={{ color: 'var(--color-text-primary)' }}>
        {variant === 'failed' ? t('shareLink.loadFailedTitle')
          : variant === 'membersOnly' ? t('shareLink.membersOnlyTitle') : t('shareLink.unavailableTitle')}
      </h1>
      <p className="text-sm max-w-sm" style={{ color: 'var(--color-text-secondary)' }}>
        {variant === 'failed'
          ? t('shareLink.loadFailedBody')
          : variant === 'membersOnly' ? t('shareLink.membersOnlyBody')
            : offerSignIn ? t('shareLink.unavailableSignInBody') : t('shareLink.unavailableBody')}
      </p>
      <div className="flex items-center gap-3 pt-1">
        {variant === 'failed' && onRetry && (
          <Button type="button" size="sm" onClick={onRetry}>{t('shareLink.retry')}</Button>
        )}
        {offerSignIn && (
          <Button type="button" size="sm" onClick={signIn}>{t('shareLink.signIn')}</Button>
        )}
        {!inApp && (
          <Link to="/" className="text-sm underline" style={{ color: 'var(--color-text-secondary)' }}>
            {t('shareLink.goToLangAlpha')}
          </Link>
        )}
      </div>
    </div>
  );
}
