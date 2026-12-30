import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { isSupported } from '../lib/locale';
import { followAccountLocale } from './useLocaleChoice';
import { useUser } from './useUser';

/**
 * Opens the app in the language saved to the account, so a pick on one device
 * reaches the others at their next load. The `locale` cookie is only what the
 * page starts from until the account is read; it stands for an account with
 * no language saved. Mounted once, for every signed-in page (App).
 */
export function useSyncUserLocale() {
  const { user } = useUser();
  const { i18n } = useTranslation();
  const saved = user?.locale;

  useEffect(() => {
    if (isSupported(saved)) followAccountLocale(i18n, saved);
  }, [saved, i18n]);
}
