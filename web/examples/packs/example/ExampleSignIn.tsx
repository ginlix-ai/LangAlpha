import { Link } from 'react-router';
import { useTranslation } from 'react-i18next';
import { APP_ENTRY_PATH } from '@/config/hostMode';
import { SIGN_IN_DECLINED, SIGN_IN_RETURN_PARAM } from './signIn';

/**
 * The sample's public page: static copy, served signed in or out with none of
 * the app shell. It stands where a pack's sign-in would hand over to its
 * provider, signs no one in, and links back to the sign-in page with the
 * reason, which the pack's notice there reads.
 */
export default function ExampleSignIn() {
  const { t } = useTranslation();
  const back = `${APP_ENTRY_PATH}?${new URLSearchParams({ [SIGN_IN_RETURN_PARAM]: SIGN_IN_DECLINED })}`;
  return (
    <main className="min-h-screen flex items-center justify-center px-6 bg-(--color-bg-page)">
      <div className="max-w-[420px] flex flex-col gap-3">
        <h1 className="text-xl leading-7 font-semibold" style={{ color: 'var(--color-text-primary)' }}>
          {t('example:signIn.title')}
        </h1>
        <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('example:signIn.body')}
        </p>
        <Link to={back} className="text-sm font-medium underline underline-offset-2" style={{ color: 'var(--color-text-primary)' }}>
          {t('example:signIn.back')}
        </Link>
      </div>
    </main>
  );
}
