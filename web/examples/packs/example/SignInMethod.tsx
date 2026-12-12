import { Link, useSearchParams } from 'react-router';
import { useTranslation } from 'react-i18next';
import { LogIn } from 'lucide-react';
import { EXAMPLE_SIGN_IN_PATH, SIGN_IN_DECLINED, SIGN_IN_RETURN_PARAM } from './signIn';

// The sample's way in: a button that leaves for a page of the pack's own (its
// public page, in the shell slot), as a real method leaves for its provider.
// That page signs no one in and comes back with a reason in the query string,
// which the notice puts into words. The copy is in the main catalog, since the
// sign-in page loads no namespace of a pack's.

export function SignInMethod({ className }: { className: string }) {
  const { t } = useTranslation();
  return (
    <Link to={EXAMPLE_SIGN_IN_PATH} className={className}>
      <LogIn size={18} strokeWidth={1.75} aria-hidden="true" />
      <span>{t('exampleSignIn.method')}</span>
    </Link>
  );
}

export function SignInNotice({ className }: { className: string }) {
  const { t } = useTranslation();
  const [searchParams] = useSearchParams();
  // Only a reason the pack knows: the query string is anyone's to write.
  if (searchParams.get(SIGN_IN_RETURN_PARAM) !== SIGN_IN_DECLINED) return null;
  return <div role="alert" className={className}>{t('exampleSignIn.declined')}</div>;
}
