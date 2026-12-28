import { useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { authSessionCheck } from '@/lib/authResets';
import { isSupported, setLocaleCookie, switchLocale, type Locale } from '@/lib/locale';
import { queryKeys } from '@/lib/queryKeys';
import { updateCurrentUser } from '@/api/user';
import { toast } from '@/components/ui/use-toast';
import { useUser } from './useUser';

// The language this page was put in, by a pick or by the account, until a
// sign-out or account switch: a read of the account sent before a pick was
// saved still names the earlier language, and must not undo it.
let decided: { locale: Locale; sameSession: () => boolean } | null = null;

const decide = (locale: Locale) => { decided = { locale, sameSession: authSessionCheck() }; };
const decidedLocale = () => (decided?.sameSession() ? decided.locale : null);

/**
 * Put the app in the account's language, once per page load, unless the user
 * has picked one here since. The cookie then names it too, so the next load
 * starts in it.
 */
export function followAccountLocale(i18n: Parameters<typeof switchLocale>[0], locale: Locale): void {
  if (!decidedLocale()) void applyLocale(i18n, locale);
}

/**
 * Put the app in a language the user picked, on this page and the next load:
 * the strings switch once the catalog is in (see switchLocale), and the cookie
 * is what the next load starts from. Every place a language is picked goes
 * through here, so the two never happen in a different order.
 */
export function applyLocale(i18n: Parameters<typeof switchLocale>[0], locale: Locale): Promise<void> {
  decide(locale);
  const switched = switchLocale(i18n, locale);
  setLocaleCookie(locale);
  return switched;
}

// The last save asked for, which the next one waits on.
let saving: Promise<void> = Promise.resolve();

/**
 * Save the language to the account: what the agent is told to write in, and
 * what every device opens in. Rejects when the save fails. Saves go out one at
 * a time, in the order they were asked for: two in flight at once can land in
 * either order, and the account would keep an earlier pick than the one on
 * screen. A save still waiting its turn at a sign-out or account switch is
 * dropped: sent after it, it would carry the next account's token.
 */
function saveAccountLocale(queryClient: QueryClient, locale: Locale): Promise<void> {
  const sameSession = authSessionCheck();
  const save = saving.then(async () => {
    if (!sameSession()) return;
    await updateCurrentUser({ locale });
    // A first read still out holds the earlier language, and an invalidation
    // alone would wait on it rather than read again.
    await queryClient.cancelQueries({ queryKey: queryKeys.user.me() });
    void queryClient.invalidateQueries({ queryKey: queryKeys.user.me() });
  });
  saving = save.catch(() => undefined);
  return save;
}

/**
 * A language the user picks: the app switches at once and the account keeps
 * it. A save that fails is said out loud, since the pick then lasts only until
 * the next load, which opens in the account's language.
 */
export function useChooseLocale(): (locale: Locale) => void {
  const { i18n } = useTranslation();
  const queryClient = useQueryClient();
  return (locale) => {
    const sameSession = authSessionCheck();
    const switched = applyLocale(i18n, locale);
    saveAccountLocale(queryClient, locale).catch(async () => {
      // In the language picked, which a save can fail before it is in.
      await switched.catch(() => undefined);
      if (!sameSession()) return;
      toast({ variant: 'destructive', title: i18n.t('common.error'), description: i18n.t('common.languageNotSaved') });
    });
  };
}

/**
 * Saves the language the app is in to an account that holds none the app has:
 * a user who never picks one is still in the language their browser or system
 * asked for, and the agent should write in it too. One already saved stands,
 * since another device can have picked it after this page loaded. Does nothing
 * until the account has loaded.
 */
export function useKeepAccountLocale(): () => void {
  const { user } = useUser();
  const { i18n } = useTranslation();
  const queryClient = useQueryClient();
  return () => {
    if (!user || isSupported(user.locale)) return;
    // A pick first, since it shows only once its catalog is in. Not the
    // cookie, which another site or tab can have changed.
    const active = decidedLocale() ?? i18n.language;
    if (!isSupported(active)) return;
    // Nobody asked for this one, so its failure is not theirs to hear about.
    saveAccountLocale(queryClient, active).catch(() => undefined);
  };
}
