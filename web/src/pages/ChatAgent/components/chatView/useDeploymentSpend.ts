import { useTranslation } from 'react-i18next';
import { isPlatformMode } from '@/config/hostMode';
import { useLocale } from '@/hooks/useLocale';
import { formatCredits, formatSpendUsd } from '@/lib/format';

/**
 * The words for what the deployment paid, chosen once: a hosted account is
 * charged credits, a self-hosted one spends its own keys' dollars. Every
 * mode-dependent word in the usage panel comes from here.
 */
export const DEPLOYMENT_SHARE = isPlatformMode
  ? {
    inCredits: true,
    title: 'chat.usagePanel.sections.credits',
    aside: 'chat.usagePanel.charged',
    amount: 'chat.usagePanel.chargedAmount',
  } as const
  : {
    inCredits: false,
    title: 'chat.usagePanel.sections.serverKey',
    aside: 'chat.usagePanel.spent',
    amount: 'chat.usagePanel.spentAmount',
  } as const;

/** Reads a count of the deployment's credits in its own terms: credits on a
 *  hosted account, their dollars at `creditsPerUsd` on a self-hosted one. */
export function useDeploymentSpend(creditsPerUsd: number): (credits: number) => string {
  const { t } = useTranslation();
  const locale = useLocale();
  return (credits) => (DEPLOYMENT_SHARE.inCredits
    ? t('chat.usagePanel.credits', { amount: formatCredits(credits, locale) })
    : formatSpendUsd(credits / creditsPerUsd, locale));
}
