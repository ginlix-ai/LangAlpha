import { useTranslation } from 'react-i18next';
import { isPlatformMode } from '@/config/hostMode';
import { useLocale } from '@/hooks/useLocale';
import { formatCredits, formatSpendUsd } from '@/lib/format';

/** Reads a count of the deployment's credits in its own terms: a hosted
 *  account is charged credits, a self-hosted one spends its own keys' dollars,
 *  at `creditsPerUsd`. */
export function useDeploymentSpend(creditsPerUsd: number): (credits: number) => string {
  const { t } = useTranslation();
  const locale = useLocale();
  return (credits) => (isPlatformMode
    ? t('chatView:chat.usagePanel.credits', { amount: formatCredits(credits, locale) })
    : formatSpendUsd(credits / creditsPerUsd, locale));
}
