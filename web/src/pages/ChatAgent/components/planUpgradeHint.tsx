/**
 * Where to go when a picker holds an option the plan keeps closed. A disabled
 * option is a dead end on its own, so every picker that locks one by plan
 * shows this under it, with the same links.
 */
import { useTranslation } from 'react-i18next';

import { ErrorLink } from '@/components/ui/error-banner';
import { PLAN_URL, SUPPORT_EMAIL } from '@/config/supportLinks';
import { cn } from '@/lib/utils';

/** False when the build names neither a plan page nor a support address. */
const HAS_PLAN_UPGRADE_PATH = PLAN_URL !== null || SUPPORT_EMAIL !== null;

export function PlanUpgradeHint({
  lead,
  testId = 'spec-plan-cta',
  className,
  planUrl = PLAN_URL,
  inPlace = false,
  brief = false,
}: {
  lead: string;
  testId?: string;
  className?: string;
  /** The plan page, where an opener asks it to send the user back. */
  planUrl?: string | null;
  /** The page holds nothing to lose, so the plan page opens in its tab. */
  inPlace?: boolean;
  /**
   * The form already says why, and this comes and goes as a size is dragged:
   * on a phone it is the one link, on the buttons' own row, so the sheet does
   * not grow under the finger.
   */
  brief?: boolean;
}) {
  const { t } = useTranslation();
  if (!HAS_PLAN_UPGRADE_PATH) return null;
  return (
    <p className={cn('text-xs', className)} data-testid={testId} style={{ color: 'var(--color-text-secondary)' }}>
      <span className={brief ? 'max-sm:sr-only' : undefined}>{lead}</span>{' '}
      <span style={{ color: 'var(--color-text-primary)' }}>
        {planUrl && (inPlace ? (
          <a href={planUrl} style={{ textDecoration: 'underline', fontWeight: 500 }}>
            {t('computer.spec.upgradePlan', 'Upgrade plan')}
          </a>
        ) : (
          <ErrorLink url={planUrl} label={t('computer.spec.upgradePlan', 'Upgrade plan')} external console />
        ))}
        {planUrl && SUPPORT_EMAIL && <span aria-hidden="true" className={brief ? 'max-sm:hidden' : undefined}> · </span>}
        {SUPPORT_EMAIL && (
          <a href={`mailto:${SUPPORT_EMAIL}`} className={brief && planUrl ? 'max-sm:hidden' : undefined} style={{ textDecoration: 'underline', fontWeight: 500 }}>
            {t('computers:computer.spec.contactSupport', 'Contact support')}
          </a>
        )}
      </span>
    </p>
  );
}
