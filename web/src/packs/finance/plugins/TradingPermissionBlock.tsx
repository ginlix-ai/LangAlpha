import { AlertTriangle, ChevronRight, ShieldCheck } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { cn } from '@/lib/utils';
import { useTradingPermission } from '@/hooks/useTradingPermission';
import { TRADING_LEVEL_INFO, TRADING_PERMISSION_HREF } from '@/lib/tradingPermission';
import { useRule } from '@/hooks/useAccount';
import { RULE } from '@/lib/accountRules';
import { RuleNote } from '@/components/organization/RuleRow';
import { RetryNote } from '@/pages/Plugins/components/RetryNote';

/**
 * The user's trading permission, read where brokerages are connected, with the
 * way to change it. The setting itself lives in Settings; this page is where
 * someone deciding what a connection may do goes looking for it, so the live
 * level is said in full, with what it lets the agent do, and paper's by name.
 */
export function TradingPermissionBlock() {
  const { t } = useTranslation();
  const { data, isError, refetch } = useTradingPermission();
  const info = data ? TRADING_LEVEL_INFO[data.level] : null;
  const warning = info?.warning ?? false;
  const Icon = warning ? AlertTriangle : ShieldCheck;
  const trading = useRule(RULE.trading);
  if (!trading.allowed) {
    return (
      <section className="detail-aside-block">
        <h3>{t('settings:tradingPermission.title')}</h3>
        <RuleNote>{t('org:organization.trading.off', { who: trading.who.start })}</RuleNote>
      </section>
    );
  }
  return (
    <section className="detail-aside-block">
      <h3>{t('settings:tradingPermission.title')}</h3>
      {info && (
        <>
          <div className={cn('trading-level', warning && 'is-warning')}>
            <Icon aria-hidden="true" />
            <span>{t('settings:tradingPermission.liveIs', { level: t(info.labelKey) })}</span>
          </div>
          <p className="accounts-aside-text">{t(info.descriptionKey)}</p>
          {data?.paper_level && (
            <p className="accounts-aside-text">
              {t('settings:tradingPermission.paperIs', { level: t(TRADING_LEVEL_INFO[data.paper_level].labelKey) })}
            </p>
          )}
        </>
      )}
      {isError && !data && <RetryNote text={t('settings:tradingPermission.loadFailed')} onRetry={() => void refetch()} />}
      <Link
        to={TRADING_PERMISSION_HREF}
        // The visible words say where it changes; the label says what.
        aria-label={t('plugins:brokerages.manageTradingPermissionLabel')}
        className="trading-manage"
      >
        {t('plugins:brokerages.manageTradingPermission')}
        <ChevronRight className="h-3.5 w-3.5" aria-hidden />
      </Link>
    </section>
  );
}
