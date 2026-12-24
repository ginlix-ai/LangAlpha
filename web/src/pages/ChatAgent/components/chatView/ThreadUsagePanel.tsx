import { useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { SkeletonBar } from '@/components/ui/skeleton';
import { useLocale } from '@/hooks/useLocale';
import { useModelName, usePaidByLabel } from '@/hooks/useModelName';
import { compactNumber, formatSpendUsd, integer, percent } from '@/lib/format';
import { deploymentPayer, payerLabel } from '@/lib/modelPayer';
import { cn } from '@/lib/utils';
import type { ThreadUsage, ThreadUsageModel, ThreadUsageSubagent, UsageBillingType } from '../../utils/api';
import { summarizeThreadUsage, type ThreadUsageSummary } from '../../utils/threadUsage';
import { DEPLOYMENT_SHARE, useDeploymentSpend } from './useDeploymentSpend';

/* A hue per kind of token, so a legend row finds its stretch of the bar. They
   name a kind and never a state. */
const TOKEN_PARTS = [
  { key: 'cached', fill: 'bg-(--color-chart-3)' },
  { key: 'cache_write', fill: 'bg-(--color-chart-2)' },
  { key: 'input', fill: 'bg-(--color-chart-1)' },
  { key: 'output', fill: 'bg-(--color-chart-7)' },
] as const;

/* A subagent's mark: its own hue, kept by its place in the list. */
const SUBAGENT_FILLS = [
  'bg-(--color-chart-1)', 'bg-(--color-chart-3)', 'bg-(--color-chart-5)', 'bg-(--color-chart-4)',
  'bg-(--color-chart-7)', 'bg-(--color-chart-6)', 'bg-(--color-chart-2)', 'bg-(--color-chart-8)',
] as const;

type Tab = 'breakdown' | 'subagents';

/**
 * The bar's usage popover body: what the thread has used and what it cost,
 * over every run. What the next reply will send is the context ring's, so
 * nothing here is about the window. The totals are the thread's finished
 * runs, read from the server; a run still going is counted once it settles,
 * which the note under the header says while one is.
 */
export function ThreadUsagePanel({ usage, running, failed, onRetry }: {
  usage: ThreadUsage | undefined;
  running: boolean;
  /** The read failed and there is nothing earlier to show. */
  failed: boolean;
  onRetry: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [tab, setTab] = useState<Tab>('breakdown');

  if (!usage && failed) {
    return (
      <div role="alert" className="flex items-center justify-between gap-3">
        <span className="text-(--color-text-secondary)">{t('chatView:chat.usagePanel.failed')}</span>
        <Button size="sm" variant="outline" onClick={onRetry}>{t('common.retry')}</Button>
      </div>
    );
  }
  if (!usage) return <PanelSkeleton />;

  const { tokens, credits_per_usd: creditsPerUsd } = usage;
  const summary = summarizeThreadUsage(usage);
  const { hit } = summary;
  const subagentCount = usage.subagents.length;
  // Without subagents the breakdown is the whole story, so there is no switch.
  const shown: Tab = subagentCount > 0 ? tab : 'breakdown';

  return (
    <div className="flex flex-col">
      <div className="flex items-baseline justify-between gap-3">
        <span>
          <span className="text-base font-medium">{compactNumber(tokens.total, locale)}</span>
          <span className="ml-1.5 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.tokens')}</span>
        </span>
        {hit !== null && (
          <span className="text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.cacheHit', { percent: percent(hit, locale) })}</span>
        )}
      </div>
      {running && <p className="mt-1 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.runningNote')}</p>}

      <div className="mt-2.5 flex h-1.5 overflow-hidden rounded-full bg-(--color-border-muted)">
        {tokens.total > 0 && TOKEN_PARTS.map(({ key, fill }) => (
          <div key={key} className={cn('h-full flex-none', fill)} style={{ width: `${(tokens[key] / tokens.total) * 100}%` }} />
        ))}
      </div>
      <dl className="grid grid-cols-2 gap-x-5 gap-y-1 pt-2.5">
        {TOKEN_PARTS.map(({ key, fill }) => (
          <div key={key} className="flex items-center gap-2">
            <span aria-hidden="true" className={cn('size-2 flex-none rounded-full', fill)} />
            <dt className="min-w-0 flex-1 truncate text-(--color-text-secondary)">{t(`chatView:chat.usagePanel.parts.${key}`)}</dt>
            <dd className="flex-none text-(--color-text-tertiary)">{compactNumber(tokens[key], locale)}</dd>
          </div>
        ))}
      </dl>

      <PaidBy summary={summary} creditsPerUsd={creditsPerUsd} />

      {/* The two views span the panel, as one control over what is under it. */}
      {subagentCount > 0 && (
      <div className="mt-3 *:flex *:w-full [&_button]:flex-1 [&_button]:justify-center">
        <SegmentedControl<Tab>
          value={shown}
          onChange={setTab}
          size="compact"
          label={t('chatView:chat.usagePanel.view')}
          options={[
            { value: 'breakdown', label: t('chatView:chat.usagePanel.breakdown') },
            {
              value: 'subagents',
              label: (
                <>
                  {t('chatView:chat.usagePanel.subagents')}
                  <span className="text-(--color-text-tertiary)">{integer(subagentCount, locale)}</span>
                </>
              ),
            },
          ]}
        />
      </div>
      )}

      <div className="-mx-3 mt-2.5 max-h-72 overflow-y-auto border-t border-(--color-border-muted) px-3">
        {shown === 'breakdown'
          ? <Breakdown summary={summary} creditsPerUsd={creditsPerUsd} />
          : <Subagents subagents={usage.subagents} creditsPerUsd={creditsPerUsd} />}
      </div>
    </div>
  );
}

/** What each payer's title reads, the deployment's by the host mode. */
const PAYER_TITLES: Record<UsageBillingType, string> = {
  platform: DEPLOYMENT_SHARE.title,
  byok: 'chatView:chat.usagePanel.sections.ownKeys',
  oauth: 'chatView:chat.usagePanel.sections.plans',
  member: 'chatView:chat.usagePanel.sections.members',
};

/**
 * Who paid for the thread, one row a payer. What {{brand}} served is what was
 * charged; what the user's own keys and plans served was billed by their
 * provider, not here, so it reads as an estimate at the model's list price.
 * Web search and fetch and the vendors' data calls sit under the deployment's
 * row, split out from the models it served.
 */
function PaidBy({ summary: { deployment, ownPaid, others }, creditsPerUsd }: { summary: ThreadUsageSummary; creditsPerUsd: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const spend = useDeploymentSpend(creditsPerUsd);
  const tokens = (n: number) => t('chatView:chat.statusBar.tokens', { amount: compactNumber(n, locale) });
  const calls = (n: number) => (n > 0 ? t('chatView:chat.usagePanel.calls', { count: n, amount: integer(n, locale) }) : undefined);
  if (!deployment && ownPaid.length === 0 && !others) return null;
  const split = deployment?.split ? deployment : null;

  return (
    <div className="mt-3 border-t border-(--color-border-muted) pt-2.5">
      <p className="mb-1 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.paidBy')}</p>
      <dl className="grid grid-cols-[minmax(0,1fr)_auto_auto] items-baseline gap-x-3 gap-y-1">
        {deployment && (
          <PaidByLine
            level="payer"
            title={t(PAYER_TITLES.platform)}
            detail={split ? undefined : tokens(deployment.models.tokens)}
            amount={spend(deployment.credits)}
          />
        )}
        {split && split.models.tokens > 0 && (
          <PaidByLine level="part" title={t('chatView:chat.usagePanel.models')} detail={tokens(split.models.tokens)} amount={spend(split.models.credits)} />
        )}
        {split && split.tools.credits > 0 && (
          <PaidByLine level="part" title={t('chatView:chat.usagePanel.web')} detail={calls(split.tools.calls)} amount={spend(split.tools.credits)} />
        )}
        {split?.vendors.map((v) => (
          <PaidByLine key={v.vendor} level="part" title={v.label} detail={calls(v.calls)} amount={spend(v.credits)} />
        ))}
        {ownPaid.map((p) => (
          <PaidByLine
            key={p.billing}
            level="payer"
            title={t(PAYER_TITLES[p.billing])}
            detail={tokens(p.tokens)}
            amount={t('chatView:chat.usagePanel.estimate', { amount: formatSpendUsd(p.listValueUsd, locale) })}
          />
        ))}
        {/* What another member spent is theirs to see, so their calls are
            counted here by tokens alone. */}
        {others && (
          <PaidByLine level="payer" title={t(PAYER_TITLES.member)} detail={tokens(others.tokens)} amount="" />
        )}
      </dl>
      {ownPaid.length > 0 && <p className="mt-1.5 text-balance text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.estimateNote')}</p>}
    </div>
  );
}

/** A payer, or a part of what the deployment paid for, set in under it. */
function PaidByLine({ level, title, detail, amount }: {
  level: 'payer' | 'part';
  title: string;
  detail?: string;
  amount: string;
}) {
  const part = level === 'part';
  // The figures' columns are as wide as their widest row, so a title too
  // long for what is left wraps rather than cut off.
  return (
    <div className="contents">
      <dt className={cn('break-words', part ? 'pl-3 text-(--color-text-tertiary)' : 'text-(--color-text-secondary)')}>{title}</dt>
      <dd className="whitespace-nowrap text-right text-(--color-text-tertiary)">{detail ?? ''}</dd>
      <dd className={cn('whitespace-nowrap text-right', part ? 'text-(--color-text-secondary)' : 'font-medium')}>{amount}</dd>
    </div>
  );
}

/** Models by who paid: what the deployment paid shows what it cost, and what
 *  the user's own key or plan paid shows its list price, since nothing was
 *  charged for it here. */
function Breakdown({ summary: { payers, deployment }, creditsPerUsd }: { summary: ThreadUsageSummary; creditsPerUsd: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const modelName = useModelName();
  const paidBy = usePaidByLabel();
  const spend = useDeploymentSpend(creditsPerUsd);
  const tools = deployment && deployment.tools.credits > 0 ? deployment.tools : null;
  const vendors = deployment?.vendors ?? [];
  if (payers.length === 0 && !tools && vendors.length === 0) {
    return <p className="py-2.5 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.empty')}</p>;
  }

  const amount = (m: ThreadUsageModel) => {
    if (m.billing_type === 'platform') return spend(m.charged_credits);
    if (m.billing_type === 'member') return '';
    return t('chatView:chat.usagePanel.estimate', { amount: formatSpendUsd(m.list_value_usd, locale) });
  };
  const aside = (billing: UsageBillingType) => {
    if (billing === 'platform') return t(DEPLOYMENT_SHARE.aside);
    if (billing === 'member') return '';
    return t('chatView:chat.usagePanel.listValue');
  };

  return (
    <>
      {payers.map((p) => (
        <Section
          key={p.billing}
          title={t(PAYER_TITLES[p.billing])}
          aside={aside(p.billing)}
        >
          {p.models.map((m) => {
            // Under its section's title a payer only says something when it
            // names which plan; the generic word would repeat the title.
            const plan = m.billing_type === 'oauth' ? paidBy(m.billing_type, m.model) : undefined;
            const tag = plan && plan !== t('payer.subscription') ? plan : undefined;
            return (
              <li key={`${m.model}:${m.billing_type}`} className="flex items-baseline gap-2">
                <span className="min-w-0 flex-1 truncate">
                  {modelName(m.model)}
                  {tag && <span className="ml-1.5 text-(--color-text-tertiary)">{tag}</span>}
                </span>
                <span className="flex-none text-(--color-text-tertiary)">{compactNumber(m.tokens, locale)}</span>
                <span className="min-w-20 flex-none whitespace-nowrap text-right">{amount(m)}</span>
              </li>
            );
          })}
        </Section>
      ))}
      {tools && (
        <Section title={t('chatView:chat.usagePanel.sections.tools')} aside={spend(tools.credits)}>
          {tools.kinds.map(([kind, count]) => (
            <li key={kind} className="flex items-baseline gap-2">
              <span className="min-w-0 flex-1 truncate text-(--color-text-secondary)">{t(`chatView:chat.usagePanel.toolKinds.${kind}`)}</span>
              <span className="flex-none text-(--color-text-tertiary)">{integer(count, locale)}</span>
            </li>
          ))}
        </Section>
      )}
      {vendors.map((v) => (
        <Section key={v.vendor} title={v.label} aside={spend(v.credits)}>
          {v.tools.map((c) => (
            <li key={c.tool} className="flex items-baseline gap-2">
              <span className="min-w-0 flex-1 truncate text-(--color-text-secondary)">
                {t(`chatView:chat.usagePanel.dataTools.${c.tool}`, { defaultValue: c.tool })}
              </span>
              <span className="flex-none text-(--color-text-tertiary)">{integer(c.count, locale)}</span>
            </li>
          ))}
        </Section>
      ))}
    </>
  );
}

function Section({ title, aside, children }: { title: string; aside: string; children: ReactNode }) {
  return (
    <section className="border-b border-(--color-border-muted) py-2.5 last:border-b-0">
      <div className="mb-1.5 flex justify-between gap-3 text-(--color-text-tertiary)">
        <span>{title}</span>
        <span>{aside}</span>
      </div>
      <ul className="flex flex-col gap-1">{children}</ul>
    </section>
  );
}

/** Each subagent task by what it used, on one scale, with what it cost. */
function Subagents({ subagents, creditsPerUsd }: { subagents: ThreadUsageSubagent[]; creditsPerUsd: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const spend = useDeploymentSpend(creditsPerUsd);
  const most = Math.max(1, ...subagents.map((s) => s.tokens));

  return (
    <ul className="flex flex-col gap-2.5 py-2.5">
      {subagents.map((s, i) => {
        const fill = SUBAGENT_FILLS[i % SUBAGENT_FILLS.length];
        return (
          <li key={s.task_id} className="flex gap-2.5">
            <span aria-hidden="true" className={cn('mt-1 size-2 flex-none rounded-full', fill)} />
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <span className="min-w-0 flex-1 truncate">
                  {s.description || s.subagent_type || t('chatView:chat.usagePanel.subagent')}
                </span>
                <span aria-hidden="true" className="h-1 w-14 flex-none overflow-hidden rounded-full bg-(--color-border-muted)">
                  <span
                    className={cn('block h-full rounded-full', fill)}
                    style={{ width: `${Math.max(4, (s.tokens / most) * 100)}%` }}
                  />
                </span>
                <span className="w-12 flex-none text-right">{compactNumber(s.tokens, locale)}</span>
              </div>
              <div className="flex justify-between gap-2 text-(--color-text-tertiary)">
                <span className="truncate"><SubagentPayer row={s} /></span>
                {s.charged_credits > 0 && (
                  <span className="flex-none">{t(DEPLOYMENT_SHARE.amount, { amount: spend(s.charged_credits) })}</span>
                )}
              </div>
            </div>
          </li>
        );
      })}
    </ul>
  );
}

/** A subagent's type and who paid for its calls, in the words the model menu
 *  uses. The wire names no plan, so a plan is the generic "Your plan". */
function SubagentPayer({ row }: { row: ThreadUsageSubagent }) {
  const { t } = useTranslation();
  const label = (b: UsageBillingType) => {
    if (b === 'platform') return payerLabel(t, deploymentPayer());
    if (b === 'byok') return payerLabel(t, 'own_key');
    return t('chatView:chat.usagePanel.payers.oauth');
  };
  // Another member's task comes with no payer: whose spend it was is theirs.
  const kinds = row.billing_types.filter((b) => b !== 'member');
  const payer = kinds.length === 0 ? null : kinds.length === 1 ? label(kinds[0]) : t('chatView:chat.usagePanel.payers.mixed');
  return <>{[row.subagent_type, payer].filter(Boolean).join(' · ')}</>;
}

function PanelSkeleton() {
  const { t } = useTranslation();
  return (
    <div aria-busy="true" aria-label={t('chatView:chat.usagePanel.loading')} className="flex flex-col gap-2.5">
      <SkeletonBar className="w-28" />
      <div className="h-1.5 rounded-full bg-(--color-border-muted)" />
      <div className="grid grid-cols-2 gap-x-5 gap-y-2">
        {TOKEN_PARTS.map(({ key }) => <SkeletonBar key={key} className="w-24" />)}
      </div>
      <SkeletonBar className="w-full" />
    </div>
  );
}
