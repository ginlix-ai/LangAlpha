import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import type { OrderFile, OrderRationale, OrderRationalePlan } from '@/types/orders';
import { fileKey } from './keptFiles';
import { rationaleWords } from './rationaleWords';

const LABEL = 'text-xs text-(--color-text-tertiary)';
const PROSE = 'whitespace-pre-line text-[0.8125rem] leading-relaxed text-(--color-text-primary) [overflow-wrap:anywhere]';

/**
 * What an order rests on, each part under its own label: the agent's reason,
 * the files, and the thesis of the plan it follows. In full wherever it is
 * drawn, since the card asks for an approval on it and the record is what is
 * read back. `files` draws a list of them in the surface's own way.
 */
export function RationaleBlock({ rationale, account, hidden = false, files }: {
  rationale: OrderRationale;
  /** The order's account, masked where the agent's words name it. */
  account?: string | null;
  /** Hides the figures in the words, where the page hides an order's. */
  hidden?: boolean;
  files: (files: readonly OrderFile[]) => ReactNode;
}) {
  const { t } = useTranslation();
  const say = (text: string) => rationaleWords(text, { account, hidden });
  return (
    <div className="flex flex-col gap-3" data-testid="order-rationale">
      {rationale.reason && (
        <div>
          <p className={LABEL}>{t('orders:rationale.reason')}</p>
          <p className={PROSE}>{say(rationale.reason)}</p>
        </div>
      )}
      {!!rationale.files?.length && (
        <div>
          <p className={LABEL}>{t('orders:rationale.basedOn')}</p>
          <div className="pt-1.5">{files(rationale.files)}</div>
        </div>
      )}
      {rationale.plan && <PlanThesis plan={rationale.plan} shown={rationale.files ?? []} say={say} files={files} />}
    </div>
  );
}

function PlanThesis({ plan, shown, say, files }: {
  plan: OrderRationalePlan;
  /** The order's own files, drawn above: one the plan has too is not listed twice. */
  shown: readonly OrderFile[];
  say: (text: string) => string;
  files: (files: readonly OrderFile[]) => ReactNode;
}) {
  const { t } = useTranslation();
  const above = new Set(shown.map(fileKey));
  const rest = (plan.files ?? []).filter((f) => !above.has(fileKey(f)));
  return (
    <div data-testid="order-rationale-plan">
      <p className={LABEL}>{t('orders:detail.plan')}</p>
      <p className={cn(PROSE, 'font-medium')}>{say(plan.name)}</p>
      <p className={PROSE}>{say(plan.reason)}</p>
      {plan.edited && <p className={LABEL}>{t('orders:rationale.beforeEdit')}</p>}
      {!!rest.length && <div className="pt-1.5">{files(rest)}</div>}
    </div>
  );
}
