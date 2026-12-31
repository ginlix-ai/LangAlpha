import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import { ORDER_MODE_KEY } from './mode';
import type { OrderMode } from '@/types/orders';

/**
 * The kind of order a tool, an order or a plan acts on. Only live is lit: it
 * is the one that spends real money, and every surface that draws this keeps
 * its loudest ink for that.
 */
export function OrderModeBadge({ mode }: { mode: OrderMode | null | undefined }) {
  const { t } = useTranslation();
  if (!mode) return null;
  const live = mode === 'live';
  return (
    <span
      title={t('plugins:detail.orderModeTitle')}
      className={cn(
        'inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-full px-2 py-0.5 text-xs font-medium',
        live ? 'bg-(--color-warning-soft) text-(--color-warning)' : 'bg-(--color-graphite-soft) text-(--color-text-secondary)',
      )}
    >
      {live && <span aria-hidden="true" className="size-1.5 rounded-full bg-(--color-accent-bright)" />}
      {t(ORDER_MODE_KEY[mode])}
    </span>
  );
}
