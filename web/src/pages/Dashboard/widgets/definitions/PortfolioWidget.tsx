import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useValuesHidden } from '@/components/orders/valuesHidden';
import { AnimatePresence } from '@/lib/framer';
import { SwapCell } from '@/components/ui/crossfade';
import { Briefcase } from 'lucide-react';
import { useDashboardContext } from '../framework/DashboardDataContext';
import { registerWidget } from '../framework/WidgetRegistry';
import { useWidgetContextExport } from '@/lib/chatContext/contextSnapshot';
import { PortfolioConfigSchema } from '../framework/configSchemas';
import { RowAttachButton } from '../../components/RowAttachButton';
import type { WidgetRenderProps } from '../types';
import { WidgetCardMeta } from '../framework/widgetCardSlots';
import {
  HoldingsAddButton,
  HoldingsSkeleton,
  useHoldingsSkeleton,
  PortfolioNavSummary,
  PortfolioRowItem,
  PortfolioTable,
} from './_holdingsPrimitives';
import { portfolioExporters } from './_holdingsExport';

type PortfolioConfig = { valuesHidden?: boolean };

function PortfolioWidget({ instance }: WidgetRenderProps<PortfolioConfig>) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { portfolio, portfolioHandlers, marketStatus } = useDashboardContext();

  useWidgetContextExport(
    instance.id,
    portfolioExporters(
      portfolio.rows,
      { widgetType: 'portfolio.holdings', instanceId: instance.id, title: t('dashboard:widgets.portfolio.title'), t },
      locale,
    ),
  );
  const [valuesHidden, toggleHidden] = useValuesHidden();

  const { showSkeleton, skeletonRows, fitProps } = useHoldingsSkeleton('portfolio', portfolio);
  const hasRealHoldings = portfolio.hasRealHoldings;

  return (
    <div className="widget-term dash-fill">
      {/* Held back while the rows load: a count of 0 that turns into the real
          one reads as a change, not a load. */}
      {!showSkeleton && <WidgetCardMeta>{portfolio.rows.length}</WidgetCardMeta>}
      <div className="dash-scroll">
        {/* The skeleton crossfades to the rows in place. Rows present when the
            list first renders just are; only one added later enters. */}
        <SwapCell as="div" className="items-start" swapKey={showSkeleton ? 'loading' : 'ready'}>
          <div {...fitProps}>
            {hasRealHoldings && (
              <PortfolioNavSummary
                rows={portfolio.rows}
                valuesHidden={valuesHidden}
                onToggleHidden={toggleHidden}
              />
            )}
            <PortfolioTable>
              {showSkeleton ? (
                <HoldingsSkeleton count={skeletonRows} cols={4} />
              ) : (
                <AnimatePresence initial={false}>
                  {portfolio.rows.map((row) => (
                    <PortfolioRowItem
                      key={row.user_portfolio_id ?? row.symbol}
                      item={row}
                      marketStatus={marketStatus}
                      valuesHidden={valuesHidden}
                      onEdit={portfolioHandlers.onEdit}
                      onDelete={portfolioHandlers.onDelete}
                      attach={
                        <RowAttachButton
                          instanceId={instance.id}
                          rowId={String(row.user_portfolio_id ?? row.symbol)}
                        />
                      }
                    />
                  ))}
                </AnimatePresence>
              )}
            </PortfolioTable>
            <HoldingsAddButton label={t('dashboard:widgets.portfolio.addTransaction')} onClick={portfolioHandlers.onAdd} />
          </div>
        </SwapCell>
      </div>
    </div>
  );
}

registerWidget<PortfolioConfig>({
  type: 'portfolio.holdings',
  titleKey: 'dashboard:widgets.portfolio.title',
  cardTitleKey: 'dashboard:widgets.portfolio.header',
  descriptionKey: 'dashboard:widgets.portfolio.description',
  category: 'personal',
  icon: Briefcase,
  component: PortfolioWidget,
  defaultConfig: {},
  configSchema: PortfolioConfigSchema,
  defaultSize: { w: 4, h: 18 },
  minSize: { w: 3, h: 10 },
  maxSize: { w: 12, h: 30 },
  fitToContent: true,
  rememberHeight: true,
});

export default PortfolioWidget;
