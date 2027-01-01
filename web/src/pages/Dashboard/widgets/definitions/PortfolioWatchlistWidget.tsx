import { useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useValuesHidden } from '@/components/orders/valuesHidden';
import { AnimatePresence } from '@/lib/framer';
import { SwapCell } from '@/components/ui/crossfade';
import { Wallet } from 'lucide-react';
import { useDashboardContext } from '../framework/DashboardDataContext';
import { registerWidget } from '../framework/WidgetRegistry';
import { useWidgetContextExport } from '@/lib/chatContext/contextSnapshot';
import { PortfolioWatchlistConfigSchema } from '../framework/configSchemas';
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
  WatchlistRowItem,
  WatchlistTable,
} from './_holdingsPrimitives';
import { portfolioExporters, watchlistExporters } from './_holdingsExport';

type PWTabKey = 'watchlist' | 'portfolio';

type PortfolioWatchlistConfig = {
  defaultTab?: PWTabKey;
  valuesHidden?: boolean;
};

function selectedTab(config: PortfolioWatchlistConfig): PWTabKey {
  return config.defaultTab ?? 'watchlist';
}

function PortfolioWatchlistWidget({
  instance,
  updateConfig,
}: WidgetRenderProps<PortfolioWatchlistConfig>) {
  const { t } = useTranslation();
  const locale = useLocale();
  const {
    portfolio,
    portfolioHandlers,
    watchlist,
    watchlistHandlers,
    marketStatus,
  } = useDashboardContext();

  const activeTab = selectedTab(instance.config);
  const [valuesHidden, toggleHidden] = useValuesHidden();

  // Snapshot exporter — full payload reflects whichever tab the user is viewing
  // (the agent should see what the user sees). Per-row attach delegates to the
  // active tab's row collection.
  const exportSource = { widgetType: 'personal.portfolioWatchlist', instanceId: instance.id, tab: activeTab, t };
  useWidgetContextExport(
    instance.id,
    activeTab === 'watchlist'
      ? watchlistExporters(watchlist.rows, { ...exportSource, title: t('dashboard:widgets.portfolioWatchlist.headerWatchlist') })
      : portfolioExporters(portfolio.rows, { ...exportSource, title: t('dashboard:widgets.portfolioWatchlist.headerHoldings') }, locale),
  );

  // The tabs dissolve in one cell at the same scroll offset, so a tab opens at
  // its top rather than out of view below a short list. The list scrolls in
  // its own box, or, once the widget is past its height cap, in the card's.
  const contentRef = useRef<HTMLDivElement>(null);
  const switchTab = (tab: PWTabKey) => {
    if (tab !== activeTab) {
      contentRef.current?.scrollTo({ top: 0 });
      contentRef.current?.closest('.widget-card__body')?.scrollTo({ top: 0 });
    }
    updateConfig({ defaultTab: tab });
  };

  const activeList = activeTab === 'watchlist' ? watchlist : portfolio;
  const { showSkeleton, skeletonRows, fitProps } = useHoldingsSkeleton(activeTab, activeList);
  const hasRealHoldings = portfolio.hasRealHoldings;

  const tabs: { key: PWTabKey; label: string }[] = [
    { key: 'watchlist', label: t('dashboard:widgets.portfolioWatchlist.headerWatchlist') },
    { key: 'portfolio', label: t('dashboard:widgets.portfolioWatchlist.headerHoldings') },
  ];

  return (
    <div className="widget-term dash-fill">
      {/* Held but unseen while the rows load: a count of 0 that turns into
          the real one reads as a change, not a load. */}
      {!showSkeleton && <WidgetCardMeta>{activeList.rows.length}</WidgetCardMeta>}
      <div className="dash-chips" role="group">
        {tabs.map((tab) => (
          <button
            key={tab.key}
            type="button"
            className="term-chip widget-drag-cancel"
            // Named outright: Terminal draws the chip's brackets as generated
            // content, which would otherwise be read as part of its name.
            aria-label={tab.label}
            aria-pressed={activeTab === tab.key}
            onClick={() => switchTab(tab.key)}
          >
            {tab.label}
          </button>
        ))}
      </div>

      {/* The tabs dissolve in one grid cell, so a switch never passes through
          an empty widget. A tab the reader picks rises; the skeleton giving way
          to its rows crossfades, and rows present at first render never enter
          one by one. */}
      <div ref={contentRef} className="dash-scroll">
        <SwapCell
          as="div"
          className="items-start"
          riseKey={activeTab}
          sizeToIncoming
          swapKey={`${activeTab}:${showSkeleton ? 'loading' : 'ready'}`}
        >
          {activeTab === 'watchlist' ? (
            <div {...fitProps}>
              <WatchlistTable>
                {showSkeleton ? (
                  <HoldingsSkeleton count={skeletonRows} />
                ) : (
                  <AnimatePresence initial={false}>
                    {watchlist.rows.map((row) => (
                      <WatchlistRowItem
                        key={row.watchlist_item_id ?? row.symbol}
                        item={row}
                        marketStatus={marketStatus}
                        onDelete={watchlistHandlers.onDelete}
                        attach={
                          <RowAttachButton
                            instanceId={instance.id}
                            rowId={String(row.watchlist_item_id ?? row.symbol)}
                          />
                        }
                      />
                    ))}
                  </AnimatePresence>
                )}
              </WatchlistTable>
              <HoldingsAddButton label={t('dashboard:widgets.portfolioWatchlist.addSymbol')} onClick={watchlistHandlers.onAdd} />
            </div>
          ) : (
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
              <HoldingsAddButton label={t('dashboard:widgets.portfolioWatchlist.addTransaction')} onClick={portfolioHandlers.onAdd} />
            </div>
          )}
        </SwapCell>
      </div>
    </div>
  );
}

registerWidget<PortfolioWatchlistConfig>({
  type: 'personal.portfolioWatchlist',
  titleKey: 'dashboard:widgets.portfolioWatchlist.title',
  cardTitleKey: 'dashboard:widgets.portfolioWatchlist.cardTitle',
  descriptionKey: 'dashboard:widgets.portfolioWatchlist.description',
  category: 'personal',
  icon: Wallet,
  component: PortfolioWatchlistWidget,
  defaultConfig: { defaultTab: 'watchlist' },
  configSchema: PortfolioWatchlistConfigSchema,
  defaultSize: { w: 4, h: 18 },
  minSize: { w: 3, h: 10 },
  maxSize: { w: 12, h: 30 },
  fitToContent: true,
  rememberHeight: selectedTab,
});

export default PortfolioWatchlistWidget;
