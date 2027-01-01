import { AnimatePresence } from '@/lib/framer';
import { SwapCell } from '@/components/ui/crossfade';
import { useTranslation } from 'react-i18next';
import { Eye } from 'lucide-react';
import { useDashboardContext } from '../framework/DashboardDataContext';
import { registerWidget } from '../framework/WidgetRegistry';
import { WatchlistConfigSchema } from '../framework/configSchemas';
import { useWidgetContextExport } from '@/lib/chatContext/contextSnapshot';
import { RowAttachButton } from '../../components/RowAttachButton';
import type { WidgetRenderProps } from '../types';
import { WidgetCardMeta } from '../framework/widgetCardSlots';
import {
  HoldingsAddButton,
  HoldingsSkeleton,
  useHoldingsSkeleton,
  WatchlistRowItem,
  WatchlistTable,
} from './_holdingsPrimitives';
import { watchlistExporters } from './_holdingsExport';

type WatchlistConfig = Record<string, never>;

function WatchlistWidget({ instance }: WidgetRenderProps<WatchlistConfig>) {
  const { t } = useTranslation();
  const { watchlist, watchlistHandlers, marketStatus } = useDashboardContext();
  const { showSkeleton, skeletonRows, fitProps } = useHoldingsSkeleton('watchlist', watchlist);

  useWidgetContextExport(
    instance.id,
    watchlistExporters(watchlist.rows, {
      widgetType: 'watchlist.list', instanceId: instance.id, title: t('dashboard:widgets.watchlist.title'), t,
    }),
  );

  return (
    <div className="widget-term dash-fill">
      {/* Held back while the rows load: a count of 0 that turns into the real
          one reads as a change, not a load. */}
      {!showSkeleton && <WidgetCardMeta>{watchlist.rows.length}</WidgetCardMeta>}
      <div className="dash-scroll">
        {/* The skeleton crossfades to the rows in place. Rows present when the
            list first renders just are; only one added later enters. */}
        <SwapCell as="div" className="items-start" swapKey={showSkeleton ? 'loading' : 'ready'}>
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
            <HoldingsAddButton label={t('dashboard:widgets.watchlist.addSymbol')} onClick={watchlistHandlers.onAdd} />
          </div>
        </SwapCell>
      </div>
    </div>
  );
}

registerWidget<WatchlistConfig>({
  type: 'watchlist.list',
  titleKey: 'dashboard:widgets.watchlist.title',
  cardTitleKey: 'dashboard:widgets.watchlist.header',
  descriptionKey: 'dashboard:widgets.watchlist.description',
  category: 'personal',
  icon: Eye,
  component: WatchlistWidget,
  defaultConfig: {},
  configSchema: WatchlistConfigSchema,
  defaultSize: { w: 4, h: 18 },
  minSize: { w: 3, h: 10 },
  maxSize: { w: 12, h: 30 },
  fitToContent: true,
  rememberHeight: true,
});

export default WatchlistWidget;
