import { randomUUID } from '@/lib/randomUUID';
import { useMemo, type ComponentProps } from 'react';
import { useTranslation } from 'react-i18next';
import { useMarketDataWSContext } from '@/pages/MarketView/contexts/MarketDataWSContext';
import { MarketLayout, LayoutToolbar } from './MarketLayout';
import { avoidSelfComparison } from './builtins';
import { LayoutPreview } from './LayoutPicker';
import type { Library } from './useMarketLayouts';

type Props = Pick<ComponentProps<typeof MarketLayout>, 'symbol' | 'captureRef' | 'contextRef' | 'lead' | 'trail' | 'stats'>;

// The page and the thread tab own their selection separately. Both use the
// same account library, revision controls and chart lifecycle.
export function LayoutSurface({ library, ...props }: Props & { library: Library }) {
  const { t } = useTranslation();
  const feed = useMarketDataWSContext();
  const { user, entry, keyId, layout: authored, builtin } = library;
  // A temporary ticker collision must never change the editor or a saved copy.
  const layout = useMemo(() => builtin && authored ? avoidSelfComparison(authored, props.symbol) : authored,
    [authored, builtin, props.symbol]);
  // The turn addresses this open chart even when a new revision remounts its panes.
  const view = useMemo(() => ({ id: randomUUID(), user, keyId, symbol: props.symbol }), [user, keyId, props.symbol]);
  if (!layout) return (
    <div className="market-chart-container chart--c2 multi-chart">
      <LayoutToolbar lead={props.lead} trail={props.trail} />
      <div className="flex flex-1 flex-col items-center justify-center gap-3 text-sm" role="status">
        {library.loading ? t('marketView:layouts.loadingLibrary') : <>
          <span>{library.failed ? t('marketView:layouts.loadFailed') : t('marketView:layouts.missingLayout')}</span>
          <button className="tap-target pointer-coarse:mb-4" onClick={() => void library.refresh()}>{t('marketView:layouts.retryLibrary')}</button>
        </>}
        <button className="tap-target underline" onClick={() => library.select()}>{t('marketView:layouts.single')}</button>
      </div>
    </div>
  );
  const identity = entry?.id ?? keyId ?? '';
  return <MarketLayout {...props} key={JSON.stringify([view.user, view.keyId, view.symbol])}
    viewId={view.id} identity={identity} entry={entry} layout={layout} feed={feed} onStyle={library.saving ? undefined : library.changeStyle}
    onFeeds={library.setBarFeeds}
    onStudy={library.saving ? undefined : library.changeStudy} sharedBenchmark={library.sharedBenchmark}
    onPaneTimeframe={library.saving ? undefined : library.changePaneTimeframe}
    onTimeframe={library.saving ? undefined : library.changeTimeframe}
    preview={<LayoutPreview key={`preview:${identity}`} library={library} />} />;
}
