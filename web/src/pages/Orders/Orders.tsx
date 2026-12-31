import { useCallback, useMemo } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { useTranslation } from 'react-i18next';
import { AnimatePresence } from '@/lib/framer';
import { Blocks } from 'lucide-react';
import { HeaderButton, ListEmpty, ListSkeleton } from '@/components/mcp/McpPrimitives';
import { useValuesHidden } from '@/components/orders/valuesHidden';
import { ORDER_MODES } from '@/components/orders/mode';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
import { LoadFailed } from '@/pages/Plugins/components/LoadFailed';
import { AccountsLayout } from '@/pages/Plugins/components/surface/AccountsLayout';
import { pluginPartsFor } from '@/pages/Plugins/packParts';
import { CONNECTIONS_HREF } from '@/pages/Plugins/utils/detailParam';
import { useHasConnectedBrokerage } from '@/hooks/useConnectedBrokerage';
import { useOrderFacets, useOrders } from '@/hooks/useOrders';
import { useServerPacks } from '@/hooks/useServerPacks';
import { ORDER_ASSET_CLASSES, ORDER_STATES, type OrderFilters } from '@/pages/ChatAgent/utils/api';
import { OrderDetail } from './components/OrderDetail';
import { OrdersList } from './components/OrdersList';
import { OrdersToolbar } from './components/OrdersToolbar';
import { parseOrderDetail, withOrderDetail } from './utils/detailParam';
import './Orders.css';

const FILTER_PARAMS = ['vendor', 'mode', 'state', 'asset_class'] as const;

/** A value the URL names that no filter has is no filter, not a request for nothing. */
function oneOf<T extends string>(values: readonly T[], raw: string | null): T | null {
  return values.find((value) => value === raw) ?? null;
}

/**
 * The Orders tab of Plugins → Brokerages: every order the agent proposed at
 * any broker, and what happened to it.
 *
 * The filters live in the URL rather than in state, so a link to "moomoo,
 * paper, not filled" is a link somebody can send, and `?detail=order:<id>`
 * opens one order over whatever list the address already describes. It is
 * reachable by link whether or not a broker is connected: someone who has
 * connected nothing is told so, which is what they can act on.
 */
function Orders() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const [valuesHidden, toggleValuesHidden] = useValuesHidden();
  const { brokeragesAside: Aside, brokeragesLine: Line } = pluginPartsFor(useServerPacks()).blocks;

  // Derived from the URL rather than mirrored into state, so back and forward
  // move the filters and cannot disagree with the address bar.
  const filters: OrderFilters = useMemo(
    () => ({
      vendor: searchParams.get('vendor'),
      mode: oneOf(ORDER_MODES, searchParams.get('mode')),
      state: oneOf(ORDER_STATES, searchParams.get('state')),
      asset_class: oneOf(ORDER_ASSET_CLASSES, searchParams.get('asset_class')),
    }),
    [searchParams],
  );

  const setFilters = useCallback(
    (next: OrderFilters) => {
      const params = new URLSearchParams(searchParams);
      for (const key of FILTER_PARAMS) {
        const value = next[key];
        if (value) params.set(key, value);
        else params.delete(key);
      }
      // A filter change is a different list, so the open row may not be in it.
      params.delete('detail');
      setSearchParams(params, { replace: true });
    },
    [searchParams, setSearchParams],
  );

  const detailId = parseOrderDetail(searchParams);
  const openDetail = (attemptId: string) => setSearchParams(withOrderDetail(searchParams, attemptId));
  const closeDetail = () => setSearchParams(withOrderDetail(searchParams, null), { replace: true });

  const list = useOrders(filters);
  const orders = (list.data?.pages ?? []).flatMap((page) => page.items);
  const { data: facets } = useOrderFacets();
  // The list polls and the facets do not, so an order handed off while the page
  // is open is known from its row first.
  const offered = facets && orders.some((order) => order.status === 'handed_off') ? { ...facets, handed_off: true } : facets;

  // `undefined` while the answer is in flight, and it is not `false`: the
  // "connect a broker" invitation is wrong for someone who has one, so an
  // unsettled read gets the ordinary empty line instead.
  const hasBrokerage = useHasConnectedBrokerage();
  const filtered = FILTER_PARAMS.some((key) => filters[key]);
  const empty = orders.length === 0;
  // Nothing to filter and nothing beside it to read: the failure is the page,
  // and its retry the one thing to do. An order opened by link keeps the tools,
  // since the eye there is what hides its amounts.
  const failed = !!list.error && empty;

  return (
    <>
      <div className="orders-page">
        <AccountsLayout className="orders-layout" aside={!failed && Aside && <Aside />}>
          {/* Outside the list, whose own width its container queries read. */}
          {!failed && Line && <Line />}
          <div className="orders">
            {/* Left to the empty states where they say it themselves. */}
            {!failed && (!empty || filtered) && <p className="orders-scope">{t('orders:scope')}</p>}
            {(failed ? detailId : !empty || filtered) && (
              <OrdersToolbar
                filters={filters}
                facets={offered}
                valuesHidden={valuesHidden}
                onChange={setFilters}
                onToggleValues={toggleValuesHidden}
              />
            )}

            {/* Only when there is nothing to show. The same `error` is raised by a
                later page failing, and the pages already read stay in the cache
                throughout, so reading it alone threw away a list the query was
                still holding. */}
            {failed ? (
              <LoadFailed what={t('orders:loadFailed')} error={list.error} onRetry={() => void list.refetch()} />
            ) : list.isLoading ? (
              <ListSkeleton rows={5} />
            ) : empty ? (
              filtered ? (
                <ListEmpty>{t('orders:noMatches')}</ListEmpty>
              ) : hasBrokerage === false ? (
                <EmptyState
                  message={t('orders:empty.noBrokerage')}
                  action={
                    <HeaderButton
                      variant="primary"
                      icon={Blocks}
                      onClick={() => navigate(CONNECTIONS_HREF)}
                    >
                      {t('orders:empty.noBrokerageAction')}
                    </HeaderButton>
                  }
                />
              ) : (
                <EmptyState message={t('orders:empty.noOrders')} />
              )
            ) : (
              <>
                <OrdersList orders={orders} hasMore={!!list.hasNextPage} valuesHidden={valuesHidden} onOpen={openDetail} />
                {list.hasNextPage && (
                  <div className="orders-more">
                    {list.isFetchNextPageError && <span className="order-sub">{t('orders:loadMoreFailed')}</span>}
                    <HeaderButton
                      variant="secondary"
                      onClick={() => void list.fetchNextPage()}
                      disabled={list.isFetchingNextPage}
                    >
                      {t(
                        list.isFetchingNextPage
                          ? 'orders:loading'
                          : list.isFetchNextPageError
                            ? 'common.retry'
                            : 'orders:loadMore',
                      )}
                    </HeaderButton>
                  </div>
                )}
              </>
            )}
          </div>
        </AccountsLayout>
      </div>
      {/* Beside the list, not in it: the list is a query container, which in older
          browsers holds a fixed overlay to itself rather than to the screen. */}
      <AnimatePresence>
        {detailId && (
          <OrderDetail key={detailId} attemptId={detailId} valuesHidden={valuesHidden} onClose={closeDetail} />
        )}
      </AnimatePresence>
    </>
  );
}

export default Orders;
