import type { BridgeProtocolPart } from '@/packs/slots/bridgeProtocol';
import { buildMarketViewUrl } from '@/pages/MarketView/utils/marketRoute';

/**
 * The market and the user's own lists are granted on asking, since nothing
 * outside the frame learns much from them. The portfolio is the user's money,
 * so the page asks the user first. All of them come before base's threads,
 * the order the scopes have always been listed in.
 */
const bridgeProtocol: BridgeProtocolPart = {
  scopes: [
    { scope: 'quotes', askFirst: false, labelKey: 'appBridge.scope.quotes', place: { before: 'threads' } },
    { scope: 'watchlists', askFirst: false, labelKey: 'appBridge.scope.watchlists', place: { before: 'threads' } },
    { scope: 'news', askFirst: false, labelKey: 'appBridge.scope.news', place: { before: 'threads' } },
    { scope: 'brief', askFirst: false, labelKey: 'appBridge.scope.brief', place: { before: 'threads' } },
    { scope: 'earnings', askFirst: false, labelKey: 'appBridge.scope.earnings', place: { before: 'threads' } },
    { scope: 'portfolio', askFirst: true, labelKey: 'appBridge.scope.portfolio', place: { before: 'threads' } },
  ],
  opens: [
    {
      kind: 'symbol',
      path: (target) => (typeof target.symbol === 'string' && target.symbol
        ? buildMarketViewUrl({ symbol: target.symbol.toUpperCase() })
        : null),
    },
  ],
};

export default bridgeProtocol;
