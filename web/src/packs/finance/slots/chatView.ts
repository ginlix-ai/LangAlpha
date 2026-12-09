import type { ChatViewPart } from '@/packs/slots/chatView';
import { PanelChartProvider } from '../chat/PanelChartProvider';
import { ThreadQuotesProvider } from '../chat/threadQuotes';
import { THREAD_READINGS } from '../chat/threadQuotesContext';
import { WatchChip } from '../chat/watchChip';
import { watchFace } from '../chat/watchFace';

const chatView: ChatViewPart = {
  Provider: PanelChartProvider,
  // The tickers the tray follows, priced live for the tray and the panel.
  ThreadProvider: ThreadQuotesProvider,
  readings: THREAD_READINGS,
  chips: { watch: { face: watchFace, Chip: WatchChip } },
};

export default chatView;
