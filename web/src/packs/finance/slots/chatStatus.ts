import type { ChatStatusPart } from '@/packs/slots/chatStatus';
import { WatchStatusSection } from '../chat/WatchStatusSection';

const chatStatus: ChatStatusPart = {
  sections: [
    // Beside the wakeups, which a price alert sets on the same tickers.
    { id: 'watch', place: { before: 'wakeups' }, Section: WatchStatusSection },
  ],
};

export default chatStatus;
