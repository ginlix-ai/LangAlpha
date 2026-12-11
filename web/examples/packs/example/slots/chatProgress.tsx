import type { ChatProgressPart } from '@/packs/slots/chat';
import { FetchProgress } from '../FetchProgress';

const chatProgress: ChatProgressPart = {
  kinds: {
    'example.fetch_pages': { Render: FetchProgress },
  },
};

export default chatProgress;
