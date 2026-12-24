import type { RefusalsPart } from '@/packs/slots/refusals';

const refusals: RefusalsPart = {
  words: {
    // The limit is named when the server sends it.
    'example.list_full': (detail) => (typeof detail.limit === 'number' ? 'readingList.fullAt' : 'readingList.full'),
  },
};

export default refusals;
