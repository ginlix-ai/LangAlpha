import type { RefusalsPart } from '@/packs/slots/refusals';

const refusals: RefusalsPart = {
  words: {
    // Which link pattern was refused; a reason with no words shows the server's sentence.
    'calls.unsupported_link': (detail) => `callsRefusals.link.${String(detail.reason ?? 'unknown_platform')}`,
    'calls.no_earnings_source': 'callsRefusals.noEarningsSource',
    'calls.no_model': 'callsRefusals.noModel',
    'calls.no_transcript': 'callsRefusals.noTranscript',
    'calls.in_the_past': 'callsRefusals.inThePast',
    'calls.not_cancellable': 'callsRefusals.notCancellable',
  },
};

export default refusals;
