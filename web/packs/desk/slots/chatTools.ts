import { Crosshair } from 'lucide-react';
import type { ChatToolsPart } from '@/packs/slots/chat';

const chatTools: ChatToolsPart = {
  tools: {
    TrackPlan: {
      displayName: 'Put the plan on the Desk',
      i18nKey: 'trackPlan',
      icon: Crosshair,
      inProgress: (args, tr) =>
        args?.instrument
          ? (tr?.('trackingPlan', { instrument: args.instrument }) ?? `putting the ${String(args.instrument)} plan on the Desk...`)
          : (tr?.('trackingAPlan') ?? 'putting the plan on the Desk...'),
      summary: (args) => (typeof args.instrument === 'string' ? args.instrument.toUpperCase() : null),
    },
  },
};

export default chatTools;
