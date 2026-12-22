import { lazy } from 'react';
import { withCopy } from '@/i18n';
import type { PluginsPart } from '@/packs/slots/plugins';

// The list again, beside the connected accounts. With no `gate` it is offered
// to everyone, and with no `landsOn` the section still opens on the accounts.
const plugins: PluginsPart = {
  brokerageTabs: [
    {
      id: 'example_reading',
      labelKey: 'sidebar.example',
      Body: lazy(withCopy(() => import('../ReadingList').then((m) => ({ default: m.ReadingPages })), ['example'])),
    },
  ],
};

export default plugins;
