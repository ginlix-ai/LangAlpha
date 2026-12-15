import { ChartColumn } from 'lucide-react';
import type { SettingsMetaPart } from '@/packs/slots/settings';

const settingsMeta: SettingsMetaPart = {
  sections: {
    usage: {
      labelKey: 'settings:section.usage',
      descKey: 'settings:definition.usage',
      icon: ChartColumn,
      group: 'account',
      place: { after: 'account' },
    },
  },
};

export default settingsMeta;
