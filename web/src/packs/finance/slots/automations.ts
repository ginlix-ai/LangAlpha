import type { AutomationsPart } from '@/packs/slots/automations';
import { MeterMark, PriceFields, PriceReadout, RetriggerRows } from '../automations/PriceTrigger';
import { usePriceReadings } from '../automations/readings';

const automations: AutomationsPart = {
  views: {
    price: {
      Mark: MeterMark,
      cadenceKey: 'automation:cadencePrice',
      Fields: PriceFields,
      Readout: PriceReadout,
      MoreRows: RetriggerRows,
    },
  },
  useReadings: usePriceReadings,
};

export default automations;
