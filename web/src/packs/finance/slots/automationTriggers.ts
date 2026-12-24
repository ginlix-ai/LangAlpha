import type { AutomationTriggersPart } from '@/packs/slots/automationTriggers';
import { priceKind } from '../automations/kind';

const automationTriggers: AutomationTriggersPart = {
  // The server's trigger type of the finance pack (`automation_triggers`, src/packs/finance/pack.py).
  kinds: { price: priceKind },
};

export default automationTriggers;
