import type { AutomationCardsPart } from '@/packs/slots/automationCards';
import { priceCard } from '../automations/cards';

const automationCards: AutomationCardsPart = {
  kinds: { price: priceCard },
};

export default automationCards;
