import type { AutomationFormsPart } from '@/packs/slots/automationForms';
import { MARKET_MOMENTS } from '../automations/moments';
import { checkSymbolFilled, fillSymbol, priceForm } from '../automations/priceForm';
import { FINANCE_TEMPLATES } from '../automations/templates';

const automationForms: AutomationFormsPart = {
  kinds: { price: priceForm },
  instruction: { fill: fillSymbol, check: checkSymbolFilled },
  templates: FINANCE_TEMPLATES,
  moments: MARKET_MOMENTS,
};

export default automationForms;
