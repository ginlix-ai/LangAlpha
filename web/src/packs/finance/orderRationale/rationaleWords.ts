import { hideFigures } from '@/components/orders/format';
import { maskAccountId } from '@/pages/ChatAgent/utils/directTools';
import type { OrderRationale } from '@/types/orders';

/** The agent's words as a page may show them. */
export function rationaleWords(text: string, { account, hidden = false }: { account?: string | null; hidden?: boolean }): string {
  const masked = account ? text.replaceAll(account, maskAccountId(account)) : text;
  return hidden ? hideFigures(masked) : masked;
}

export function hasRationale(rationale: OrderRationale | null | undefined): rationale is OrderRationale {
  return !!rationale && !!(rationale.reason || rationale.files?.length || rationale.plan);
}
