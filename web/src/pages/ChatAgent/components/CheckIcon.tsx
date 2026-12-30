import { Check, CircleAlert, Minus } from 'lucide-react';

/** How one line of the installation check stands; the words beside it say the same. */
export function CheckIcon({ ok }: { /** Null for a part that was not checked, or is optional. */ ok: boolean | null }) {
  const Icon = ok ? Check : ok === null ? Minus : CircleAlert;
  const color = ok ? 'var(--color-success)' : ok === null ? 'var(--color-text-tertiary)' : 'var(--color-warning)';
  return <Icon size={15} aria-hidden="true" className="flex-none" style={{ color }} />;
}
