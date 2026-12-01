import type { ReactNode } from 'react';
import type { MenubarProviderProps } from '@/packs/slots/menubar';
import { useServerPacks } from '@/hooks/useServerPacks';
import { menubarPartsFor } from './menubarParts';

/** The providers of the packs offered around the panel, the first pack's outermost. */
export function PackMenubarProviders({ active, shown, children }: MenubarProviderProps): ReactNode {
  return menubarPartsFor(useServerPacks()).providers.reduceRight<ReactNode>(
    (inner, Provider) => <Provider active={active} shown={shown}>{inner}</Provider>,
    children,
  );
}
