import type { ReactNode } from 'react';
import type { MenubarProviderProps } from '@/packs/slots/menubar';
import { MENUBAR_PROVIDERS } from './menubarParts';

/** The selected packs' providers around the panel, the first pack's outermost. */
export function PackMenubarProviders({ active, shown, children }: MenubarProviderProps): ReactNode {
  return MENUBAR_PROVIDERS.reduceRight<ReactNode>(
    (inner, Provider) => <Provider active={active} shown={shown}>{inner}</Provider>,
    children,
  );
}
