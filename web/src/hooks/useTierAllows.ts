import { useCallback } from 'react';
import { isPlatformMode } from '@/config/hostMode';
import { useUser } from './useUser';

/**
 * Whether the user's plan reaches the tier something asks for: a search
 * provider's or depth's `min_tier`, a model's Flex or Fast speed. Gated in platform mode only; the
 * server enforces it at resolve time, so a disabled option is UX only.
 */
export function useTierAllows(): (minTier: number) => boolean {
  const { user } = useUser();
  const tier = user?.access_tier ?? -1;
  return useCallback((minTier) => !isPlatformMode || tier >= minTier, [tier]);
}
