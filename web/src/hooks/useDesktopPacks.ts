import { useEffect } from 'react';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { setDesktopPacks } from '@/lib/desktop';

/**
 * Tells the desktop shell which packs this page offers, so its menus leave out
 * the pages of a pack the server lacks. Only once the features read has
 * answered: until told, the shell lists every pack's items, which is what a
 * pending read offers too.
 */
export function useDesktopPacks(): void {
  const offered = useSettledServerPacks();
  useEffect(() => {
    if (offered) setDesktopPacks(__PACKS__.filter((pack) => offered.has(pack)));
  }, [offered]);
}
