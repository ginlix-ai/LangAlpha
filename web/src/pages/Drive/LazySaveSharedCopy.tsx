import { preloadableLazy } from '@/lib/lazyWithMotion';
import { withCopy } from '@/i18n';

/** "Save a copy" of a shared file, its code fetched on the first ask: the search box and the Drive both offer it. */
export const SaveSharedCopy = preloadableLazy(withCopy(() => import('./SaveSharedCopy'), ['drive']));
