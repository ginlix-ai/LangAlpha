import { preloadableLazy } from '@/lib/lazyWithMotion';
import { withCopy } from '@/i18n';

/** The share dialog, its code fetched on the first Share rather than carried by the Drive's. */
export const DriveShareDialog = preloadableLazy(withCopy(() => import('./DriveShareDialog'), ['org', 'publish', 'workspaces']));
