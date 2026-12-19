import { preloadableLazy } from '@/lib/lazyWithMotion';
import { withCopy } from '@/i18n';

// Imported by the shell (routePrefetch), so a chat route's gallery downloads
// beside the chat page rather than behind it and its copy. Being loaded from
// the entry, each lists every namespace it reads, though the chat page loads
// most of them too.
export const WorkspaceGallery = preloadableLazy(withCopy(() => import('./components/WorkspaceGallery'), ['chatView', 'computers', 'filePanel', 'models', 'org', 'welcome', 'workspaces']));
export const ThreadGallery = preloadableLazy(withCopy(() => import('./components/ThreadGallery'), [
  'bots', 'chatView', 'computers', 'filePanel', 'models', 'org', 'pageViewer', 'publish', 'toolArtifact', 'workspaces', ...__PACK_COPY_THREAD_GALLERY__,
]));
