import React, { Suspense, useMemo } from 'react';
import { Route } from 'react-router';
import shellParts from 'virtual:packs/shell';
import PageLoading from '@/components/PageLoading/PageLoading';
import { usePublicServerPacks } from '@/hooks/useServerPacks';
import { claimPublicPaths } from '@/packs/publicPaths';

// The pages packs serve outside the sign-in gate (`ShellPart.publicPages`),
// none under a segment another route takes. Each page's component is made
// once, so a re-render keeps its state.
claimPublicPaths(shellParts);
const pages = shellParts.flatMap(({ pack, part }) =>
  (part.publicPages ?? []).map(({ path, load }) => ({ pack, path, Page: React.lazy(load) })),
);

/**
 * The public pages of the packs the server runs, as `<Route>`s for the app's
 * top-level `<Routes>` (which takes routes as its direct children, so a hook
 * rather than a component). Until the tab's first answer on which packs the
 * server runs, every page's path is held on the loader, so a link to one does
 * not fall through to the catch-all and leave for the sign-in page first;
 * after it, a read asked again keeps the last answer, so no page remounts.
 */
export function usePackPublicRoutes(): React.ReactNode[] {
  const offered = usePublicServerPacks(pages.length > 0);
  return useMemo(
    () => pages
      .filter(({ pack }) => offered === undefined || offered.has(pack))
      .map(({ pack, path, Page }) => (
        <Route
          key={`${pack}:${path}`}
          path={path}
          element={offered === undefined ? <PageLoading /> : <Suspense fallback={<PageLoading />}><Page /></Suspense>}
        />
      )),
    [offered],
  );
}
