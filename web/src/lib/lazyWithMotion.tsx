import { lazy, useEffect, useState, type ComponentProps, type ComponentType, type LazyExoticComponent } from 'react';

/** A component from `lazyWithMotion`, which can be loaded before it renders. */
export type PreloadableLazy<T extends ComponentType<any>> = LazyExoticComponent<T> & {
  /** Loads the component and framer beside it, so its first render does not
   *  suspend. Never rejects: it settles `false` when the load failed, which a
   *  deploy that removed the chunk does routinely to a stale tab. The failure
   *  is the mount's, which imports again and raises it to its boundary, and
   *  index.html's preload listener has already seen it. */
  preload: () => Promise<boolean>;
  /** Whether it is loaded, so that its next first render does not suspend. */
  loaded: () => boolean;
};

/**
 * `React.lazy` for a component that eager code renders: the seam where a
 * subtree first reaches framer-motion. framer is off the entry chunk, so no
 * `MotionConfig` can sit at the app root; each seam wraps what it loads in
 * `reducedMotion="user"` instead, which collapses transform and layout
 * animations to instant for a reader who asked the OS for less motion (opacity
 * still animates). Context reaches portals, so one wrapper covers everything
 * the subtree opens. framer loads beside the chunk, never after it.
 *
 * An eager `React.lazy` that skips this helper leaves its motion ignoring the
 * reader's setting, silently. The reverse costs a download: a root with no
 * motion anywhere below it stays on plain `React.lazy`, or its first render
 * waits on framer for nothing.
 */
export function lazyWithMotion<
  // React.lazy's own constraint: `any` is what admits every props type.
  T extends ComponentType<any>,
>(
  load: () => Promise<{ default: T }>,
): PreloadableLazy<T> {
  return preloadableLazy(async () => {
    const [{ default: Component }, MotionConfig] = await Promise.all([
      load(),
      // Destructured right in the `.then`, the shape the bundler reads as
      // "only MotionConfig". Handed the whole namespace, it re-exports all of
      // framer from a chunk of its own, 11 kB gz on every route.
      import('./framer').then(({ MotionConfig }) => MotionConfig),
    ]);
    function WithMotion(props: ComponentProps<T>) {
      return (
        <MotionConfig reducedMotion="user">
          <Component {...props} />
        </MotionConfig>
      );
    }
    // Props pass through untouched, so the wrapper keeps T's contract.
    return { default: WithMotion as unknown as T };
  });
}

/**
 * `React.lazy` that can be loaded before it renders, for a root with no motion
 * below it. Loaded ahead, it is handed over by a thenable that answers at
 * once, which React.lazy takes as resolved and renders without suspending. A
 * settled promise still answers a tick later, and a boundary mounting fresh
 * shows its fallback for that tick, then holds the content behind it for
 * React's fallback throttle, 300ms: so warming a chunk alone does not spare a
 * first visit the loader.
 */
export function preloadableLazy<
  // React.lazy's own constraint: `any` is what admits every props type.
  T extends ComponentType<any>,
>(
  load: () => Promise<{ default: T }>,
): PreloadableLazy<T> {
  let loaded: { default: T } | null = null;
  let loading: Promise<{ default: T }> | null = null;
  const resolve = () =>
    (loading ??= load().then(
      (module) => (loaded = module),
      (error: unknown) => {
        // Not kept: the next try imports again, as a mount after a failed
        // preload always has.
        loading = null;
        throw error;
      },
    ));
  const component = lazy(() => {
    const ready = loaded;
    if (!ready) return resolve();
    // React reads any thenable here, though the type asks for a promise.
    return { then: (fulfil: (m: { default: T }) => void) => fulfil(ready) } as unknown as Promise<{ default: T }>;
  });
  const preload = () => resolve().then(() => true, () => false);
  return Object.assign(component, { preload, loaded: () => loaded !== null });
}

/**
 * Loads `view` and answers whether to draw it yet, for a view beside something
 * that keeps updating: a streaming reply, a live price. React fills in a
 * suspended boundary at its lowest priority and starts that render over on
 * every other update, with no limit, so a view slower to draw than the gap
 * between two updates never shows until they stop: a tool's result opened
 * while a reply streams stayed blank to the end of the reply. A view drawn
 * once this answers yes mounts in an ordinary update, which nothing restarts,
 * as it does on every later opening.
 *
 * A chunk that failed is asked for once more here, since one that loads as the
 * view mounts suspends it again; give the view its import through
 * `importAgain`, or Chromium answers that with the failure it kept. After a
 * second failure this answers yes too: the mount's own load raises it, so keep
 * the Suspense and error boundary above.
 */
export function useViewLoaded(view: Pick<PreloadableLazy<never>, 'preload' | 'loaded'>): boolean {
  const [settled, setSettled] = useState(view.loaded);
  useEffect(() => {
    if (!settled) void view.preload().then((ok) => ok || view.preload()).then(() => setSettled(true));
  }, [view, settled]);
  return settled;
}

/** A lazy view under `useViewLoaded`, with `Loading` in its place until then. */
export function lazyView<
  // React.lazy's own constraint: `any` is what admits every props type.
  T extends ComponentType<any>,
>(
  load: () => Promise<{ default: T }>,
  Loading: ComponentType = () => null,
): ComponentType<ComponentProps<T>> {
  const View = preloadableLazy(load);
  return function LazyView(props: ComponentProps<T>) {
    return useViewLoaded(View) ? <View {...props} /> : <Loading />;
  };
}
