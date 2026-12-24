import type { IChartApi } from 'lightweight-charts';

/**
 * Removes a lightweight-charts chart once the rest of the unmount's cleanups
 * have run, for the component that created it.
 *
 * Its dependents (overlays, primitives, layer hooks) detach from it in their
 * own cleanups, and React runs those after the creating effect's: later hooks
 * in the same component, and every child, since a deleted tree is cleaned up
 * from the top. A detach or a series change on a removed chart does not throw
 * there; it schedules the chart's next draw, which then paints a time axis
 * whose canvas `remove()` already released and throws `Object is disposed`
 * from a frame callback. Removed a microtask later, the chart takes those
 * calls while it is whole, and `remove()` cancels the draw they scheduled.
 */
export function removeChartAfterCleanups(chart: IChartApi): void {
  queueMicrotask(() => {
    try {
      chart.remove();
    } catch {
      // Already removed: nothing is left to release.
    }
  });
}
