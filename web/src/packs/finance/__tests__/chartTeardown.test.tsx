import { useEffect, useState } from 'react';
import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { IChartApi } from 'lightweight-charts';
import { removeChartAfterCleanups } from '../chartTeardown';

/** Stands in for a chart: what was asked of it, in order. */
function fakeChart(calls: string[]): IChartApi {
  return { remove: () => calls.push('remove') } as unknown as IChartApi;
}

function Dependent({ chart, calls }: { chart: IChartApi; calls: string[] }) {
  useEffect(() => () => {
    void chart;
    calls.push('child detaches');
  }, [chart, calls]);
  return null;
}

function Owner({ calls }: { calls: string[] }) {
  const [chart, setChart] = useState<IChartApi | null>(null);
  useEffect(() => {
    const made = fakeChart(calls);
    // MarketChart's shape: the chart is made in an effect and handed down as state.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setChart(made);
    return () => removeChartAfterCleanups(made);
  }, [calls]);
  // A hook after the creating effect, as the layer hooks are.
  useEffect(() => () => {
    calls.push('later hook detaches');
  }, [calls]);
  return chart ? <Dependent chart={chart} calls={calls} /> : null;
}

describe('removeChartAfterCleanups', () => {
  it('removes the chart only after every cleanup of the unmount has detached from it', async () => {
    const calls: string[] = [];
    const view = render(<Owner calls={calls} />);
    view.unmount();
    expect(calls).not.toContain('remove');
    await Promise.resolve();
    expect(calls).toEqual(['later hook detaches', 'child detaches', 'remove']);
  });

  it('takes a chart that was already removed', async () => {
    const chart = { remove: () => { throw new Error('Object is disposed'); } } as unknown as IChartApi;
    removeChartAfterCleanups(chart);
    await expect(Promise.resolve()).resolves.toBeUndefined();
  });
});
