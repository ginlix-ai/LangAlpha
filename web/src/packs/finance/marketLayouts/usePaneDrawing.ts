import { useEffect, useMemo, useState } from 'react';
import { readDrawing, type Drawing } from './drawings';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import { day } from './paneSeries';
import template from './panels/drawing.html?raw';

export function usePaneDrawing(program: string | undefined, bars: readonly ChartBar[], symbol: string, dark: boolean, timezone?: string) {
  const latest = useMemo(() => program && ({
    program, symbol, dark,
    bars: bars.map(({ time, tradeDay, open, high, low, close, volume }) => ({
      date: day(tradeDay ?? time, undefined, timezone), open, high, low, close, volume,
    })),
  }), [program, symbol, bars, dark, timezone]);
  // A slower program must get to finish even if the next trade arrives.
  // Coalesce pending ticks and retain the last paint only on the same dates.
  const [input, setInput] = useState(latest);
  const [result, setResult] = useState<{ input: typeof latest; drawing?: Drawing; error?: string; timedOut?: boolean }>();
  function sameTimeline(previous: typeof latest) {
    return previous && latest && previous.program === latest.program && previous.symbol === latest.symbol &&
      previous.dark === latest.dark && previous.bars.length === latest.bars.length &&
      previous.bars.every((b, i) => b.date === latest.bars[i].date);
  }
  if (input !== latest && (result?.input === input || !sameTimeline(input))) setInput(latest);
  useEffect(() => {
    if (!input) return;
    const count = input.bars.length;
    const frame = document.createElement('iframe');
    frame.hidden = true;
    frame.setAttribute('sandbox', 'allow-scripts');
    frame.srcdoc = template.replace('/*CONTEXT*/', () => JSON.stringify(input).replaceAll('<', '\\u003c'));
    function receive(event: MessageEvent) {
      if (event.source !== frame.contentWindow || event.origin !== 'null' || event.data?.type !== 'market:drawing') return;
      const value = event.data.result;
      try {
        if (value?.timedOut === true) setResult({ input, timedOut: true });
        else if (typeof value?.error === 'string') throw Error(value.error.slice(0, 200));
        else setResult({ input, drawing: readDrawing(value, count) });
      } catch (err) {
        setResult({ input, error: String(err) });
      }
      dispose();
    }
    const timer = window.setTimeout(() => {
      setResult({ input, timedOut: true });
      dispose();
    }, 4000);
    function dispose() {
      window.clearTimeout(timer);
      window.removeEventListener('message', receive);
      frame.remove();
    }
    window.addEventListener('message', receive);
    document.body.appendChild(frame);
    return dispose;
  }, [input]);
  return latest && (result?.input === latest || sameTimeline(result?.input)) ? result : undefined;
}
