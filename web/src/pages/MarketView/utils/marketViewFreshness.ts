import { isDailyInterval } from '@/lib/freshness';
import type { Freshness } from '@/types/market';

// The venue protocol warns as soon as a feed exceeds its promised delay.
// In Market View, show a measurable shortfall in minutes while it is still
// useful. Keep the protocol label for daily bars and missed closes.
export function marketViewFreshness(value: Freshness | null | undefined): Freshness | null | undefined {
  if (value?.label === 'stale' && value.measured && !value.closed && !isDailyInterval(value.interval)
      && value.lag_s != null && value.lag_s > 0 && value.lag_s < 2 * 60 * 60) {
    return { ...value, label: 'delayed' };
  }
  return value;
}
