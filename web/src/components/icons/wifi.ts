import { createLucideIcon } from 'lucide-react';

/**
 * Connected, with something wrong: Lucide's Wi-Fi with its right side given to
 * an exclamation mark, as phones and laptops draw it. Lucide has only the
 * crossed-out one, which says there is no connection.
 */
export const WifiAlert = createLucideIcon('WifiAlert', [
  ['path', { d: 'M12 20h.01', key: 'dot' }],
  ['path', { d: 'M8.5 16.43a5 5 0 0 1 7 0', key: 'inner' }],
  ['path', { d: 'M5 12.86a10 10 0 0 1 10.5-2.23', key: 'middle' }],
  ['path', { d: 'M2 8.82a15 15 0 0 1 13.5-3.41', key: 'outer' }],
  ['path', { d: 'M20.5 7v6.5', key: 'mark' }],
  ['path', { d: 'M20.5 18h.01', key: 'mark-dot' }],
]);

/**
 * Connected, but slow: Lucide's Wi-Fi with its outer bars faded, as a weak
 * signal is drawn. Lucide's own low one leaves those bars out, which at a
 * status's size is a speck.
 */
export const WifiWeak = createLucideIcon('WifiWeak', [
  ['path', { d: 'M12 20h.01', key: 'dot' }],
  ['path', { d: 'M8.5 16.43a5 5 0 0 1 7 0', key: 'inner' }],
  ['path', { d: 'M5 12.86a10 10 0 0 1 14 0', opacity: 0.35, key: 'middle' }],
  ['path', { d: 'M2 8.82a15 15 0 0 1 20 0', opacity: 0.35, key: 'outer' }],
]);
