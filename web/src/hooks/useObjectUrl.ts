import { useMemo, useSyncExternalStore } from 'react';
import { imageUrl, inertObjectUrl, isSvg } from '@/lib/inertUrl';

/**
 * One blob's URL, minted while something subscribes and revoked when the last
 * of it leaves. Never a URL that runs the blob as a page on the app's origin
 * (`lib/inertUrl`): an SVG arrives as a data: URL once read, anything else as
 * an inert object URL at once.
 */
function objectUrlStore(blob: Blob | null | undefined) {
  let url: string | null = null;
  return {
    subscribe(notify: () => void) {
      if (!blob) return () => {};
      if (isSvg(blob.type)) {
        let live = true;
        imageUrl(blob).then((read) => {
          if (!live) return;
          url = read;
          notify();
        }, () => {});
        return () => {
          live = false;
          url = null;
        };
      }
      const minted = inertObjectUrl(blob);
      url = minted;
      notify();
      return () => {
        URL.revokeObjectURL(minted);
        if (url === minted) url = null;
      };
    },
    get: () => url,
  };
}

/**
 * A URL of `blob` for as long as the component showing it is mounted, null
 * before the first commit and without a blob. Minted after commit rather than
 * in render, so a render React throws away leaves no URL behind, and each
 * component mints its own, so one unmounting never breaks another's.
 */
export function useObjectUrl(blob: Blob | null | undefined): string | null {
  const store = useMemo(() => objectUrlStore(blob), [blob]);
  return useSyncExternalStore(store.subscribe, store.get);
}
