import { useEffect, useRef } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { clearDesktopNotifications, desktopNotify, type DesktopNotification } from '@/lib/desktop';

/**
 * Posts one desktop notification for each item waiting on the user and takes
 * it down once the item is gone or the page goes. `toNotification` is a
 * module-level function: a new one each render would run the effect again.
 */
export function usePostedNotifications<T>(
  pending: readonly T[],
  toNotification: (t: TFunction, item: T) => DesktopNotification,
): void {
  const { t } = useTranslation();
  const posted = useRef(new Set<string>());

  useEffect(() => {
    const shown = posted.current;
    const waiting = new Set<string>();
    for (const item of pending) {
      const notification = toNotification(t, item);
      waiting.add(notification.id);
      if (shown.has(notification.id)) continue;
      shown.add(notification.id);
      void desktopNotify(notification);
    }
    const gone = [...shown].filter((id) => !waiting.has(id));
    for (const id of gone) shown.delete(id);
    clearDesktopNotifications(gone);
  }, [pending, t, toNotification]);

  // Signed out, or the page is going: a click on one would answer for nobody.
  useEffect(() => {
    const shown = posted.current;
    return () => clearDesktopNotifications([...shown]);
  }, []);
}
