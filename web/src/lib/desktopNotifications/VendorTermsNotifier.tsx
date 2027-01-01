/**
 * A desktop notification for each vendor's terms that wait on the user, taken
 * down once they are answered or the page goes. The main window asks the
 * question itself; this only reaches a user who is not looking at it while
 * the agent waits.
 */
import type { TFunction } from 'i18next';
import type { PendingVendorTerms } from '@/api/vendorTerms';
import { usePendingVendorTerms } from '@/hooks/useVendorTerms';
import type { DesktopNotification } from '@/lib/desktop';
import { vendorTermsRequestKey } from '@/lib/vendorTerms/reconcile';
import { usePostedNotifications } from './usePostedNotifications';

/** Apart from the thread notices and the command requests. */
const termsNotificationId = (p: PendingVendorTerms): string => `vendor-terms:${vendorTermsRequestKey(p)}`;

/** A question to answer, as the command requests are; a click opens the app, where the dialog waits. */
function toTermsNotification(t: TFunction, p: PendingVendorTerms): DesktopNotification {
  return {
    id: termsNotificationId(p),
    kind: 'needs_input',
    title: t('vendorTerms.title', { name: p.name }),
    body: t('settings:vendorTerms.notification', { name: p.name }),
    path: '/',
  };
}

export function VendorTermsNotifier(): null {
  usePostedNotifications(usePendingVendorTerms(), toTermsNotification);
  return null;
}
