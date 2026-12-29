import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { Clock, Unplug } from 'lucide-react';
import { buttonClass, buttonSlot } from '@/components/ui/button-class';
import { NoticePanel } from '@/components/ui/notice-panel';
import { useLocale } from '@/hooks/useLocale';
import { useDirectToolVendorLabel } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';
import type { OrderAttempt } from '@/pages/ChatAgent/utils/api';
import { CONNECTIONS_HREF } from '@/pages/Plugins/utils/detailParam';
import { formatOrderTime } from '../utils/format';

function Reconnect() {
  const { t } = useTranslation();
  return (
    <Link to={CONNECTIONS_HREF} {...buttonSlot('outline')} className={buttonClass({ variant: 'outline', size: 'sm', className: 'tap-target' })}>
      {t('orders:stale.reconnect')}
    </Link>
  );
}

/** Once for the broker, over the open orders it leaves as they were: one sign-in puts them all right. */
export function DisconnectedNotice({ vendor }: { vendor: string }) {
  const { t } = useTranslation();
  const vendorLabel = useDirectToolVendorLabel(vendor);
  return (
    <NoticePanel icon={Unplug} tone="warning" role="status" className="orders-notice sm:items-center" actions={<Reconnect />}>
      {t('orders:stale.disconnectedList', { vendor: vendorLabel })}
    </NoticePanel>
  );
}

/** Why one order's status is old. Only a lost connection offers the sign-in, since nothing else is put right by it. */
export function StaleOrderNotice({ order, vendorLabel }: { order: OrderAttempt; vendorLabel: string }) {
  const { t } = useTranslation();
  const said = { vendor: vendorLabel, time: formatOrderTime(order.updated_at, useLocale()) };
  return order.stale_reason === 'disconnected' ? (
    <NoticePanel icon={Unplug} tone="warning" role="status" actions={<Reconnect />}>
      {t('orders:stale.disconnected', said)}
    </NoticePanel>
  ) : (
    <NoticePanel icon={Clock} role="status">{t('orders:stale.unanswered', said)}</NoticePanel>
  );
}
