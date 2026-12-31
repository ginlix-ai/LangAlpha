import { Trans, useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { TRADING_PERMISSION_HREF, skipsApproval } from '@/lib/tradingPermission';
import { orderApprovalOf, type McpOrderMode } from '@/pages/ChatAgent/utils/api';
import { SwitchRow } from '@/pages/Plugins/components/SwitchRow';
import type { ServerSwitchesProps } from '@/packs/slots/plugins';

/** Loudest first, so the switch that spends real money is the one on top. The
 *  server answers which modes a vendor has, not what order to read them in. */
const ORDER_MODE_LADDER: readonly McpOrderMode[] = ['live', 'paper', 'staged'];

/**
 * A switch per kind of order, written out rather than built from the mode, so
 * the tree-wide locale sweep can see every key and a mode added later cannot
 * ship as a raw key beside a switch that decides whether an agent may spend
 * real money. The badge naming the mode is `OrderModeBadge`, shared with the
 * chat card that answers a stopped order.
 *
 * A switch is held on while the level puts every order of its kind to the
 * user, and then says where the real control is (the `setting` tag links
 * there); otherwise it says what switching on keeps.
 */
const ORDER_COPY = {
  live: {
    label: 'plugins:detail.orderApprovalLive',
    desc: 'plugins:detail.orderApprovalLiveDesc',
    locked: 'plugins:detail.orderApprovalLiveLockedDesc',
  },
  paper: {
    label: 'plugins:detail.orderApprovalPaper',
    desc: 'plugins:detail.orderApprovalPaperDesc',
    locked: 'plugins:detail.orderApprovalPaperLockedDesc',
  },
  staged: {
    label: 'plugins:detail.orderApprovalStaged',
    desc: 'plugins:detail.orderApprovalStagedDesc',
    locked: 'plugins:detail.orderApprovalStagedLockedDesc',
  },
} as const satisfies Record<McpOrderMode, { label: string; desc: string; locked: string }>;

/**
 * Whether an order stops for the user: one gate per kind of order the
 * connection has, because the three cost different things and a single switch
 * priced them all at whichever one the user was thinking of. A vendor with no
 * order tool gets none of them.
 *
 * The gates answer to the user's trading permission, and can only tighten it:
 * under a level that puts every order to the user they are held on, and under
 * any other, plans included, they default off and switching one on keeps this
 * connection asking. The checked state still comes from `order_approval`,
 * which the server echoes already folded with the level.
 */
export function OrderApprovalSwitches({ catalog, orderModes, busy, onPatch }: ServerSwitchesProps) {
  const { t } = useTranslation();
  const approval = orderApprovalOf(catalog.order_approval);
  const gates = ORDER_MODE_LADDER.filter((mode) => orderModes?.includes(mode));
  return gates.map((mode) => {
    const copy = ORDER_COPY[mode];
    // The server names the modes it holds. A backend from before it did holds
    // real money where the level asks, and one with no level holds nothing.
    const level = catalog.trading_permission;
    const locked = catalog.order_approval_held?.includes(mode)
      ?? (mode !== 'paper' && level !== undefined && !skipsApproval(level));
    return (
      <SwitchRow
        key={mode}
        label={t(copy.label)}
        desc={
          <Trans
            i18nKey={locked ? copy.locked : copy.desc}
            // Not `link`: the Trans parser reads that as the void HTML
            // element and drops the words inside it.
            components={{
              setting: (
                <Link
                  to={TRADING_PERMISSION_HREF}
                  className="underline underline-offset-2"
                  style={{ color: 'var(--color-text-secondary)' }}
                />
              ),
            }}
          />
        }
        // Held on rather than read: a stored `false` from before levels
        // existed is inert, and a catalog read before the level changed
        // may still carry it.
        enabled={locked || approval[mode]}
        disabled={busy || locked}
        locked={locked}
        // Only the mode the user touched travels. The server merges it, so a
        // second tab holding an older map cannot write back the other two.
        onToggle={() => onPatch({ order_approval: { [mode]: !approval[mode] } })}
      />
    );
  });
}
