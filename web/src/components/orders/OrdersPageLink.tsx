import React from 'react';
import { useTranslation } from 'react-i18next';
import { useInRouterContext } from 'react-router';
import { ArrowRight } from 'lucide-react';
import { ordersHref } from '@/packs/finance/ordersHref';
import { GuardedLink } from '@/components/GuardedLink';

/**
 * The one way off a card in a thread: the same attempt among the user's
 * orders, opened in its panel. Its arrow points across rather than out,
 * because it stays in the app; the out-arrow is the vendor link's, which
 * leaves it.
 *
 * Stops its click at the link so a transcript surface that wraps the block can
 * never read it as a click on the card. Falls back to a plain anchor outside a
 * router, because a thread also renders where there is none. Inside one, the
 * route change goes through the host's leave guard, since a panel holding
 * unsaved drafts is otherwise unmounted with no question asked.
 */
export function OrdersPageLink({
  attemptId,
  className: ownClassName,
}: {
  attemptId: string;
  /** The surface's own look in place of the quiet link's, for a card drawn in
   *  its own type. */
  className?: string;
}): React.ReactElement {
  const { t } = useTranslation();
  const inRouter = useInRouterContext();
  const href = ordersHref({ attemptId });
  const className = ownClassName ?? 'inline-flex items-center gap-1 text-xs hover:underline text-(--color-text-tertiary)';
  const label = (
    <>
      {t('toolArtifact:directTool.orderReceipt.viewInOrders')}
      <ArrowRight className="w-3 h-3" aria-hidden="true" />
    </>
  );
  return (
    <div className="shrink-0">
      {inRouter ? (
        <GuardedLink to={href} className={className} onClick={(e) => e.stopPropagation()}>
          {label}
        </GuardedLink>
      ) : (
        <a href={href} className={className} onClick={(e) => e.stopPropagation()}>
          {label}
        </a>
      )}
    </div>
  );
}
