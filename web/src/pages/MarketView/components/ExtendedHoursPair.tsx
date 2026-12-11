/**
 * The extended-hours print beside a headline: session icon, price, change
 * and percent in the session's color. StockHeader and the legend lead both
 * show it, in their own type size, so the pair is composed once here and
 * the two cannot drift on which figures they print.
 */

import React from 'react';
import { Moon, Sunrise, Sunset, type LucideIcon, type LucideProps } from 'lucide-react';
import { signedFixed2 } from '@/lib/format';
import { fixedUpTo } from '@/lib/bars';
import { useLocale } from '@/hooks/useLocale';
import type { ExtendedHoursType } from '@/lib/bars';
import type { StockQuoteModel } from '../hooks/useStockQuoteModel';

const SESSION_LOOK: Record<ExtendedHoursType, { color: string; Icon: LucideIcon }> = {
  pre: { color: 'var(--color-ext-pre)', Icon: Sunrise },
  post: { color: 'var(--color-ext-post)', Icon: Sunset },
  overnight: { color: 'var(--color-ext-overnight)', Icon: Moon },
};

/** An extended session's icon, the one every surface that names the session draws. */
export function SessionIcon({ session, ...props }: { session: ExtendedHoursType } & LucideProps): React.ReactElement {
  const { Icon } = SESSION_LOOK[session];
  return <Icon {...props} />;
}

interface ExtendedHoursPairProps {
  ext: NonNullable<StockQuoteModel['ext']>;
  places: number;
  iconSize: number;
  className?: string;
  style?: React.CSSProperties;
}

export function ExtendedHoursPair({ ext, places, iconSize, className, style }: ExtendedHoursPairProps): React.ReactElement {
  const locale = useLocale();
  return (
    <span className={className} style={{ ...style, color: SESSION_LOOK[ext.type].color }}>
      <SessionIcon session={ext.type} size={iconSize} />
      {fixedUpTo(ext.price, places, locale)}
      {ext.change != null && <span>{fixedUpTo(ext.change, places, locale, { signed: true })}</span>}
      <span>({signedFixed2(ext.pct, locale)}%)</span>
    </span>
  );
}
