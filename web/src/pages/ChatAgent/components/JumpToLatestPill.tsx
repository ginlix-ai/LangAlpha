import { useTranslation } from 'react-i18next';
import { ArrowDown } from 'lucide-react';
import BreathingDot from '@/components/ui/breathing-dot';
import { cn } from '@/lib/utils';
import './JumpToLatestPill.css';

interface JumpToLatestPillProps {
  /** Whether the user is scrolled up far enough to warrant the affordance. */
  visible: boolean;
  /** New messages arrived below the fold while scrolled up. */
  hasNew: boolean;
  /** Count of new messages since the user last scrolled up (only shown when hasNew). */
  newCount?: number;
  /** A turn is running and its end is out of sight: the pill carries its mark. */
  live?: boolean;
  onJump: () => void;
}

/**
 * Floating "jump to latest" affordance shown when the user has scrolled up —
 * a compact icon circle that grows a count when messages arrive below the
 * fold, and the agent's mark while a turn is still running out of sight.
 * Purely presentational — all scroll logic lives in ChatView.
 *
 * Mounted while hidden, so leaving can be animated as well as arriving
 * (`data-state`); closed, it is out of the tab order and the accessibility tree.
 */
export default function JumpToLatestPill({ visible, hasNew, newCount = 0, live = false, onJump }: JumpToLatestPillProps) {
  const { t } = useTranslation();
  const showCount = visible && hasNew && newCount > 0;
  const showLive = visible && live;
  const label = showLive
    ? t('chatView:chat.jumpToLatest.ariaLive', { defaultValue: 'Scroll to latest message, the reply is still arriving' })
    : t('chatView:chat.jumpToLatest.aria', { defaultValue: 'Scroll to latest message' });

  return (
    <button
      type="button"
      data-state={visible ? 'open' : 'closed'}
      className={cn('jump-to-latest-pill', showCount && 'jump-to-latest-pill--count', showLive && 'jump-to-latest-pill--live')}
      onClick={onJump}
      aria-label={label}
      aria-hidden={!visible || undefined}
      inert={!visible}
      title={label}
    >
      <span className="jump-to-latest-pill__live">
        {showLive && <BreathingDot />}
      </span>
      {showCount && <span className="jump-to-latest-pill__count">{newCount}</span>}
      <ArrowDown className="h-4 w-4" />
    </button>
  );
}
