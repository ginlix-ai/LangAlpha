import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { TradingLevelAgreedOn, TradingLevelName } from '@/components/trading/TradingLevelText';
import { RadioChoice } from '@/components/ui/choice';
import { useTradingPermissionChoice } from '@/hooks/useTradingPermissionChoice';
import { TRADING_LEVELS, TRADING_LEVEL_INFO, TRADING_PERMISSION_ANCHOR } from '@/lib/tradingPermission';
import { cn } from '@/lib/utils';
import type { TradingLevel, TradingMoney } from '@/types/api';
import { useRule } from '@/hooks/useAccount';
import { RULE } from '@/lib/accountRules';
import { RuleNote } from '@/components/organization/RuleRow';

/**
 * The user's trading permission: how far the agent may go with orders at their
 * brokerages, with real money and in a simulated account. What a pick does, and
 * the agreement behind the two live levels that skip approval, is
 * `useTradingPermissionChoice`'s; this draws it for Settings.
 */
export function TradingPermissionSection() {
  const { t } = useTranslation();
  const headingId = useId();
  const descId = useId();
  const groupName = useId();
  const { permission, shown, shownPaper, saving, agreedDate, select, dialog } = useTradingPermissionChoice();
  const loaded = permission.data !== undefined;
  // Under a rule against trading no level places an order, so none is offered.
  const trading = useRule(RULE.trading);
  const tradingOff = !trading.allowed;

  return (
    <section aria-labelledby={headingId} className="space-y-2">
      <div className="mx-0.5">
        <div className="flex items-baseline justify-between gap-3">
          <h2 id={headingId} className="settings-group-title open-style:label-voice">
            {t('settings:tradingPermission.title')}
          </h2>
          {saving && (
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('common.saving')}
            </span>
          )}
        </div>
        <p id={descId} className="settings-group-desc">
          {t('settings:tradingPermission.desc')}
        </p>
      </div>

      {/* Also over cards already drawn: a reread after a save whose answer was
          lost keeps the old level on screen, and the save may have landed. */}
      {permission.isError && (
        <div className="flex items-center gap-2 text-xs">
          <span style={{ color: 'var(--color-loss)' }}>{t('settings:tradingPermission.loadFailed')}</span>
          <button
            type="button"
            onClick={() => void permission.refetch()}
            className="underline underline-offset-2"
            style={{ color: 'var(--color-text-secondary)' }}
          >
            {t('common.retry')}
          </button>
        </div>
      )}

      {permission.isLoading && (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('common.loading')}</p>
      )}

      {tradingOff && (
        <RuleNote>{t('org:organization.trading.off', { who: trading.who.start })}</RuleNote>
      )}

      {loaded && !tradingOff && (
        // The anchor is on the levels, which draw once the permission has
        // loaded: a link or a search lands on them, not on an empty section.
        <div id={TRADING_PERMISSION_ANCHOR} className="settings-card settings-levels">
          <div className={cn(ROW, 'pt-2.5')} aria-hidden="true">
            <span />
            <span id={`${groupName}-live`} className={COLUMN}>{t('settings:tradingPermission.live')}</span>
            {shownPaper && <span id={`${groupName}-paper`} className={COLUMN}>{t('settings:tradingPermission.paper')}</span>}
          </div>
          {TRADING_LEVELS.map((level) => (
            <LevelRow
              key={level}
              name={groupName}
              level={level}
              live={shown === level}
              paper={shownPaper && shownPaper === level}
              agreedDate={agreedDate}
              onSelect={select}
            />
          ))}
        </div>
      )}

      {dialog}
    </section>
  );
}

/** A level's words, then a column for each kind of money. */
const ROW = 'grid grid-flow-col grid-cols-[minmax(0,1fr)] auto-cols-[3.75rem] pl-4 pr-1';
const COLUMN = 'pb-1.5 text-center text-xs font-medium text-(--color-text-secondary)';

/**
 * One level across both kinds of money. The two marks of a row belong to
 * different groups, a radio group a column, so each is named by its column and
 * its level, and the arrow keys walk down the column they are in.
 */
function LevelRow({
  name,
  level,
  live,
  paper,
  agreedDate,
  onSelect,
}: {
  name: string;
  level: TradingLevel;
  live: boolean;
  /** Undefined on a server that keeps no paper level, whose column is not drawn. */
  paper: boolean | undefined;
  /** When the current agreement was accepted; drawn only under the live level
   *  that needed it. */
  agreedDate: string | null;
  onSelect: (level: TradingLevel, money: TradingMoney) => void;
}) {
  const { t } = useTranslation();
  const labelId = useId();
  const descId = useId();
  const info = TRADING_LEVEL_INFO[level];
  const mark = (money: TradingMoney, checked: boolean) => (
    <RadioChoice
      name={`${name}-${money}`}
      value={level}
      checked={checked}
      onSelect={(picked) => onSelect(picked, money)}
      aria-labelledby={`${name}-${money} ${labelId}`}
      aria-describedby={descId}
      size="md"
      className="items-center justify-center rounded-md transition-colors hover:bg-(--color-bg-hover)"
    >
      {null}
    </RadioChoice>
  );
  return (
    <div className={ROW}>
      <div className="min-w-0 py-2.5 pr-3">
        {/* No glyph per level here, so the warning is drawn on the name. */}
        <TradingLevelName level={level} id={labelId} flagWarning tagDefault={false} className="text-[0.8125rem] font-medium" />
        <span id={descId} className="mt-0.5 block text-xs leading-relaxed text-(--color-text-tertiary)">
          {t(info.descriptionKey)}
        </span>
        <TradingLevelAgreedOn level={level} chosen={live} agreedDate={agreedDate} className="text-(--color-text-quaternary)" />
      </div>
      {mark('live', live)}
      {paper !== undefined && mark('paper', paper)}
    </div>
  );
}
