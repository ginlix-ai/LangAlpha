import { useTranslation } from 'react-i18next';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { cn } from '@/lib/utils';
import type { McpServerBindingPatch, McpToolBinding, McpToolSummary } from '@/pages/ChatAgent/utils/api';
import type { ServerSwitchesProps } from '@/packs/slots/plugins';
import { useServerPacks } from '@/hooks/useServerPacks';
import { pluginPartsFor } from '../packParts';
import { SwitchRow } from './SwitchRow';
import { bindingOptions, permitsBinding } from './toolSelection';

/**
 * How a server's tools reach the model, and the row-wide switches a broker
 * gets on top of that. Precedence is the whole reason this is two surfaces:
 * a tool's own override beats the row preset, which beats the group default,
 * so the control that sets the override sits on the tool and the preset up
 * here says what the rest fall back to.
 */

/**
 * The row-wide switches. `binding_preset` has one non-null value, `computer_only`,
 * which sends everything the row is allowed to move through the computer;
 * null leaves each group's own default in force, and for a group that
 * supports direct calls that default is direct, so anything other than
 * `computer_only` reads as the switch being on. A tool the server pins, which for
 * an order tool is to direct, stays where it is under either setting, so
 * the switch names what it reaches rather than promising to move everything.
 *
 * The rows a pack adds under it (a broker's order gates) are orthogonal to
 * that one: they decide whether a call stops for the user, not where it runs.
 */
export function ToolAccessSwitches({ catalog, orderModes, busy, onPatch }: ServerSwitchesProps) {
  const { t } = useTranslation();
  const groupDefaults = catalog.binding_preset !== 'computer_only';
  const { serverSwitches } = pluginPartsFor(useServerPacks());
  return (
    <ul className="flex flex-col gap-3">
      <SwitchRow
        label={t('plugins:detail.groupDefaults')}
        desc={t('plugins:detail.groupDefaultsDesc')}
        enabled={groupDefaults}
        disabled={busy}
        onToggle={() => onPatch({ binding_preset: groupDefaults ? 'computer_only' : null })}
      />
      {serverSwitches.map(({ key, Switches }) => (
        <Switches key={key} catalog={catalog} orderModes={orderModes} busy={busy} onPatch={onPatch} />
      ))}
    </ul>
  );
}

/**
 * One tool's binding, as the compact control at the right edge of its row.
 * Writes the override every time: the server owns the precedence, so the
 * client does not guess what the row would fall back to. Reset is the one
 * way back, and it removes the key rather than writing a matching value.
 */
export function ToolBindingControl({
  tool,
  busy,
  error,
  onPatch,
}: {
  tool: McpToolSummary;
  busy: boolean;
  /** The server's refusal of the last change to this tool, verbatim. */
  error?: string | null;
  onPatch: (body: McpServerBindingPatch) => void;
}) {
  const { t } = useTranslation();
  const overridden = tool.binding_source === 'override';
  // A pinned tool (an order tool, which the server holds to direct) gets
  // a 422 for any other value. Say so on the row rather than let the user
  // find out by picking one. Which values it takes comes from `allowed`, not
  // from the pin: an absent list is an unrestricted tool, never a locked one.
  const pinned = tool.binding_source === 'policy';
  const value = tool.binding ?? 'computer';
  const { toolBadges } = pluginPartsFor(useServerPacks());

  // Only this tool travels. A stored key that is another spelling of the same
  // name is dropped server-side, which reads the map folded anyway, so the
  // page never has to carry the map to write one switch.
  function write(next: McpToolBinding) {
    onPatch({ tool_binding_set: { [tool.name]: next } });
  }
  function reset() {
    onPatch({ tool_binding_unset: [tool.name] });
  }

  return (
    <div className={cn('flex flex-col items-end gap-0.5 grow', pinned && 'pb-1')}>
      <div className="flex flex-wrap items-center justify-end gap-x-1.5 gap-y-0.5 max-w-full">
        {toolBadges.map(({ key, Badge }) => <Badge key={key} tool={tool} />)}
        {tool.approval && (
          <span
            className="text-[0.625rem]"
            title={t('plugins:detail.asksFirstTitle')}
            style={{ color: 'var(--color-text-quaternary)' }}
          >
            {t('plugins:detail.asksFirst')}
          </span>
        )}
        {overridden && (
          <>
            <span className="text-[0.625rem]" style={{ color: 'var(--color-text-quaternary)' }}>
              {t('plugins:detail.bindingCustom')}
            </span>
            <button
              type="button"
              disabled={busy}
              onClick={reset}
              aria-label={t('plugins:detail.bindingResetAria', { name: tool.name })}
              className="text-[0.625rem] hover:underline underline-offset-2 disabled:opacity-50"
              style={{ color: 'var(--color-text-tertiary)' }}
            >
              {t('plugins:detail.bindingReset')}
            </button>
          </>
        )}
        <SegmentedControl
          size="compact"
          value={value}
          label={t('plugins:detail.bindingAria', { name: tool.name })}
          disabled={busy}
          options={bindingOptions(t, (b) => permitsBinding(tool, b))}
          onChange={write}
        />
      </div>
      {/* Zero intrinsic width, full width once laid out: the note sits under the
          controls and wraps in the room the row has, instead of widening the
          control until the tool name is squeezed. */}
      {pinned && (
        <span
          className="text-[0.625rem] text-right w-0 min-w-full"
          style={{ color: 'var(--color-text-quaternary)' }}
        >
          {t('plugins:detail.bindingPinned')}
        </span>
      )}
      {error && (
        <span role="alert" className="text-[0.625rem] text-right w-0 min-w-full" style={{ color: 'var(--color-loss)' }}>
          {error}
        </span>
      )}
    </div>
  );
}
