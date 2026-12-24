import { EnabledToggle } from '@/components/mcp/McpPrimitives';
import { cn } from '@/lib/utils';

/** One labelled switch of a side column's list, its description under it. */
export function SwitchRow({
  label,
  desc,
  enabled,
  disabled,
  locked = false,
  onToggle,
}: {
  label: string;
  desc: React.ReactNode;
  enabled: boolean;
  disabled: boolean;
  /** Held in place by a setting elsewhere, so it is drawn as unavailable,
   *  which a switch merely waiting on a write is not. */
  locked?: boolean;
  onToggle: () => void;
}) {
  return (
    <li className="flex items-start justify-between gap-3">
      <div className="min-w-0">
        <p className="text-xs font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {label}
        </p>
        <p className="text-[0.6875rem] mt-0.5" style={{ color: 'var(--color-text-tertiary)' }}>
          {desc}
        </p>
      </div>
      <div className={cn('shrink-0 pt-0.5', locked && 'opacity-50')}>
        <EnabledToggle enabled={enabled} name={label} disabled={disabled} onToggle={onToggle} />
      </div>
    </li>
  );
}
