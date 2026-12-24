/**
 * A workspace pick for a bot: where it lives, or where it hands work. The
 * first option names what no workspace means there ("All workspaces",
 * "Whichever fits"). The same select its settings page has always used.
 */
import { Select } from '@/components/ui/select';
import { useBotWorkspaces } from '@/hooks/useBots';

export function BotWorkspaceSelect({ id, value, onChange, noneLabel, missingLabel, disabled, describedBy }: {
  id?: string;
  value: string | null;
  onChange: (workspaceId: string | null) => void;
  /** The empty option's words. */
  noneLabel: string;
  /** A workspace the first page of the list does not hold still shows, as this. */
  missingLabel: string;
  disabled?: boolean;
  describedBy?: string;
}) {
  const workspaces = useBotWorkspaces();
  const current = value ?? '';
  const missing = !!current && !workspaces.some((w) => w.workspace_id === current);
  return (
    <Select
      id={id}
      value={current}
      disabled={disabled}
      aria-describedby={describedBy}
      onChange={(e) => onChange(e.target.value || null)}
    >
      <option value="">{noneLabel}</option>
      {missing && <option value={current}>{missingLabel}</option>}
      {workspaces.map((w) => (
        <option key={w.workspace_id} value={w.workspace_id}>{w.name}</option>
      ))}
    </Select>
  );
}
