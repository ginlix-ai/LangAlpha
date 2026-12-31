/**
 * Which computer something goes to: the chosen one with its facts, and the
 * rest a press away. One height however many computers there are, so the
 * dialog around it neither scrolls nor changes size with the list.
 */
import { Text } from 'react-aria-components';

import { Select, SelectItem, SelectListBox, SelectPopover, SelectTrigger, SelectValue } from '@/components/ui/aria-select';
import { Label } from '@/components/ui/field';

import type { RadioCardOption } from './radioCardGroup';

interface ComputerSelectProps {
  options: RadioCardOption<string>[];
  value: string | null;
  onChange: (value: string) => void;
  label: string;
  disabled?: boolean;
}

export function ComputerSelect({ options, value, onChange, label, disabled }: ComputerSelectProps) {
  // With none to choose, the first says why.
  const chosen = options.find((o) => o.value === value) ?? options[0];
  return (
    <Select
      selectedKey={value}
      onSelectionChange={(key) => { if (key !== null) onChange(String(key)); }}
      disabledKeys={options.filter((o) => o.disabled).map((o) => o.value)}
      isDisabled={disabled}
      className="flex min-w-0 flex-col gap-1.5"
    >
      <Label className="text-xs font-medium text-(--color-text-secondary)">{label}</Label>
      <SelectTrigger className="h-[62px] gap-3 rounded-lg px-3">
        <SelectValue className="line-clamp-none min-w-0 flex-1">{chosen && <Facts option={chosen} />}</SelectValue>
      </SelectTrigger>
      <SelectPopover className="w-(--trigger-width)">
        <SelectListBox>
          {options.map((o) => (
            <SelectItem key={o.value} id={o.value} textValue={o.title}><Facts option={o} /></SelectItem>
          ))}
        </SelectListBox>
      </SelectPopover>
    </Select>
  );
}

function Facts({ option: { title, note, facts = [] } }: { option: RadioCardOption<string> }) {
  return (
    <span className="flex min-w-0 flex-1 flex-col gap-0.5">
      <span className="flex min-w-0 items-baseline gap-2">
        <Text slot="label" className="min-w-0 flex-1 truncate font-medium text-(--color-text-primary)">{title}</Text>
        {note && <span className="shrink-0 text-xs text-(--color-text-tertiary)">{note}</span>}
      </span>
      <Text slot="description" className="truncate text-xs tabular-nums text-(--color-text-tertiary)">{facts.join(' · ')}</Text>
    </span>
  );
}
