/**
 * The Desktop app section's list rows: a row whose control is a list, and the
 * panel's sections as rows, dragged into order (`SortableArea`).
 */
import { useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { GripVertical } from 'lucide-react';
import { arrayMove } from '@dnd-kit/sortable';
import type { UniqueIdentifier } from '@dnd-kit/core';
import { CheckboxChoice } from '@/components/ui/choice';
import { SortableArea, useSortableItem } from '@/components/ui/sortable';
import type { PanelSectionId } from '@/lib/desktop';
import { sectionLabelKey } from '@/lib/desktopSettings';
import { useServerPacks } from '@/hooks/useServerPacks';
import { cn } from '@/lib/utils';
import { SettingRow } from '../components/SettingsLayout';

/** A row whose control is a list, named by the row's label. */
export function ListRow({ id, label, description, children }: {
  id?: string;
  label: string;
  description?: string;
  children: (labelledBy: string) => ReactNode;
}) {
  const labelId = useId();
  return (
    <SettingRow id={id} label={label} description={description} labelId={labelId}>
      {children(labelId)}
    </SettingRow>
  );
}


type PanelSection = { id: PanelSectionId; visible: boolean };

/**
 * The panel's sections in order, each with a box that shows or hides it. A
 * section nothing draws is not offered, and is written back where it was.
 */
export function SectionList({
  sections,
  onChange,
  labelledBy,
}: {
  sections: ReadonlyArray<PanelSection>;
  onChange: (sections: Array<PanelSection>) => void;
  labelledBy: string;
}) {
  const { t } = useTranslation();
  const packs = useServerPacks();
  const offered = sections.filter((s) => sectionLabelKey(s.id, packs) != null);
  const ids = offered.map((s) => s.id);
  const nameOf = (id: UniqueIdentifier) => t(sectionLabelKey(String(id), packs) ?? '');
  const writeBack = (next: PanelSection[]) => {
    let at = 0;
    onChange(sections.map((s) => (sectionLabelKey(s.id, packs) != null ? next[at++] : s)));
  };
  return (
    <SortableArea ids={ids} nameOf={nameOf} column onMove={(from, to) => writeBack(arrayMove([...offered], from, to))}>
      <ul aria-labelledby={labelledBy} className="flex min-w-40 flex-col gap-0.5">
        {offered.map((section, index) => (
          <SectionRow
            key={section.id}
            id={section.id}
            name={nameOf(section.id)}
            visible={section.visible}
            onVisible={(visible) => writeBack(offered.map((s, i) => (i === index ? { ...s, visible } : s)))}
          />
        ))}
      </ul>
    </SortableArea>
  );
}

function SectionRow({ id, name, visible, onVisible }: {
  id: PanelSectionId;
  name: string;
  visible: boolean;
  onVisible: (visible: boolean) => void;
}) {
  const { isDragging, item, handle } = useSortableItem(id, name);
  return (
    <li
      {...item}
      data-testid={`desktop-section-${id}`}
      className={cn(
        'flex items-center gap-1 rounded-md bg-(--color-bg-card) py-0.5 pr-2',
        isDragging && 'relative z-10 shadow-md',
      )}
    >
      <span
        {...handle}
        className="rings-within flex h-7 w-6 shrink-0 cursor-grab touch-none items-center justify-center rounded-md text-(--color-text-quaternary) hover:text-(--color-text-secondary) active:cursor-grabbing"
      >
        <GripVertical className="h-4 w-4" aria-hidden="true" />
      </span>
      <CheckboxChoice checked={visible} onCheckedChange={onVisible} size="md" className="flex-1 items-center gap-2 rounded-md py-1 pl-0.5 text-[0.8125rem]">
        <span style={{ color: 'var(--color-text-primary)' }}>{name}</span>
      </CheckboxChoice>
    </li>
  );
}
