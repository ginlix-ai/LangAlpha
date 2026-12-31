import { useId, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Disclosure } from '@/components/ui/Disclosure';
import { FoldArrow } from '@/components/ui/fold-arrow';
import { EnabledToggle, ListEmpty } from '@/components/mcp/McpPrimitives';
import { GroupToggle } from './GroupToggle';

/**
 * What a workspace uses, grouped by where it came from: the list both tabs of
 * Workspace settings draw. A group folds and carries one switch for all it
 * holds; a row says its name, what it is for, and nothing of its state unless
 * there is something to do about it.
 */

export interface SettingItem {
  key: string;
  name: string;
  description: string;
  enabled: boolean;
  /** Off for the whole account, or not this workspace's to switch. */
  locked: boolean;
  /** Opens its own page on Plugins; absent where it has none. */
  onOpen?: () => void;
  tags?: ReactNode;
  /** Said in place of the description, while it is the more useful line. */
  note?: string | null;
  /** Why it does not work, in the server's words. */
  trouble?: string | null;
  /** What the user has to do for it, beside the switch. */
  action?: ReactNode;
  menu?: ReactNode;
  /** A question its menu raised, under the row it is about. */
  confirm?: ReactNode;
}

export interface SettingGroup {
  key: string;
  title: string;
  items: SettingItem[];
}

/** A group with more rows than this starts folded. */
const OPEN_ROWS = 5;

function matches(item: SettingItem, find: string) {
  return item.name.toLowerCase().includes(find) || item.description.toLowerCase().includes(find);
}

export function SettingList({
  groups,
  query,
  empty,
  onSet,
}: {
  groups: SettingGroup[];
  query: string;
  empty: string;
  /** Switches rows on or off here, and resolves once the list says so. */
  onSet: (items: SettingItem[], enabled: boolean) => Promise<void>;
}) {
  const { t } = useTranslation();
  const [flipped, setFlipped] = useState<ReadonlyMap<string, boolean>>(new Map());
  // Shown as asked from the click until the list has caught up or refused.
  const [asked, setAsked] = useState<ReadonlyMap<string, boolean>>(new Map());
  const find = query.trim().toLowerCase();

  async function set(items: SettingItem[], enabled: boolean) {
    const keys = items.map((item) => item.key);
    setAsked((now) => new Map([...now, ...keys.map((key) => [key, enabled] as const)]));
    try {
      await onSet(items, enabled);
    } finally {
      setAsked((now) => new Map([...now].filter(([key]) => !keys.includes(key))));
    }
  }

  if (groups.length === 0) return <ListEmpty>{empty}</ListEmpty>;
  const shown = groups
    .map((group) => ({
      ...group,
      rows:
        !find || group.title.toLowerCase().includes(find)
          ? group.items
          : group.items.filter((item) => matches(item, find)),
    }))
    .filter((group) => group.rows.length > 0);
  if (shown.length === 0) return <ListEmpty>{t('plugins:workspaceSettings.noMatch')}</ListEmpty>;

  return (
    <div>
      {shown.map((group) => (
        <Group
          key={group.key}
          group={group}
          rows={group.rows}
          asked={asked}
          open={!!find || (flipped.get(group.key) ?? group.items.length <= OPEN_ROWS)}
          // A search shows what it found, and part of a group is not the group.
          searching={!!find}
          onFlip={(open) => setFlipped((now) => new Map(now).set(group.key, open))}
          onSet={set}
        />
      ))}
    </div>
  );
}

function Group({
  group,
  rows,
  asked,
  open,
  searching,
  onFlip,
  onSet,
}: {
  group: SettingGroup;
  rows: SettingItem[];
  asked: ReadonlyMap<string, boolean>;
  open: boolean;
  searching: boolean;
  onFlip: (open: boolean) => void;
  onSet: (items: SettingItem[], enabled: boolean) => Promise<void>;
}) {
  const { t } = useTranslation();
  const bodyId = useId();
  const isOn = (item: SettingItem) => asked.get(item.key) ?? item.enabled;
  const total = group.items.length;
  const on = group.items.filter(isOn).length;
  const free = group.items.filter((item) => !item.locked);
  const freeOn = free.filter(isOn).length;

  return (
    <section className="wss-group">
      <div className="wss-group-head">
        <h3>
          <button
            type="button"
            aria-expanded={open}
            aria-controls={bodyId}
            disabled={searching}
            onClick={() => onFlip(!open)}
          >
            <FoldArrow open={open} className="text-(--color-text-tertiary)" />
            <span className="truncate">{group.title}</span>
            <span className="wss-count">
              {on === total
                ? total
                : t('plugins:workspaceSettings.someOn', { on, total })}
            </span>
          </button>
        </h3>
        {!searching && free.length > 0 && (
          <GroupToggle
            state={freeOn === 0 ? 'off' : freeOn === free.length ? 'on' : 'some'}
            name={group.title}
            disabled={free.some((item) => asked.has(item.key))}
            onToggle={(enabled) => void onSet(free.filter((item) => isOn(item) !== enabled), enabled)}
          />
        )}
      </div>
      <Disclosure open={open} id={bodyId}>
        <ul className="wss-rows">
          {rows.map((item) => (
            <Row
              key={item.key}
              item={item}
              enabled={isOn(item)}
              busy={asked.has(item.key)}
              onSet={(enabled) => void onSet([item], enabled)}
            />
          ))}
        </ul>
      </Disclosure>
    </section>
  );
}

function Row({
  item,
  enabled,
  busy,
  onSet,
}: {
  item: SettingItem;
  enabled: boolean;
  busy: boolean;
  onSet: (enabled: boolean) => void;
}) {
  const line = item.note ?? item.description;
  return (
    <li data-testid={`setting-${item.name}`}>
      <div className="wss-row">
        <div className="wss-row-main">
          <div className="wss-row-name">
            {item.onOpen ? (
              <button type="button" className="tap-target" onClick={item.onOpen}>{item.name}</button>
            ) : (
              <span>{item.name}</span>
            )}
            {item.tags}
          </div>
          {line && <p className="wss-row-line" title={line}>{line}</p>}
          {item.trouble && <p className="wss-row-trouble">{item.trouble}</p>}
        </div>
        {item.action}
        {item.menu}
        <EnabledToggle
          enabled={enabled}
          name={item.name}
          disabled={busy || item.locked}
          onToggle={() => onSet(!enabled)}
        />
      </div>
      {item.confirm}
    </li>
  );
}
