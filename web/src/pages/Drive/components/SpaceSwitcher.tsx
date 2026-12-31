import { createElement } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, ChevronDown, LibraryBig } from 'lucide-react';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { spaceLink } from '@/hooks/useDrive';
import { isKnowledgeBase, type DriveSpace } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { SPACE_GLYPHS, spaceLabel, spaceName } from '../driveSpaces';

/** The chosen row's check. Off, it keeps its place, so the rows' names line up. */
function Mark({ on }: { on: boolean }) {
  return <Check className="h-3.5 w-3.5 shrink-0" style={{ opacity: on ? 1 : 0 }} aria-hidden="true" />;
}

function SpaceGlyph({ space, className }: { space: DriveSpace; className?: string }) {
  return createElement(isKnowledgeBase(space) ? LibraryBig : SPACE_GLYPHS[space.kind], { className, 'aria-hidden': true });
}

function SpaceItem({ space, label, hint, on }: { space: DriveSpace; label: string; hint?: string; on: boolean }) {
  const knowledge = isKnowledgeBase(space);
  const Glyph = knowledge ? LibraryBig : SPACE_GLYPHS[space.kind];
  return (
    <DropdownMenuRadioItem
      value={space.id}
      className={hint ? 'items-start' : undefined}
      data-testid={knowledge ? `drive-space-knowledge-${space.kind}` : `drive-space-${space.kind}`}
    >
      <Glyph className={hint ? 'mt-0.5 h-3.5 w-3.5 shrink-0' : 'h-3.5 w-3.5 shrink-0'} aria-hidden="true" />
      <span className="min-w-0 flex-1">
        <span className="block truncate">{label}</span>
        {hint && <span className="block truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{hint}</span>}
      </span>
      <Mark on={on} />
    </DropdownMenuRadioItem>
  );
}

/**
 * Every space the person reaches, as a menu's radio rows: their own first,
 * then under the organization's name its space, which everyone there
 * shares, and each of their teams, and where `bases` are given, the
 * knowledge bases they read. The space menu and the move and copy dialog's
 * space choice both list them so; only the Drive page's menu has the bases,
 * since nothing is moved into one and the chat's panel keeps to files.
 */
function SpaceRadioItems({ spaces, bases = [], value, orgName, onPick }: {
  spaces: readonly DriveSpace[];
  bases?: readonly DriveSpace[];
  /** The chosen space's id. */
  value: string;
  orgName: string;
  onPick: (space: DriveSpace) => void;
}) {
  const { t } = useTranslation();
  const hasOrg = spaces.some((s) => s.kind === 'org');
  const own = spaces.filter((s) => s.kind === 'personal');
  const shared = spaces.filter((s) => s.kind !== 'personal');
  const pick = (id: string) => {
    const to = spaces.find((s) => s.id === id) ?? bases.find((s) => s.id === id);
    if (to) onPick(to);
  };
  return (
    <DropdownMenuRadioGroup value={value} onValueChange={pick} aria-label={t('drive:spaces.label')}>
      {own.map((s) => (
        <SpaceItem key={s.id} space={s} label={t('drive:spaces.personal')} on={s.id === value} />
      ))}
      {shared.length > 0 && (
        <>
          {own.length > 0 && <DropdownMenuSeparator />}
          {hasOrg && (
            <DropdownMenuLabel className="truncate text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>
              {orgName}
            </DropdownMenuLabel>
          )}
          {shared.map((s) => (
            <SpaceItem
              key={s.id}
              space={s}
              label={spaceLabel(t, s)}
              hint={s.kind === 'org' ? t('drive:spaces.everyoneAt', { org: orgName }) : undefined}
              on={s.id === value}
            />
          ))}
        </>
      )}
      {bases.length > 0 && (
        <>
          {spaces.length > 0 && <DropdownMenuSeparator />}
          <DropdownMenuLabel className="truncate text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('drive:spaces.knowledgeBases')}
          </DropdownMenuLabel>
          {bases.map((s) => (
            <SpaceItem key={s.id} space={s} label={spaceLabel(t, s)} on={s.id === value} />
          ))}
        </>
      )}
    </DropdownMenuRadioGroup>
  );
}

/**
 * A page title's space, and with more than one space to pick a menu of them
 * (`SpaceRadioItems`), as a drive switcher reads in other file apps.
 */
export function SpaceMenu({ spaces, bases = [], current, title, orgName, testid, onPick }: {
  spaces: readonly DriveSpace[];
  /** The knowledge bases, listed after the files spaces where the host offers them. */
  bases?: readonly DriveSpace[];
  current: DriveSpace;
  title: string;
  orgName: string;
  testid: string;
  onPick: (space: DriveSpace) => void;
}) {
  const { t } = useTranslation();
  // Its icon says which kind of space this is, a knowledge base as against the drive of the same name.
  const named = (
    <>
      <SpaceGlyph space={current} className="drive-space-glyph" />
      {isKnowledgeBase(current) && <span className="sr-only">{`${t('drive:spaces.knowledgeBase')} `}</span>}
      <span className="drive-space-name">{title}</span>
    </>
  );
  if (spaces.length + bases.length < 2) return <span className="drive-space-title">{named}</span>;
  return (
    <DropdownMenu modal={false}>
      <DropdownMenuTrigger asChild>
        <button type="button" className="drive-space-trigger tap-target" title={title} data-testid={testid}>
          {named}
          <ChevronDown className="drive-space-chevron" aria-hidden="true" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" className="min-w-52 max-w-72">
        <SpaceRadioItems
          spaces={spaces}
          bases={bases}
          value={current.id}
          orgName={orgName}
          onPick={(to) => { if (to.id !== current.id) onPick(to); }}
        />
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/**
 * The left pane's title: the space in view, and where the person may switch,
 * a menu of every files space they reach (`SpaceMenu`), and on the Drive page
 * the knowledge bases too. Picking one opens it at its root. With nothing to
 * switch to it is the Drive's title, as it always was.
 */
export function SpaceTitle() {
  const { here, go, host } = useDriveContext();
  const { space: current, spaces, title, orgName } = here;
  const bases = host === 'page' && current && !isKnowledgeBase(current) ? here.bases ?? [] : [];
  if (!spaces || !current || (!here.allows.switchSpace && bases.length === 0)) return <>{title}</>;
  return (
    <SpaceMenu
      spaces={spaces}
      bases={bases}
      current={current}
      title={title}
      orgName={orgName}
      testid="drive-space-switcher"
      onPick={(to) => go({ space: spaceLink(to) })}
    />
  );
}

/**
 * The move and copy dialog's space choice: the chosen space as a field, and
 * a menu of every space the person reaches (`SpaceRadioItems`).
 */
export function SpacePicker({ spaces, value, orgName, onPick }: {
  spaces: readonly DriveSpace[];
  value: DriveSpace;
  orgName: string;
  onPick: (space: DriveSpace) => void;
}) {
  const { t } = useTranslation();
  const Glyph = SPACE_GLYPHS[value.kind];
  const name = spaceName(t, value);
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          className="drive-place-space tap-target"
          aria-label={`${t('drive:place.space')}: ${name}`}
          data-testid="drive-place-space"
        >
          <Glyph className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} aria-hidden="true" />
          <span className="min-w-0 flex-1 truncate text-left">{name}</span>
          <ChevronDown className="h-4 w-4 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} aria-hidden="true" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" className="min-w-52 max-w-72">
        <SpaceRadioItems spaces={spaces} value={value.id} orgName={orgName} onPick={onPick} />
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
