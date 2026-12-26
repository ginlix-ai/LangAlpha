import { useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { House } from 'lucide-react';
import { CheckboxChoice, RadioChoice } from '@/components/ui/choice';
import { useSaveReach, type ReachKind } from '../hooks/useSaveReach';
import { reachChange, reachOrder, savedReach, withNewlyListed, type ReachDraft } from '../utils/reachDraft';
import type { ScopeOff } from '../utils/scopeOff';
import type { ScopeWorkspace } from './ScopeControl';
import { PageButton } from './pluginsPage/parts';
import './workspaceReach.css';

/** Past this many the list scrolls, inside a box that ends half way down a
 *  row, and offers a search. */
const ROWS_SHOWN = 8;

/**
 * Which workspaces a connector or a skill is on in, on its own page. The
 * choice sits open and is saved in one step: a list of switches that each
 * wrote on click made picking three of forty workspaces forty round trips.
 */
export function WorkspaceReach({
  kind,
  name,
  label = name,
  workspaces,
  home,
  loading = false,
  disabledWorkspaceIds = [],
  newWorkspacesOn,
  off,
  hasSwitch = true,
  note,
}: {
  kind: ReachKind;
  name: string;
  /** What the page calls it, where that is not its name. */
  label?: string;
  workspaces: ScopeWorkspace[];
  /** Home, where the row can be switched off there. */
  home?: ScopeWorkspace;
  loading?: boolean;
  disabledWorkspaceIds?: string[];
  /** Undefined from a server that cannot set it. */
  newWorkspacesOn?: boolean;
  /** Off for the whole account, where no workspace has a say. */
  off: ScopeOff;
  /** Whether the page has a switch for the whole account. Without one, an empty
   *  list is the only way to turn the row off. */
  hasSwitch?: boolean;
  note?: ReactNode;
}) {
  const { t } = useTranslation();
  const titleId = useId();
  const group = useId();
  const choicesRef = useRef<HTMLFieldSetElement>(null);
  const { saving, save } = useSaveReach(kind, name);
  /** Null shows what is saved. */
  const [draft, setDraft] = useState<ReachDraft | null>(null);
  /** The workspaces that were listed when the draft was last changed. */
  const [seen, setSeen] = useState<ReadonlySet<string>>(new Set());
  const [query, setQuery] = useState('');
  const [saved, setSaved] = useState(false);

  // A count taken before the list arrives would read as no workspaces.
  if (loading) return null;

  const listed = home ? [home, ...workspaces] : workspaces;
  const now = savedReach(listed, disabledWorkspaceIds, newWorkspacesOn);
  const shown = draft ? withNewlyListed(draft, seen, now) : now;
  const change = reachChange(shown, listed, disabledWorkspaceIds, newWorkspacesOn);
  const dirty = draft !== null && (change.toggles.length > 0 || change.newWorkspaces !== null);
  const canSetNew = newWorkspacesOn !== undefined;
  const pickedCount = listed.filter((w) => shown.picked.has(w.id)).length;
  // On nowhere is what the page's own switch is for.
  const nowhere =
    hasSwitch &&
    shown.mode === 'some' &&
    listed.length > 0 &&
    pickedCount === 0 &&
    !(canSetNew && shown.newWorkspaces);

  const many = listed.length > ROWS_SHOWN;
  const find = many ? query.trim().toLowerCase() : '';
  const rows = reachOrder(listed, now, home?.id).filter((w) => w.name.toLowerCase().includes(find));

  function edit(next: ReachDraft) {
    setDraft(next);
    setSeen(new Set(listed.map((w) => w.id)));
    setSaved(false);
  }
  function settle() {
    setDraft(null);
    setQuery('');
    // The buttons go with the draft, so focus returns to the choice they were
    // for rather than to the top of the page.
    choicesRef.current
      ?.querySelector<HTMLInputElement>('input[type="radio"]:checked')
      ?.focus({ preventScroll: true });
  }
  function pickSome() {
    // From everywhere, the list starts empty: a few of many is what is asked
    // for, and Select all is there for leaving out a few.
    const from = draft ? shown : (now.mode === 'some' ? now : { picked: new Set<string>(), newWorkspaces: !canSetNew });
    edit({ ...from, mode: 'some' });
  }
  function pick(ids: readonly string[], on: boolean) {
    const picked = new Set(shown.picked);
    for (const id of ids) {
      if (on) picked.add(id);
      else picked.delete(id);
    }
    edit({ ...shown, picked });
  }
  async function commit() {
    if (await save(change)) {
      settle();
      setSaved(true);
    }
  }

  const summary = off
    ? t('plugins:reach.off')
    : shown.mode === 'all'
      ? t('plugins:reach.all')
      : t('plugins:reach.count', { picked: pickedCount, total: listed.length });

  return (
    <section className="detail-aside-block reach" aria-labelledby={titleId}>
      <h3 className="has-side">
        <span id={titleId}>{t('plugins:reach.title')}</span>
        <span className="detail-aside-side" data-testid="reach-summary">{summary}</span>
      </h3>
      {off ? (
        <p className="reach-note">
          {off === 'plugin' ? t('plugins:scope.pluginOffHint') : t('plugins:reach.offHint', { name: label })}
        </p>
      ) : (
        <>
          <fieldset ref={choicesRef} className="reach-choices" disabled={saving}>
            <legend className="sr-only">{t('plugins:reach.legend', { name: label })}</legend>
            <RadioChoice
              name={group}
              value="all"
              size="md"
              checked={shown.mode === 'all'}
              disabled={saving}
              onSelect={() => edit({ ...shown, mode: 'all' })}
              className="reach-choice"
              markClassName="reach-mark"
            >
              <span>
                {t('plugins:scope.allWorkspaces')}
                <span className="reach-sub">{t('plugins:reach.allSub')}</span>
              </span>
            </RadioChoice>
            <RadioChoice
              name={group}
              value="some"
              size="md"
              checked={shown.mode === 'some'}
              disabled={saving}
              onSelect={pickSome}
              className="reach-choice"
              markClassName="reach-mark"
            >
              <span>{t('plugins:reach.some')}</span>
            </RadioChoice>
          </fieldset>

          {shown.mode === 'some' && (
            <div className="reach-list">
              {many && (
                <>
                  <input
                    type="search"
                    className="reach-search"
                    value={query}
                    placeholder={t('plugins:reach.find')}
                    aria-label={t('plugins:reach.find')}
                    onChange={(e) => setQuery(e.target.value)}
                  />
                  <p className="reach-sub" role="status">
                    {find ? t('plugins:reach.matches', { count: rows.length }) : t('plugins:reach.order')}
                  </p>
                </>
              )}
              {rows.length > 0 && (
                <div
                  role="group"
                  aria-label={t('plugins:reach.title')}
                  className={many ? 'reach-rows is-scrolling' : 'reach-rows'}
                >
                  {rows.map((w) => (
                    <CheckboxChoice
                      key={w.id}
                      size="md"
                      checked={shown.picked.has(w.id)}
                      disabled={saving}
                      onCheckedChange={(on) => pick([w.id], on)}
                      className="reach-row"
                    >
                      {w === home && <House className="h-3.5 w-3.5 shrink-0" aria-hidden />}
                      <span className="truncate" title={w.name}>{w.name}</span>
                    </CheckboxChoice>
                  ))}
                </div>
              )}
              {find && rows.length === 0 && <p className="reach-note">{t('plugins:reach.noMatch')}</p>}
              {rows.length > 1 && (
                <div className="reach-links">
                  <button type="button" disabled={saving} onClick={() => pick(rows.map((w) => w.id), true)}>
                    {find ? t('plugins:reach.selectMatches') : t('plugins:reach.selectAll')}
                  </button>
                  <button type="button" disabled={saving} onClick={() => pick(rows.map((w) => w.id), false)}>
                    {find ? t('plugins:reach.clearMatches') : t('plugins:reach.clear')}
                  </button>
                </div>
              )}
              {canSetNew && (
                <CheckboxChoice
                  size="md"
                  checked={shown.newWorkspaces}
                  disabled={saving}
                  onCheckedChange={(on) => edit({ ...shown, newWorkspaces: on })}
                  className="reach-row reach-new"
                >
                  <span>{t('plugins:reach.newWorkspaces')}</span>
                </CheckboxChoice>
              )}
            </div>
          )}

          {dirty && (
            <div className="reach-actions">
              <PageButton variant="primary" disabled={nowhere || saving} onClick={() => void commit()}>
                {saving ? t('common.saving') : t('common.save')}
              </PageButton>
              <PageButton disabled={saving} onClick={settle}>{t('common.cancel')}</PageButton>
            </div>
          )}
          <p className="reach-note" role="status">
            {dirty && nowhere ? t('plugins:reach.pickOne') : saved ? t('plugins:reach.saved') : null}
          </p>
        </>
      )}
      {note && <p className="reach-note">{note}</p>}
    </section>
  );
}
