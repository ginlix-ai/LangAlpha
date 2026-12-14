/**
 * The names the New bot dialog offers: the first three, asked for when the
 * person leaves the description, and the others asked for after them, in a
 * style and after a note. Each ask takes a number; an answer to an older one
 * is dropped, so a late answer never clears a newer ask's busy state or puts
 * its names over the newer ones.
 */
import { useReducer, useRef } from 'react';
import { suggestBot } from '@/api/bots';
import { shownNames } from './draft';
import type { BotNameStyle, BotNameSuggestion, BotSuggestResponse } from '@/types/bots';

/** The usable names of an answer, at most three. */
export function picksOf(answer: BotSuggestResponse | null): BotNameSuggestion[] {
  return (answer?.suggestions ?? []).filter((s) => s?.name && s?.handle).slice(0, 3);
}

export type RedrawProblem = 'failed' | 'ranOut';

export interface NameSuggestions {
  /** The first names being asked for: a described bot waits on a model call
   *  and says so; one with no description gets names from a pool at once. */
  first: 'described' | 'learns' | null;
  /** The description the names on show were made for ('' for none), so going
   *  back and on again without a change keeps them. */
  madeFor: string | null;
  shown: BotNameSuggestion[];
  /** Every name shown since the dialog opened, newest last: other names never
   *  repeat one, and a name typed to match one takes its checked handle. */
  seen: BotNameSuggestion[];
  redrawing: boolean;
  /** The names on show came from a redraw, so none of them takes focus. */
  redrawn: boolean;
  problem: RedrawProblem | null;
  style: BotNameStyle | null;
  note: string;
  /** The panel with the styles and the note is open; its note is sent only
   *  while it is. */
  tuning: boolean;
}

export const NO_SUGGESTIONS: NameSuggestions = {
  first: null, madeFor: null, shown: [], seen: [], redrawing: false, redrawn: false,
  problem: null, style: null, note: '', tuning: false,
};

export type NameSuggestionsAction =
  | { type: 'firstAsked'; kind: 'described' | 'learns' }
  | { type: 'firstAnswered'; fresh: boolean; madeFor: string; picks: BotNameSuggestion[] }
  | { type: 'redrawAsked' }
  | { type: 'redrawAnswered'; fresh: boolean; picks: BotNameSuggestion[]; problem: RedrawProblem }
  | { type: 'style'; style: BotNameStyle | null }
  | { type: 'note'; note: string }
  | { type: 'tuning'; open: boolean };

export function nameSuggestionsReducer(state: NameSuggestions, action: NameSuggestionsAction): NameSuggestions {
  switch (action.type) {
    case 'firstAsked':
      return { ...state, first: action.kind, redrawing: false, problem: null };
    case 'firstAnswered':
      // Only one first ask runs at a time (the description step is shut
      // while it does), so its busy state ends with its answer either way.
      if (!action.fresh) return { ...state, first: null };
      return {
        ...state,
        first: null,
        madeFor: action.madeFor,
        shown: action.picks,
        seen: [...state.seen, ...action.picks],
        redrawn: false,
      };
    case 'redrawAsked':
      return { ...state, redrawing: true, problem: null };
    case 'redrawAnswered':
      // A newer ask owns the busy state and the names on show.
      if (!action.fresh) return state;
      if (action.picks.length === 0) return { ...state, redrawing: false, problem: action.problem };
      return { ...state, redrawing: false, shown: action.picks, seen: [...state.seen, ...action.picks], redrawn: true };
    case 'style':
      return { ...state, style: action.style };
    case 'note':
      return { ...state, note: action.note };
    case 'tuning':
      return { ...state, tuning: action.open };
  }
}

/**
 * The names and the asks for them. `description` is what other names are
 * asked about: null for a bot that works out what it is for.
 */
export function useNameSuggestions(description: string | null) {
  const [state, dispatch] = useReducer(nameSuggestionsReducer, NO_SUGGESTIONS);
  const asked = useRef(0);

  /** The first names for a description (null for none). Resolves to what
   *  came back (no names when the ask failed), or null when a newer ask
   *  overtook it. */
  const askFirst = async (about: string | null): Promise<{ picks: BotNameSuggestion[]; workspaceId: string | null } | null> => {
    const ask = ++asked.current;
    dispatch({ type: 'firstAsked', kind: about ? 'described' : 'learns' });
    // No suggestions is a form with empty fields, not an error: the person
    // names it themselves.
    const answer = await suggestBot(about).catch(() => null);
    const fresh = ask === asked.current;
    const picks = picksOf(answer);
    dispatch({ type: 'firstAnswered', fresh, madeFor: about ?? '', picks });
    return fresh ? { picks, workspaceId: answer?.workspace_id ?? null } : null;
  };

  /** Three names unlike any shown so far, in the style picked and after the
   *  note while its panel is open. The names on show stay until others come. */
  const redraw = async (style: BotNameStyle | null = state.style) => {
    const ask = ++asked.current;
    const note = state.tuning ? state.note.trim() : '';
    dispatch({ type: 'redrawAsked' });
    const answer = await suggestBot(description, { note, style, avoid: shownNames(state.seen) }).catch(() => null);
    dispatch({
      type: 'redrawAnswered',
      fresh: ask === asked.current,
      picks: picksOf(answer),
      // A draw from a fixed list that came back empty has run out of names;
      // anything else failed.
      problem: answer && !description && !note ? 'ranOut' : 'failed',
    });
  };

  /** A style asks at once and stays picked; tapped again, it is cleared and
   *  the names on show stay. */
  const toggleStyle = (style: BotNameStyle) => {
    if (state.style === style) {
      dispatch({ type: 'style', style: null });
      return;
    }
    dispatch({ type: 'style', style });
    void redraw(style);
  };

  return {
    state,
    askFirst,
    redraw,
    toggleStyle,
    setNote: (note: string) => dispatch({ type: 'note', note }),
    setTuning: (open: boolean) => dispatch({ type: 'tuning', open }),
  };
}

export type NameSuggestionsApi = ReturnType<typeof useNameSuggestions>;
