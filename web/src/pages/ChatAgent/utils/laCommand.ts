/**
 * Reads a Bash call's `command` as the `la` (alias `langalpha`) invocation it
 * is, so the step can be named for what it did ("Deleted thread") instead of
 * by the model's own description. Exact or nothing: the command must be one
 * plain invocation, with no shell syntax that could change what runs, and its
 * words must parse under the CLI's own grammar and command table
 * (`laGrammar.generated`, written from the CLI). Anything else is null, and
 * the step keeps the generic rendering it always had.
 */
import {
  bind, LA_COMMANDS, LA_GLOBAL_FLAGS, LA_PROGRAMS, parse, select, workspaceRef, type Parsed, type WorkspaceRef,
} from './laGrammar.generated';

export type LaStepKind =
  | 'listWorkspaces' | 'createWorkspace' | 'archiveComputer' | 'deleteWorkspace'
  | 'listThreads' | 'showThread' | 'readThread' | 'startThread' | 'sendToThread'
  | 'followThread' | 'retryThread' | 'cancelThread' | 'archiveThread' | 'deleteThread'
  | 'listComputers' | 'listModels' | 'listAutomations'
  | 'listGroupChats' | 'readGroupChat' | 'listGroupChatMembers' | 'getGroupChatFiles'
  | 'listMessageTargets';

/** What the step acted on, as far as the command itself says. */
export type LaTarget =
  | { type: 'workspace'; ref: WorkspaceRef }
  | { type: 'thread'; id: string }
  | { type: 'groupChat'; handle: string };

export interface LaStep {
  kind: LaStepKind;
  target: LaTarget | null;
  /** A new workspace's description, as the command gave it. */
  description?: string;
}

export interface LaStepLabel {
  kind: LaStepKind;
  /** Which operand or flag names the step's object. */
  target?: { type: 'workspace' | 'thread' | 'workspaceName' | 'groupChat'; from: string };
}

/** The commands an agent runs to manage its workspaces and threads, by their
 *  words, and what each step reads as. A command left out renders generically. */
export const LA_STEP_LABELS: Readonly<Record<string, LaStepLabel>> = {
  'workspaces list': { kind: 'listWorkspaces' },
  'workspaces create': { kind: 'createWorkspace', target: { type: 'workspaceName', from: 'name' } },
  // The CLI archives the stopped workspace's computer, and every workspace on it.
  'workspaces archive': { kind: 'archiveComputer', target: { type: 'workspace', from: 'ws' } },
  'workspaces delete': { kind: 'deleteWorkspace', target: { type: 'workspace', from: 'ws' } },
  'threads list': { kind: 'listThreads', target: { type: 'workspace', from: 'workspace' } },
  'threads show': { kind: 'showThread', target: { type: 'thread', from: 'id' } },
  'threads output': { kind: 'readThread', target: { type: 'thread', from: 'id' } },
  'threads new': { kind: 'startThread', target: { type: 'workspace', from: 'workspace' } },
  'threads send': { kind: 'sendToThread', target: { type: 'thread', from: 'id' } },
  'threads follow': { kind: 'followThread', target: { type: 'thread', from: 'id' } },
  'threads retry': { kind: 'retryThread', target: { type: 'thread', from: 'id' } },
  'threads cancel': { kind: 'cancelThread', target: { type: 'thread', from: 'id' } },
  'threads archive': { kind: 'archiveThread', target: { type: 'thread', from: 'id' } },
  'threads delete': { kind: 'deleteThread', target: { type: 'thread', from: 'id' } },
  'computers list': { kind: 'listComputers' },
  'models list': { kind: 'listModels' },
  'automations list': { kind: 'listAutomations' },
  'groups list': { kind: 'listGroupChats' },
  'groups read': { kind: 'readGroupChat', target: { type: 'groupChat', from: 'chat' } },
  'groups members': { kind: 'listGroupChatMembers', target: { type: 'groupChat', from: 'chat' } },
  'groups get': { kind: 'getGroupChatFiles', target: { type: 'groupChat', from: 'message' } },
  'message targets': { kind: 'listMessageTargets' },
};

/** The binary by name, or by a plain path to it. */
function isProgram(word: string): boolean {
  return /^[A-Za-z0-9._/-]+$/.test(word) && LA_PROGRAMS.includes(word.slice(word.lastIndexOf('/') + 1));
}

/**
 * Splits a command into words under POSIX quoting, or null when anything in
 * it is shell syntax rather than a plain word: an operator, a redirection, an
 * expansion, a glob, a comment, or a command on another line.
 */
export function shellWords(command: string): string[] | null {
  const words: string[] = [];
  let word = '';
  let inWord = false;
  let i = 0;
  const n = command.length;
  while (i < n) {
    const c = command[i]!;
    if (c === ' ' || c === '\t') {
      if (inWord) words.push(word);
      word = '';
      inWord = false;
      i++;
      continue;
    }
    if (c === '\\') {
      if (i + 1 >= n) return null;
      const next = command[i + 1]!;
      i += 2;
      // A backslash before a newline joins the lines.
      if (next === '\n') continue;
      word += next;
      inWord = true;
      continue;
    }
    if (c === "'") {
      const end = command.indexOf("'", i + 1);
      if (end === -1) return null;
      word += command.slice(i + 1, end);
      inWord = true;
      i = end + 1;
      continue;
    }
    if (c === '"') {
      i++;
      let closed = false;
      while (i < n) {
        const d = command[i]!;
        if (d === '"') { closed = true; i++; break; }
        if (d === '$' || d === '`') return null;
        if (d === '\\' && i + 1 < n) {
          const next = command[i + 1]!;
          if (next === '\n') { i += 2; continue; }
          if (next === '"' || next === '\\' || next === '$' || next === '`') {
            word += next;
            i += 2;
            continue;
          }
        }
        word += d;
        i++;
      }
      if (!closed) return null;
      inWord = true;
      continue;
    }
    // A comment starts only at a word's start; a tilde expands there and
    // after an `=`, so it is refused anywhere.
    if (c === '#' && !inWord) return null;
    if ('\n\r|&;<>()$`*?[]{}!~'.includes(c)) return null;
    word += c;
    inWord = true;
    i++;
  }
  if (inWord) words.push(word);
  return words;
}

/** The `la` step a Bash command runs, or null when it is anything else. */
export function parseLaCommand(command: string): LaStep | null {
  const words = shellWords(command.trim());
  if (!words || words.length === 0 || !isProgram(words[0]!)) return null;
  try {
    const { command: spec, rest } = select(LA_COMMANDS, LA_GLOBAL_FLAGS, words.slice(1));
    const label = spec && LA_STEP_LABELS[spec.words.join(' ')];
    if (!spec || !label) return null;
    const parsed = parse(rest, { ...LA_GLOBAL_FLAGS, ...spec.flags });
    // Help and the version print and exit; the command itself never runs.
    if (parsed.values.has('help') || parsed.values.has('version')) return null;
    const step: LaStep = { kind: label.kind, target: targetOf(label, bind(spec, parsed), parsed.values) };
    const description = label.kind === 'createWorkspace' ? parsed.values.get('description') : undefined;
    return typeof description === 'string' && description.trim() ? { ...step, description: description.trim() } : step;
  } catch {
    // The CLI would refuse the call.
    return null;
  }
}

function targetOf(label: LaStepLabel, operands: Map<string, string>, values: Parsed['values']): LaTarget | null {
  if (!label.target) return null;
  const raw = operands.get(label.target.from) ?? values.get(label.target.from);
  if (typeof raw !== 'string' || raw === '') return null;
  if (label.target.type === 'thread') return { type: 'thread', id: raw };
  if (label.target.type === 'groupChat') {
    // A message is `<handle>#<n>`.
    const handle = raw.trim().replace(/^group:/i, '').replace(/#\d+$/, '').trim();
    return handle ? { type: 'groupChat', handle } : null;
  }
  // A new workspace's name is only ever a name, whatever it looks like.
  if (label.target.type === 'workspaceName') return { type: 'workspace', ref: { name: raw } };
  return { type: 'workspace', ref: workspaceRef(raw) };
}

/** The messaging apps with an `la <app>` command, as the CLI's `APPS` lists them. */
export const LA_APPS: readonly string[] = ['slack', 'feishu'];

/** An `la <app>` command: the app, and the words that name what it runs. */
export interface AppCommand {
  app: string;
  /** The leading words after `la <app>`, up to the first option: `channel open`. */
  words: string[];
}

const APP_SPECS = LA_APPS.map((app) => ({ words: [app] }));

/** `command` split at its first shell operator outside quotes: the plain
 *  invocation it starts with, and the rest, from that operator on. */
function splitAtOperator(command: string): [string, string] {
  let quote: string | null = null;
  for (let i = 0; i < command.length; i++) {
    const c = command[i]!;
    if (quote) {
      if (c === quote) quote = null;
      else if (c === '\\' && quote === '"') i++;
    } else if (c === '\\') {
      i++;
    } else if (c === "'" || c === '"') {
      quote = c;
    } else if ('|&;<>()\n\r'.includes(c)) {
      return [command.slice(0, i), command.slice(i)];
    }
  }
  return [command, ''];
}

/** Whether `rest` is one plain word and nothing else. */
function oneWord(rest: string): boolean {
  const words = shellWords(rest.trim());
  return words?.length === 1 && words[0] !== '';
}

/** Whether `rest`, from just after `<<`, is one heredoc and nothing after it:
 *  a delimiter alone on its line, a body that expands nothing, and its
 *  closing line last. */
function heredocOnly(rest: string): boolean {
  const strip = rest.startsWith('-');
  const text = strip ? rest.slice(1) : rest;
  const newline = text.indexOf('\n');
  if (newline === -1) return false;
  const opener = text.slice(0, newline);
  if (!oneWord(opener)) return false;
  const delimiter = shellWords(opener.trim())![0]!;
  const lines = text.slice(newline + 1).split('\n');
  const close = lines.findIndex((line) => (strip ? line.replace(/^\t+/, '') : line) === delimiter);
  if (close === -1 || lines.slice(close + 1).join('\n').trim() !== '') return false;
  // An unquoted delimiter expands its body, so a `$(…)` in it would run.
  const quoted = /['"\\]/.test(opener);
  return quoted || !/[$`]/.test(lines.slice(0, close).join('\n'));
}

/** Whether `rest`, what follows the invocation, only feeds its stdin: one
 *  heredoc, here-string or `< file`, and nothing after it. */
function feedsStdinOnly(rest: string): boolean {
  if (rest === '') return true;
  if (rest.startsWith('<<<')) return oneWord(rest.slice(3));
  if (rest.startsWith('<<')) return heredocOnly(rest.slice(2));
  if (rest.startsWith('<') && !/^<[&>(]/.test(rest)) return oneWord(rest.slice(1));
  return false;
}

/**
 * The `la <app>` command a Bash command runs, or null. Its words are the
 * app's own, read by the server and not by the CLI's grammar, so this takes
 * only the app and the words that lead it. The command must be that one
 * invocation, with at most a heredoc, here-string or file feeding its stdin:
 * anything else after it (a pipe, `;`, `&&`, another line) is more than the
 * app's command. One asking for help, or naming no words, runs nothing.
 */
export function parseAppCommand(command: string): AppCommand | null {
  const [head, tail] = splitAtOperator(command.trim());
  if (!feedsStdinOnly(tail)) return null;
  const words = shellWords(head);
  if (!words || words.length === 0 || !isProgram(words[0]!)) return null;
  // Global options may come before the app, as the CLI reads them. Help, the
  // version or an option the CLI refuses there ends the call before the app.
  const after = select(APP_SPECS, LA_GLOBAL_FLAGS, words.slice(1)).words;
  const app = after[0];
  if (!app || !LA_APPS.includes(app)) return null;
  let globals: Parsed;
  try {
    globals = parse(words.slice(1, words.length - after.length), LA_GLOBAL_FLAGS);
  } catch {
    return null;
  }
  if (globals.values.has('help') || globals.values.has('version')) return null;
  const rest = after.slice(1);
  if (rest.includes('--help') || rest.includes('-h')) return null;
  const end = rest.findIndex((w) => w.startsWith('-'));
  const leading = end === -1 ? rest : rest.slice(0, end);
  return leading.length ? { app, words: leading } : null;
}

/** A tool call's `la <app>` command: only a Bash call whose `command` is one. */
export function appCommandOf(toolName: string | undefined, args: Readonly<Record<string, unknown>> | null | undefined): AppCommand | null {
  if (toolName !== 'Bash' || typeof args?.command !== 'string') return null;
  return parseAppCommand(args.command);
}

/**
 * Whether a Bash call's result is a command that failed. Bash's result always
 * carries an artifact, so the stream never marks one failed; its `ERROR:`
 * envelope, on every nonzero exit, is what says so.
 */
export function bashFailed(content: unknown): boolean {
  return typeof content === 'string' && /^error:/i.test(content.trimStart());
}

/** A tool call's `la` step: only a Bash call whose `command` is one. */
export function laStepOf(toolName: string | undefined, args: Readonly<Record<string, unknown>> | null | undefined): LaStep | null {
  if (toolName !== 'Bash' || typeof args?.command !== 'string') return null;
  return parseLaCommand(args.command);
}

/** An object a step named by id. */
export interface LaLookup {
  type: 'workspace' | 'thread';
  id: string;
}

/** The id a step's object is looked up by, when the command named it by id. */
export function laLookupId(step: LaStep | null): LaLookup | null {
  const target = step?.target;
  if (!target) return null;
  if (target.type === 'thread') return { type: 'thread', id: target.id };
  if (target.type === 'groupChat') return null;
  return 'id' in target.ref ? { type: 'workspace', id: target.ref.id } : null;
}
