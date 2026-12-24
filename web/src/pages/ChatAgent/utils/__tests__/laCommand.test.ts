// @vitest-environment node
import { describe, it, expect } from 'vitest';
import {
  appCommandOf, LA_STEP_LABELS, laLookupId, laStepOf, parseAppCommand, parseLaCommand, shellWords,
} from '../laCommand';
import { LA_COMMANDS } from '../laGrammar.generated';

const ID = '346bee3b-8f31-43d3-b8a3-f6489e03d7aa';
const WS = '0f1e2d3c-4b5a-4968-8776-655443322110';

describe('shellWords', () => {
  it('splits on blanks and removes quotes the way the shell does', () => {
    expect(shellWords(`la workspaces create 'Model test'`)).toEqual(['la', 'workspaces', 'create', 'Model test']);
    expect(shellWords(`la workspaces create "Model test"`)).toEqual(['la', 'workspaces', 'create', 'Model test']);
    expect(shellWords(`la workspaces create Model\\ test`)).toEqual(['la', 'workspaces', 'create', 'Model test']);
    expect(shellWords(`a'b'"c"d`)).toEqual(['abcd']);
    expect(shellWords(`la  x\t y `)).toEqual(['la', 'x', 'y']);
    expect(shellWords(`la ''`)).toEqual(['la', '']);
  });

  it('keeps what quotes make literal', () => {
    expect(shellWords(`la 'a | b; $HOME && c'`)).toEqual(['la', 'a | b; $HOME && c']);
    expect(shellWords(`la "it's \\"done\\" \\$5"`)).toEqual(['la', `it's "done" $5`]);
    expect(shellWords(`la "a\\nb"`)).toEqual(['la', 'a\\nb']);
    expect(shellWords(`la 'two\nlines'`)).toEqual(['la', 'two\nlines']);
    expect(shellWords(`la one\\\ntwo`)).toEqual(['la', 'onetwo']);
  });

  it.each([
    ['a pipe', 'la threads list | head'],
    ['an or', 'la threads list || true'],
    ['an and', 'la threads list && echo ok'],
    ['a semicolon', 'la threads list; echo ok'],
    ['a background job', 'la threads list &'],
    ['a redirection', 'la threads list > out.txt'],
    ['a stderr redirection', 'la threads list 2>&1'],
    ['an input redirection', 'la threads list < in'],
    ['a heredoc', 'la threads send x <<EOF'],
    ['a command substitution', 'la threads output $(cat id)'],
    ['backticks', 'la threads output `cat id`'],
    ['a variable', 'la threads output $ID'],
    ['a braced variable', 'la threads output ${ID}'],
    ['a variable in double quotes', 'la threads send x "hi $USER"'],
    ['a substitution in double quotes', 'la threads send x "hi $(whoami)"'],
    ['a newline', 'la threads list\nla workspaces list'],
    ['a subshell', '(la threads list)'],
    ['a glob', 'la threads output *'],
    ['a tilde', 'la workspaces create ~/x'],
    ['a comment', 'la threads list # all'],
    ['a brace expansion', 'la threads output {a,b}'],
    ['history', 'la threads send x hi!'],
    ['an unclosed single quote', "la workspaces create 'Model"],
    ['an unclosed double quote', 'la workspaces create "Model'],
    ['a trailing backslash', 'la threads list \\'],
  ])('refuses %s', (_label, command) => {
    expect(shellWords(command)).toBeNull();
  });
});

describe('parseLaCommand', () => {
  it('reads each command in scope', () => {
    expect(parseLaCommand('la workspaces list --include-home')).toEqual({ kind: 'listWorkspaces', target: null });
    expect(parseLaCommand(`la workspaces create 'Model test'`)).toEqual({
      kind: 'createWorkspace', target: { type: 'workspace', ref: { name: 'Model test' } },
    });
    expect(parseLaCommand(`la workspaces archive ${WS}`)?.kind).toBe('archiveComputer');
    expect(parseLaCommand(`la workspaces delete ${WS} -y --delete-files`)).toEqual({
      kind: 'deleteWorkspace', target: { type: 'workspace', ref: { id: WS } },
    });
    expect(parseLaCommand('la threads list --limit 5')).toEqual({ kind: 'listThreads', target: null });
    expect(parseLaCommand(`la threads show ${ID}`)?.kind).toBe('showThread');
    expect(parseLaCommand(`la threads output ${ID}`)).toEqual({ kind: 'readThread', target: { type: 'thread', id: ID } });
    expect(parseLaCommand(`la threads new -w 'NVDA deep dive' Value NVDA`)).toEqual({
      kind: 'startThread', target: { type: 'workspace', ref: { name: 'NVDA deep dive' } },
    });
    expect(parseLaCommand(`la threads send ${ID} 'Keep going' --detach`)).toEqual({
      kind: 'sendToThread', target: { type: 'thread', id: ID },
    });
    expect(parseLaCommand(`la threads follow ${ID}`)?.kind).toBe('followThread');
    expect(parseLaCommand(`la threads retry ${ID} -m gpt-5`)?.kind).toBe('retryThread');
    expect(parseLaCommand(`la threads cancel ${ID}`)?.kind).toBe('cancelThread');
    expect(parseLaCommand(`la threads archive ${ID}`)?.kind).toBe('archiveThread');
    expect(parseLaCommand(`la threads delete ${ID} -y`)).toEqual({ kind: 'deleteThread', target: { type: 'thread', id: ID } });
    expect(parseLaCommand('la computers list')).toEqual({ kind: 'listComputers', target: null });
    expect(parseLaCommand('la models list')).toEqual({ kind: 'listModels', target: null });
    expect(parseLaCommand('la automations list --status active')).toEqual({ kind: 'listAutomations', target: null });
    expect(parseLaCommand('la message targets')).toEqual({ kind: 'listMessageTargets', target: null });
    expect(parseLaCommand('la groups list')).toEqual({ kind: 'listGroupChats', target: null });
    expect(parseLaCommand('la groups read group:ada-bots --grep "q3" -C 2')).toEqual({ kind: 'readGroupChat', target: { type: 'groupChat', handle: 'ada-bots' } });
    expect(parseLaCommand('la groups read --from bo')).toEqual({ kind: 'readGroupChat', target: null });
    expect(parseLaCommand('la groups get ada-bots#41 --to files')).toEqual({ kind: 'getGroupChatFiles', target: { type: 'groupChat', handle: 'ada-bots' } });
    expect(parseLaCommand('la groups get group:ada-bots#41')).toEqual({ kind: 'getGroupChatFiles', target: { type: 'groupChat', handle: 'ada-bots' } });
  });

  it('takes the long name and a plain path to either', () => {
    expect(parseLaCommand('langalpha workspaces list')?.kind).toBe('listWorkspaces');
    expect(parseLaCommand('/usr/local/bin/la workspaces list')?.kind).toBe('listWorkspaces');
    expect(parseLaCommand('./langalpha models list')?.kind).toBe('listModels');
    expect(parseLaCommand('  la models list  ')?.kind).toBe('listModels');
    expect(parseLaCommand('lab models list')).toBeNull();
    expect(parseLaCommand('ls -la')).toBeNull();
    expect(parseLaCommand('python la models list')).toBeNull();
    expect(parseLaCommand('command la models list')).toBeNull();
  });

  it('refuses an env prefix and any shell syntax', () => {
    expect(parseLaCommand('LANGALPHA_TOKEN=x la workspaces list')).toBeNull();
    expect(parseLaCommand('la workspaces list | jq .')).toBeNull();
    expect(parseLaCommand('la workspaces list --json > ws.json')).toBeNull();
    expect(parseLaCommand(`la threads output ${ID} && la threads list`)).toBeNull();
    expect(parseLaCommand('cd /tmp && la threads list')).toBeNull();
    expect(parseLaCommand('')).toBeNull();
  });

  it('reads -w as an id, Home, or a name, and a new workspace only by name', () => {
    expect(parseLaCommand(`la threads list -w ${WS}`)?.target).toEqual({ type: 'workspace', ref: { id: WS } });
    expect(parseLaCommand('la threads list --workspace=HOME')?.target).toEqual({ type: 'workspace', ref: { home: true } });
    expect(parseLaCommand(`la threads list -w 'NVDA deep dive'`)?.target).toEqual({ type: 'workspace', ref: { name: 'NVDA deep dive' } });
    // A new workspace's name is a name even when it looks like an id.
    expect(parseLaCommand(`la workspaces create ${WS}`)?.target).toEqual({ type: 'workspace', ref: { name: WS } });
  });

  it('reads the words by the CLI grammar, and is null where the CLI would refuse them', () => {
    expect(parseLaCommand(`la --server http://localhost:8000 threads delete -y ${ID} --json`)).toEqual({
      kind: 'deleteThread', target: { type: 'thread', id: ID },
    });
    expect(parseLaCommand('la threads output')).toBeNull();
    expect(parseLaCommand('la threads list --bogus')).toBeNull();
    expect(parseLaCommand(`la threads send ${ID} hi --wait --detach`)).toBeNull();
    expect(parseLaCommand('la workspaces')).toBeNull();
  });

  it('is null for a command it has no label for, and for help or the version', () => {
    expect(parseLaCommand('la threads approve x')).toBeNull();
    expect(parseLaCommand('la workspaces list --help')).toBeNull();
    expect(parseLaCommand('la -h workspaces list')).toBeNull();
    expect(parseLaCommand('la --version')).toBeNull();
  });
});

describe('the step labels', () => {
  it('name only commands the CLI has, by an operand or flag each one takes', () => {
    for (const [words, label] of Object.entries(LA_STEP_LABELS)) {
      const spec = LA_COMMANDS.find((c) => c.words.join(' ') === words);
      expect(spec, words).toBeDefined();
      if (!label.target) continue;
      const names = [...(spec!.operands ?? []).map((o) => o.replace(/(\.\.\.|\?)$/, '')), ...Object.keys(spec!.flags ?? {})];
      expect(names, words).toContain(label.target.from);
    }
  });
});

describe('laStepOf and laLookupId', () => {
  it('reads only a Bash call with a string command', () => {
    expect(laStepOf('Bash', { command: 'la models list' })?.kind).toBe('listModels');
    expect(laStepOf('ExecuteCode', { command: 'la models list' })).toBeNull();
    expect(laStepOf('Bash', { command: 42 })).toBeNull();
    expect(laStepOf('Bash', undefined)).toBeNull();
    // Blanked on a public share: the step reads as a plain Bash call.
    expect(laStepOf('Bash', {})).toBeNull();
  });

  it('looks up by id only', () => {
    expect(laLookupId(parseLaCommand(`la threads output ${ID}`))).toEqual({ type: 'thread', id: ID });
    expect(laLookupId(parseLaCommand(`la workspaces delete ${WS} -y`))).toEqual({ type: 'workspace', id: WS });
    expect(laLookupId(parseLaCommand(`la workspaces create x`))).toBeNull();
    expect(laLookupId(parseLaCommand('la threads list -w home'))).toBeNull();
    expect(laLookupId(parseLaCommand('la models list'))).toBeNull();
  });
});

describe('parseAppCommand', () => {
  it('reads the app and the words that lead its command, up to the first option', () => {
    expect(parseAppCommand(`la slack channel open --title 'Q3 model review'`)).toEqual({ app: 'slack', words: ['channel', 'open'] });
    expect(parseAppCommand('la slack channel publish reports/q3.html')).toEqual({
      app: 'slack', words: ['channel', 'publish', 'reports/q3.html'],
    });
    expect(parseAppCommand('la slack channel comments')).toEqual({ app: 'slack', words: ['channel', 'comments'] });
    expect(parseAppCommand('la slack channel publish - --name Notes')).toEqual({ app: 'slack', words: ['channel', 'publish'] });
    expect(parseAppCommand('la slack status')).toEqual({ app: 'slack', words: ['status'] });
    expect(parseAppCommand('la feishu doc create reports/q3.md --title Q3')).toEqual({
      app: 'feishu', words: ['doc', 'create', 'reports/q3.md'],
    });
    expect(parseAppCommand('la feishu chat history --limit 20')).toEqual({ app: 'feishu', words: ['chat', 'history'] });
  });

  it('takes the one invocation, with what feeds its stdin', () => {
    expect(parseAppCommand(`  la slack channel publish - --name Notes <<'EOF'\n# Notes\nEOF`)?.words).toEqual(['channel', 'publish']);
    expect(parseAppCommand(`la slack channel archive --summary - <<'EOF'\nShipped the Q3 model; it's in the Report tab.\nEOF\n`)?.words)
      .toEqual(['channel', 'archive']);
    expect(parseAppCommand('la slack channel archive --summary - <<EOF\nShipped the Q3 model.\nEOF')?.words).toEqual(['channel', 'archive']);
    expect(parseAppCommand('la slack channel archive --summary - <<-"END"\n\tDone.\n\tEND')?.words).toEqual(['channel', 'archive']);
    expect(parseAppCommand('la slack channel publish - --name Notes < notes.md')?.words).toEqual(['channel', 'publish']);
    expect(parseAppCommand(`la slack channel archive --summary - <<< 'Shipped'`)?.words).toEqual(['channel', 'archive']);
    expect(parseAppCommand('langalpha slack channel open --title X')?.words).toEqual(['channel', 'open']);
    expect(parseAppCommand('/usr/local/bin/la slack channel comments')?.app).toBe('slack');
    expect(parseAppCommand('la --server http://localhost:8000 slack channel comments')?.words).toEqual(['channel', 'comments']);
    expect(parseAppCommand('la --server=http://localhost:8000 --json slack channel comments')?.words).toEqual(['channel', 'comments']);
    expect(parseAppCommand('la --token t slack channel open --title X')?.words).toEqual(['channel', 'open']);
    expect(parseAppCommand('la slack channel open --title "a | b; c"')?.words).toEqual(['channel', 'open']);
  });

  it('is null when anything but its stdin follows the invocation', () => {
    expect(parseAppCommand('la slack channel open --title x; rm -rf data')).toBeNull();
    expect(parseAppCommand('la slack channel open --title x && rm -rf data')).toBeNull();
    expect(parseAppCommand('la slack channel open --title x || rm -rf data')).toBeNull();
    expect(parseAppCommand('la slack channel open --title x & rm -rf data')).toBeNull();
    expect(parseAppCommand('la slack channel comments | head -50')).toBeNull();
    expect(parseAppCommand('la slack channel comments\nrm -rf data')).toBeNull();
    expect(parseAppCommand('la slack channel comments > out.txt')).toBeNull();
    expect(parseAppCommand('la slack channel comments 2>&1')).toBeNull();
    expect(parseAppCommand('la slack channel publish - < <(rm -rf data)')).toBeNull();
    expect(parseAppCommand('la slack channel publish - < notes.md; rm -rf data')).toBeNull();
    // What follows the heredoc's opener on its line, or its closing line, runs too.
    expect(parseAppCommand(`la slack channel archive --summary - <<'EOF' && rm -rf data\nDone\nEOF`)).toBeNull();
    expect(parseAppCommand(`la slack channel archive --summary - <<'EOF'\nDone\nEOF\nrm -rf data`)).toBeNull();
    expect(parseAppCommand(`la slack channel archive --summary - <<'EOF'\nDone, never closed`)).toBeNull();
    // An unquoted delimiter expands its body.
    expect(parseAppCommand('la slack channel archive --summary - <<EOF\n$(rm -rf data)\nEOF')).toBeNull();
    expect(parseAppCommand('la slack channel archive --summary - <<EOF\n`rm -rf data`\nEOF')).toBeNull();
  });

  it('is null for anything else', () => {
    expect(parseAppCommand('la slack')).toBeNull();
    expect(parseAppCommand('la slack --help')).toBeNull();
    expect(parseAppCommand('la slack channel open --help')).toBeNull();
    expect(parseAppCommand('la slack channel -h')).toBeNull();
    // Before the app, these end the call before it runs.
    expect(parseAppCommand('la --help slack channel open')).toBeNull();
    expect(parseAppCommand('la -h slack channel open')).toBeNull();
    expect(parseAppCommand('la --version slack channel open')).toBeNull();
    expect(parseAppCommand('la --json --help slack channel open')).toBeNull();
    expect(parseAppCommand('la --bogus slack channel open')).toBeNull();
    expect(parseAppCommand('la -x slack channel open')).toBeNull();
    expect(parseAppCommand('la --json=1 slack channel open')).toBeNull();
    expect(parseAppCommand('la telegram channel open')).toBeNull();
    expect(parseAppCommand('la toString channel open')).toBeNull();
    expect(parseAppCommand('cd /tmp && la slack channel comments')).toBeNull();
    expect(parseAppCommand('SLACK=1 la slack channel comments')).toBeNull();
    expect(parseAppCommand('echo la slack channel comments')).toBeNull();
    expect(parseAppCommand('la threads list')).toBeNull();
    expect(parseAppCommand('la slack channel open --title "$TITLE"')).toBeNull();
  });

  it('reads only a Bash call, and is no `la` step', () => {
    expect(appCommandOf('Bash', { command: 'la slack channel comments' })).toEqual({ app: 'slack', words: ['channel', 'comments'] });
    expect(appCommandOf('ExecuteCode', { command: 'la slack channel comments' })).toBeNull();
    expect(appCommandOf('Bash', {})).toBeNull();
    expect(laStepOf('Bash', { command: 'la slack channel comments' })).toBeNull();
  });
});
