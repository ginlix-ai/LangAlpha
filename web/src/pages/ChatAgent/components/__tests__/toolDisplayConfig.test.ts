/**
 * Pure-function coverage for the tool classification + label helpers.
 * A memo path is read-only: a Read keeps the memo category, title and icon,
 * and a Write/Edit on it reads as the same call on an ordinary file.
 */
import { describe, it, expect } from 'vitest';
import {
  Clock, Contact, HardDrive, MessagesSquare, Send, Terminal, User, Wrench,
} from 'lucide-react';
import {
  categorizeTool,
  getActiveLabel,
  getCompletedRowTitle,
  getCompletedSummary,
  getDisplayName,
  getInProgressText,
  getPreparingText,
  getToolIcon,
  isPlainFileToolPath,
} from '../toolDisplayConfig';

// Identity translator — surfaces the i18n key so we can assert which
// branch fired without depending on an actual locale bundle.
const tIdentity = (key: string, opts?: Record<string, unknown>) => {
  if (opts && typeof opts === 'object') {
    let out = key;
    for (const [k, v] of Object.entries(opts)) {
      out = out.replace(new RegExp(`{{\\s*${k}\\s*}}`, 'g'), String(v));
    }
    return out;
  }
  return key;
};

describe('skill activity', () => {
  const entry = { args: { file_path: '.agents/skills/research/SKILL.md' } };

  it('shows the skill name only when reading its entry file', () => {
    expect(categorizeTool('Read', entry)).toBe('skill');
    expect(getCompletedRowTitle('Read', entry)).toBe('Activated skill');
    expect(getCompletedSummary('Read', entry)).toBe('research');
    expect(categorizeTool('Write', entry)).toBe('fileEdit');
    expect(categorizeTool('Edit', entry)).toBe('fileEdit');
  });

  it.each(['references/drive.md', 'facts/files.md', 'examples/SKILL.md', 'scripts/run.py'])(
    'displays %s as an ordinary file throughout the read',
    (path) => {
      const file_path = `/home/daytona/.agents/skills/research/${path}`;
      const read = { args: { file_path } };
      expect(isPlainFileToolPath('Read', file_path)).toBe(true);
      expect(categorizeTool('Read', read)).toBe('fileRead');
      expect(getActiveLabel('Read', read)).toBe(getActiveLabel('Read', { args: { file_path: path } }));
      expect(getToolIcon('Read', read.args)).toBe(getToolIcon('Read'));
      expect(getCompletedRowTitle('Read', read)).toBe('Read');
      expect(getCompletedSummary('Read', read)).toBe(path.split('/').pop());
    },
  );
});

describe('categorizeTool — memo classification', () => {
  it('keeps a Read on a memo path as memo (read bucket)', () => {
    expect(
      categorizeTool('Read', { args: { file_path: '.agents/user/memo/x.md' } })
    ).toBe('memo');
  });

  it('classifies user-profile reads + writes into profileRead / profileWrite buckets', () => {
    expect(
      categorizeTool('Read', { args: { file_path: '.agents/user/profile/portfolio.json' } })
    ).toBe('profileRead');
    expect(
      categorizeTool('Read', { args: { file_path: '.agents/user/profile/watchlist.json' } })
    ).toBe('profileRead');
    expect(
      categorizeTool('Write', { args: { file_path: '.agents/user/profile/preference.json' } })
    ).toBe('profileWrite');
    expect(
      categorizeTool('Edit', { args: { file_path: '.agents/user/profile/portfolio.json' } })
    ).toBe('profileWrite');
  });

  it('classifies automations reads + writes into automationsRead / automationsWrite buckets', () => {
    const file_path = '.agents/user/automations/morning-brief.json';
    expect(categorizeTool('Read', { args: { file_path } })).toBe('automationsRead');
    expect(categorizeTool('Write', { args: { file_path } })).toBe('automationsWrite');
    expect(categorizeTool('Edit', { args: { file_path } })).toBe('automationsWrite');
  });

  it('does not change file/memory categorization', () => {
    expect(
      categorizeTool('Read', { args: { file_path: 'work/scratch.md' } })
    ).toBe('fileRead');
    expect(
      categorizeTool('Write', { args: { file_path: '.agents/user/memory/risk.md' } })
    ).toBe('memoryWrite');
    expect(
      categorizeTool('Read', { args: { file_path: '.agents/user/memory/memory.md' } })
    ).toBe('memoryRead');
  });
});

describe('getCompletedRowTitle — memo read', () => {
  it('still returns the readMemo key for Read on a memo path', () => {
    const title = getCompletedRowTitle(
      'Read',
      { args: { file_path: '.agents/user/memo/x.md' } },
      tIdentity,
    );
    expect(title).toBe('toolArtifact:completed.readMemo');
  });
});

describe('a Write or Edit on a memo path reads as one on an ordinary file', () => {
  const memo = '.agents/user/memo/x.md';
  const plain = 'notes/x.md';

  it.each(['Write', 'Edit'])('gives %s the same category, title, icon and summary', (tool) => {
    const on = (file_path: string) => ({ args: { file_path } });
    expect(categorizeTool(tool, on(memo))).toBe(categorizeTool(tool, on(plain)));
    expect(categorizeTool(tool, on(memo))).toBe('fileEdit');
    expect(getCompletedRowTitle(tool, on(memo), tIdentity)).toBe(getCompletedRowTitle(tool, on(plain), tIdentity));
    expect(getInProgressText(tool, on(memo), tIdentity)).toBe(getInProgressText(tool, on(plain), tIdentity));
    expect(getToolIcon(tool, { file_path: memo })).toBe(getToolIcon(tool, { file_path: plain }));
    expect(getCompletedSummary(tool, on(memo), tIdentity)).toBe(getCompletedSummary(tool, on(plain), tIdentity));
  });
});

describe('chart annotation — symbol + interval headline', () => {
  it('summarizes a draw as "SYMBOL · <interval label>"', () => {
    const summary = getCompletedSummary(
      'draw_chart_annotation',
      { args: { symbol: 'nvda', timeframe: '1hour', annotation: { type: 'trendline' } } },
    );
    expect(summary).toBe('NVDA · 1H');
  });

  it('defaults a missing timeframe to 1D (the server-side default)', () => {
    const summary = getCompletedSummary('draw_chart_annotation', { args: { symbol: 'AAPL' } });
    expect(summary).toBe('AAPL · 1D');
  });

  it('summarizes manage_chart_annotations the same way', () => {
    const summary = getCompletedSummary(
      'manage_chart_annotations',
      { args: { symbol: 'TSLA', timeframe: '1day', action: 'clear' } },
    );
    expect(summary).toBe('TSLA · 1D');
  });

  it('falls back to the raw timeframe for an unmapped interval', () => {
    const summary = getCompletedSummary('draw_chart_annotation', { args: { symbol: 'MSFT', timeframe: '1week' } });
    expect(summary).toBe('MSFT · 1week');
  });

  it('returns null when the draw has no symbol (falls through to generic summary)', () => {
    // No symbol → no chart instance to name; must not emit "undefined · 1D".
    expect(getCompletedSummary('draw_chart_annotation', { args: {} })).toBeNull();
    expect(getCompletedSummary('manage_chart_annotations', { args: { timeframe: '1hour' } })).toBeNull();
  });

  it('labels the row "Annotate Chart" / "Manage Annotations"', () => {
    expect(getCompletedRowTitle('draw_chart_annotation', { args: { symbol: 'NVDA' } }, tIdentity)).toBe(
      'toolArtifact:tool.annotateChart',
    );
    expect(getCompletedRowTitle('manage_chart_annotations', { args: { symbol: 'NVDA' } }, tIdentity)).toBe(
      'toolArtifact:tool.manageAnnotations',
    );
  });
});

describe('user-data — entity-aware labels for portfolio/watchlist/preference', () => {
  const ENTITIES = ['portfolio', 'watchlist', 'preference'] as const;

  for (const entity of ENTITIES) {
    const filePath = `.agents/user/profile/${entity}.json`;

    it(`returns "read_${entity}" completed-row title for Read on ${entity}.json`, () => {
      const title = getCompletedRowTitle('Read', { args: { file_path: filePath } }, tIdentity);
      expect(title).toBe(`toolArtifact:completed.read_${entity}`);
    });

    it(`returns "updated_${entity}" completed-row title for Write on ${entity}.json`, () => {
      const title = getCompletedRowTitle('Write', { args: { file_path: filePath } }, tIdentity);
      expect(title).toBe(`toolArtifact:completed.updated_${entity}`);
    });

    it(`returns "updated_${entity}" completed-row title for Edit on ${entity}.json`, () => {
      const title = getCompletedRowTitle('Edit', { args: { file_path: filePath } }, tIdentity);
      expect(title).toBe(`toolArtifact:completed.updated_${entity}`);
    });

    it(`emits "reading_${entity}" in-progress phrase for Read on ${entity}.json`, () => {
      const out = getInProgressText('Read', { args: { file_path: filePath } }, tIdentity);
      expect(out).toBe(`toolArtifact:inProgress.reading_${entity}`);
    });

    it(`emits "updating_${entity}" in-progress phrase for Write on ${entity}.json`, () => {
      const out = getInProgressText('Write', { args: { file_path: filePath } }, tIdentity);
      expect(out).toBe(`toolArtifact:inProgress.updating_${entity}`);
    });

    it(`uses the User icon for ${entity}.json`, () => {
      expect(getToolIcon('Read', { file_path: filePath })).toBe(User);
      expect(getToolIcon('Write', { file_path: filePath })).toBe(User);
    });
  }
});

describe('automations: entity-aware labels for an automation file', () => {
  const call = { args: { file_path: '.agents/user/automations/morning-brief.json' } };

  it('titles a completed Read "read_automations" and a Write or Edit "updated_automations"', () => {
    expect(getCompletedRowTitle('Read', call, tIdentity)).toBe('toolArtifact:completed.read_automations');
    expect(getCompletedRowTitle('Write', call, tIdentity)).toBe('toolArtifact:completed.updated_automations');
    expect(getCompletedRowTitle('Edit', call, tIdentity)).toBe('toolArtifact:completed.updated_automations');
  });

  it('emits "reading_automations" / "updating_automations" in-progress phrases', () => {
    expect(getInProgressText('Read', call, tIdentity)).toBe('toolArtifact:inProgress.reading_automations');
    expect(getInProgressText('Edit', call, tIdentity)).toBe('toolArtifact:inProgress.updating_automations');
  });

  it('names the automation file in the summary pill, since the title does not', () => {
    expect(getCompletedSummary('Read', call)).toBe('morning-brief');
    expect(getCompletedSummary('Edit', { args: { file_path: '/home/workspace/.agents/user/automations/aapl.json' } })).toBe('aapl');
  });

  it('carries no pill for a profile file, whose title names it', () => {
    expect(getCompletedSummary('Read', { args: { file_path: '.agents/user/profile/portfolio.json' } })).toBeNull();
  });

  it('uses the Clock icon check_automations uses', () => {
    expect(getToolIcon('Read', call.args)).toBe(Clock);
    expect(getToolIcon('Edit', call.args)).toBe(Clock);
  });

  it('falls back to English without a translator', () => {
    expect(getCompletedRowTitle('Read', call)).toBe('Read automations');
    expect(getInProgressText('Write', call)).toBe('updating automations...');
  });
});

describe('messaging tools: a named step, not a bare wrench', () => {
  const send = (args: Record<string, unknown>) => ({ args: { text: 'hi', ...args } });

  it('draws each tool with its own icon', () => {
    expect(getToolIcon('send_message')).toBe(Send);
    expect(getToolIcon('list_message_targets')).toBe(Contact);
    expect(getToolIcon('send_message')).not.toBe(Wrench);
    expect(getToolIcon('list_message_targets')).not.toBe(Wrench);
  });

  it('names both tools, translated and not', () => {
    expect(getDisplayName('send_message', tIdentity)).toBe('toolArtifact:tool.sendMessage');
    expect(getDisplayName('list_message_targets', tIdentity)).toBe('toolArtifact:tool.messageTargets');
    expect(getDisplayName('send_message')).toBe('Send Message');
    expect(getCompletedRowTitle('list_message_targets', { args: {} })).toBe('Message Targets');
  });

  it('summarizes a send by the app its target names', () => {
    expect(getCompletedSummary('send_message', send({ target: 'telegram:-100123' }))).toBe('Telegram');
    expect(getCompletedSummary('send_message', send({ target: 'slack:T1/C2' }))).toBe('Slack');
    expect(getCompletedSummary('send_message', send({ target: 'imessage' }))).toBe('iMessage');
    expect(getCompletedSummary('send_message', send({ target: 'Discord:G/C' }))).toBe('Discord');
    expect(getCompletedSummary('send_message', send({ target: 'matrix:!room' }))).toBe('Matrix');
  });

  it('carries no summary for a send to the turn\'s own conversation', () => {
    expect(getCompletedSummary('send_message', send({}))).toBeNull();
    expect(getCompletedSummary('send_message', send({ target: '' }))).toBeNull();
  });

  it('says where a send is going while it runs', () => {
    expect(getInProgressText('send_message', send({ target: 'discord:G/C' }))).toBe('sending to Discord...');
    expect(getInProgressText('send_message', send({}))).toBe('sending message...');
    expect(getInProgressText('send_message', send({ target: 'slack:T/C' }), tIdentity)).toBe('toolArtifact:inProgress.sendingTo');
    expect(getInProgressText('list_message_targets', { args: {} })).toBe('listing message targets...');
    expect(getInProgressText('list_message_targets', { args: {} }, tIdentity)).toBe('toolArtifact:inProgress.listingMessageTargets');
  });

  it('says what is being prepared before the call is written', () => {
    expect(getPreparingText('send_message', 10)).toBe('composing message...');
    expect(getPreparingText('send_message', 2400)).toBe('composing message (~2.4 KB)...');
    expect(getPreparingText('list_message_targets', 0)).toBe('preparing request...');
  });
});

it('names a send to a group chat by its handle', () => {
  expect(getCompletedSummary('send_message', { args: { text: 'hi', target: 'group:tsmc-capex-4248' } })).toBe('tsmc-capex-4248');
});

describe('schedule_wakeup row summary', () => {
  const call = (args: Record<string, unknown>) => ({ args });
  const answered = (artifact: Record<string, unknown>) => ({ record: { toolCallResult: { artifact } } });
  const listed = (set: number, cancelled: number, quiet = false) =>
    answered({ quiet, changed: set + cancelled > 0, set: Array(set).fill({}), cancelled: Array(cancelled).fill({}) });

  it('says what the result lists, so a refused entry is not counted', () => {
    const args = { triggers: [{ at: 'x' }, { at: 'y' }], cancel: 'all', quiet: 'flat' };
    expect(getCompletedSummary('schedule_wakeup', call(args), undefined, listed(1, 3, true))).toBe('set 1 · cancelled 3 · ended the check');
    // A quiet the tool refused ended nothing.
    expect(getCompletedSummary('schedule_wakeup', call({ quiet: 'flat' }), undefined, listed(0, 0))).toBeNull();
  });

  it('falls back to what the call asked for on a result that lists nothing', () => {
    const old = answered({ quiet: true, changed: true });
    expect(getCompletedSummary('schedule_wakeup', call({ triggers: '[{"at":"x"},{"at":"y"}]', quiet: 'flat' }), undefined, old))
      .toBe('set 2 · ended the check');
    expect(getCompletedSummary('schedule_wakeup', call({ cancel: 'all' }))).toBe('cancelled all');
    // An older result still says the tool refused the quiet.
    expect(getCompletedSummary('schedule_wakeup', call({ quiet: 'flat' }), undefined, answered({ quiet: false, changed: false })))
      .toBeNull();
    expect(getCompletedSummary('schedule_wakeup', call({}))).toBeNull();
  });
});

describe('a Drive file: a plain file with its own glyph', () => {
  const read = { id: 'c1', name: 'Read', args: { file_path: '.agents/drive/personal/notes/q3.md' } };

  it('reads like a workspace file, the tool named before its verb', () => {
    const workspace = { id: 'c2', name: 'Read', args: { file_path: 'notes/q3.md' } };
    expect(getActiveLabel('Read', read)).toBe(getActiveLabel('Read', workspace));
    expect(categorizeTool('Read', read)).toBe('fileRead');
    expect(categorizeTool('Edit', { ...read, name: 'Edit' })).toBe('fileEdit');
  });

  it('shows the Drive glyph', () => {
    expect(getToolIcon('Read', read.args)).toBe(HardDrive);
  });
});

describe('an `la <app>` Bash call: named by its app and leading words', () => {
  const bash = (command: string) => ({ args: { command, description: 'Open the channel' } });
  const open = bash(`la slack channel open --title 'Q3 model review'`);
  const publish = bash('la slack channel publish - --name Notes');

  it('draws every app command with one glyph', () => {
    expect(getToolIcon('Bash', open.args)).toBe(MessagesSquare);
    expect(getToolIcon('Bash', publish.args)).toBe(MessagesSquare);
    expect(getToolIcon('Bash', bash('ls -la').args)).toBe(Terminal);
  });

  it('names the app and the words, translated and not, whether or not it has ended', () => {
    expect(getDisplayName('Bash', undefined, open.args)).toBe('Slack · channel open');
    expect(getCompletedRowTitle('Bash', publish)).toBe('Slack · channel publish');
    expect(getCompletedRowTitle('Bash', bash('la feishu chat history'))).toBe('Feishu · chat history');
    expect(getCompletedRowTitle('Bash', open, tIdentity)).toBe('toolArtifact:tool.appCommand');
    expect(getCompletedRowTitle('Bash', bash('ls -la'))).toBe('Bash');
  });

  it('keeps the call\'s own description as its pill', () => {
    expect(getCompletedSummary('Bash', open)).toBe('Open the channel');
  });

  it('says what it is running while it runs', () => {
    expect(getActiveLabel('Bash', open)).toBe('running Slack channel open...');
    expect(getInProgressText('Bash', publish, tIdentity)).toBe('toolArtifact:inProgress.appCommand');
  });

  it('counts as a step, not as code', () => {
    expect(categorizeTool('Bash', open)).toBe('generic');
    expect(categorizeTool('Bash', bash('ls -la'))).toBe('code');
  });
});
