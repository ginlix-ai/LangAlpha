// @vitest-environment node
/**
 * The request's wording outside the dialog: in Chinese, and as plain text for
 * a desktop notification, where the thread cannot be a link.
 */
import { describe, expect, it } from 'vitest';
import i18n from '@/i18n';
import type { CliApproval } from '@/api/cliApprovals';
import { approvalNotes, approvalPreview, approvalTitle, catalogDiff, formatCountdown, requestSentenceText, variant, VARIANT } from '../copy';

const base: CliApproval = {
  approval_id: 'ap-1',
  status: 'pending',
  action: 'workspace_delete',
  target: { id: 'w-1', name: 'Research' },
  details: { delete_files: true },
  requester: {
    kind: 'chief_of_staff',
    thread_id: 't-1',
    thread_title: 'Morning brief',
    workspace_id: null,
    workspace_name: null,
    computer_name: null,
  },
  created_at: '2026-11-14T00:00:00Z',
  expires_at: '2026-11-14T00:05:00Z',
};

describe('cliApprovals copy', () => {
  it('puts an automation change this build has no words for as the plain question, wherever it runs', () => {
    const t = i18n.getFixedT('en-US');
    const newer = {
      ...base,
      action: 'automation_change',
      target: { id: 'a-1', name: 'Morning brief' },
      details: { kind: 'pause', automation_name: 'Morning brief', prompt_preview: null, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
    } as unknown as CliApproval;
    expect(requestSentenceText(t, newer)).toBe(
      'Your Chief of Staff asked in “Morning brief” to do something this version of the app cannot describe. Reload the page to see what it is.',
    );
  });

  it('reads as plain text, the thread unlinked', () => {
    const t = i18n.getFixedT('en-US');
    expect(approvalTitle(t, base)).toBe('Delete workspace “Research”?');
    expect(requestSentenceText(t, base)).toBe(
      'Your Chief of Staff asked in “Morning brief” to delete this workspace, its threads and its files.',
    );
  });

  it('words each requester in Chinese', () => {
    const t = i18n.getFixedT('zh-CN');
    expect(approvalTitle(t, base)).toBe('删除工作区“Research”？');
    expect(requestSentenceText(t, base)).toBe('CoS Agent 在“Morning brief”中请求删除这个工作区及其中的对话和文件。');
    const analyst = { ...base, requester: { ...base.requester, kind: 'analyst' as const, workspace_name: 'NVDA' } };
    expect(requestSentenceText(t, analyst)).toBe('“NVDA”的分析师在“Morning brief”中请求删除这个工作区及其中的对话和文件。');
    const command: CliApproval = {
      ...base,
      action: 'computer_remove',
      target: { id: 'c-1', name: 'Box' },
      details: { remove_key: false, delete_files: false, delete_workspaces: [], delete_workspace_names: [] },
      requester: { ...base.requester, kind: 'command', thread_id: null, thread_title: null, computer_name: 'My Mac' },
    };
    expect(approvalTitle(t, command)).toBe('移除计算机“Box”？');
    expect(requestSentenceText(t, command)).toBe('“My Mac”上运行的命令请求移除这台计算机。');
  });

  it('words the requests that start work, in English and Chinese', () => {
    const analyst = { ...base.requester, kind: 'analyst' as const, workspace_name: 'NVDA', thread_title: 'Earnings prep' };
    const at = (request: Pick<CliApproval, 'action' | 'target' | 'details'>): CliApproval =>
      ({ ...base, requester: analyst, ...request }) as CliApproval;
    const send = at({
      action: 'thread_send',
      target: { id: 't-5', name: 'Q3 prep' },
      details: { kind: 'send', message_preview: 'Hi', workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
    });
    const retry = at({
      action: 'thread_send',
      target: { id: 't-5', name: 'Q3 prep' },
      details: { kind: 'retry', message_preview: null, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
    });
    const home = at({
      action: 'thread_create',
      target: { id: 'w-h', name: null },
      details: { message_preview: null, workspace_name: null, computer_name: 'Laptop', in_home: true },
    });
    const named = at({
      action: 'thread_create',
      target: { id: 'w-3', name: 'AMD' },
      details: { message_preview: null, workspace_name: 'AMD', computer_name: null, in_home: false },
    });
    const trigger = at({
      action: 'automation_change',
      target: { id: 'a-1', name: 'Morning brief' },
      details: {
        kind: 'trigger',
        automation_name: 'Morning brief',
        prompt_preview: null,
        workspace_name: null,
        computer_name: 'Laptop',
        in_home: true,
      },
    });
    const resume = at({
      action: 'automation_change',
      target: { id: 'a-1', name: 'Morning brief' },
      details: {
        kind: 'resume',
        automation_name: 'Morning brief',
        prompt_preview: null,
        workspace_name: 'AMD',
        computer_name: 'Laptop',
        in_home: false,
      },
    });
    const create = at({
      action: 'automation_change',
      target: { id: null, name: 'Morning brief' },
      details: {
        kind: 'create',
        automation_name: 'Morning brief',
        prompt_preview: null,
        workspace_name: 'AMD',
        computer_name: 'Laptop',
        in_home: false,
      },
    });
    const editNowhere = at({
      action: 'automation_change',
      target: { id: 'a-1', name: 'Morning brief' },
      details: {
        kind: 'edit',
        automation_name: 'Morning brief',
        prompt_preview: null,
        workspace_name: null,
        computer_name: null,
        in_home: false,
      },
    });

    const en = i18n.getFixedT('en-US');
    expect(approvalTitle(en, send)).toBe('Send a message to “Q3 prep”?');
    expect(approvalTitle(en, retry)).toBe('Retry the failed turn in “Q3 prep”?');
    expect(requestSentenceText(en, retry)).toBe(
      "The analyst in “NVDA” asked in “Earnings prep” to run this thread's failed turn again on “Laptop”.",
    );
    expect(approvalTitle(en, home)).toBe('Start a thread with your Chief of Staff?');
    expect(approvalTitle(en, named)).toBe('Start a thread in “AMD”?');
    expect(approvalTitle(en, trigger)).toBe('Run automation “Morning brief”?');
    expect(requestSentenceText(en, trigger)).toBe(
      'The analyst in “NVDA” asked in “Earnings prep” to run this automation now, with your Chief of Staff on “Laptop”.',
    );
    expect(approvalTitle(en, editNowhere)).toBe('Change automation “Morning brief”?');
    expect(requestSentenceText(en, editNowhere)).toBe('The analyst in “NVDA” asked in “Earnings prep” to change this automation.');
    expect(approvalTitle(en, resume)).toBe('Resume automation “Morning brief”?');
    expect(requestSentenceText(en, resume)).toBe(
      'The analyst in “NVDA” asked in “Earnings prep” to resume this automation, which runs in “AMD” on “Laptop”.',
    );
    for (const a of [send, retry, home, trigger, resume, create, editNowhere]) expect(approvalNotes(en, a)).toEqual([]);

    const zh = i18n.getFixedT('zh-CN');
    expect(approvalTitle(zh, send)).toBe('向对话“Q3 prep”发送消息？');
    expect(requestSentenceText(zh, send)).toBe('“NVDA”的分析师在“Earnings prep”中请求在“Laptop”上向这个对话发送消息。');
    expect(approvalTitle(zh, retry)).toBe('重试对话“Q3 prep”中失败的一轮？');
    expect(approvalTitle(zh, home)).toBe('与 CoS Agent 新建对话？');
    expect(requestSentenceText(zh, home)).toBe('“NVDA”的分析师在“Earnings prep”中请求在“Laptop”上与 CoS Agent 新建对话。');
    expect(approvalTitle(zh, create)).toBe('创建自动化“Morning brief”？');
    expect(requestSentenceText(zh, create)).toBe(
      '“NVDA”的分析师在“Earnings prep”中请求创建这个自动化，它将在“Laptop”上的“AMD”中运行。',
    );
    expect(approvalTitle(zh, resume)).toBe('继续自动化“Morning brief”？');
    expect(requestSentenceText(zh, resume)).toBe(
      '“NVDA”的分析师在“Earnings prep”中请求继续这个自动化，它在“Laptop”上的“AMD”中运行。',
    );
    expect(requestSentenceText(zh, trigger)).toBe(
      '“NVDA”的分析师在“Earnings prep”中请求立即由 CoS Agent 在“Laptop”上运行这个自动化。',
    );
  });

  it('words the secret requests, for the dialog and the desktop notification, in English and Chinese', () => {
    const command = { ...base.requester, kind: 'command' as const, thread_id: null, thread_title: null, computer_name: 'My Mac' };
    const request = (exists: boolean): CliApproval => ({
      ...base,
      requester: command,
      action: 'secret_request',
      target: { name: 'GITHUB_TOKEN', exists },
      details: { description: 'GitHub PAT', reason: 'To push the release tag' },
    });
    const remove: CliApproval = { ...base, requester: command, action: 'secret_delete', target: { name: 'OLD_KEY' }, details: {} };

    const en = i18n.getFixedT('en-US');
    expect(approvalTitle(en, request(false))).toBe('Add secret “GITHUB_TOKEN”?');
    expect(requestSentenceText(en, request(false))).toBe('A command on “My Mac” asked to add this secret to Secrets.');
    expect(approvalTitle(en, request(true))).toBe('Replace secret “GITHUB_TOKEN”?');
    expect(requestSentenceText(en, request(true))).toBe("A command on “My Mac” asked to replace this secret's value.");
    expect(approvalNotes(en, request(true))).toEqual([
      'This replaces the value saved now.',
      'Code on any of your computers can read this value. Save it only if you expected this request.',
    ]);
    expect(approvalTitle(en, remove)).toBe('Delete secret “OLD_KEY”?');
    expect(requestSentenceText(en, remove)).toBe('A command on “My Mac” asked to delete this secret.');
    expect(approvalNotes(en, remove)).toEqual(["This can't be undone."]);

    const zh = i18n.getFixedT('zh-CN');
    expect(approvalTitle(zh, request(false))).toBe('添加密钥“GITHUB_TOKEN”？');
    expect(requestSentenceText(zh, request(false))).toBe('“My Mac”上运行的命令请求添加这个密钥。');
    expect(approvalTitle(zh, request(true))).toBe('替换密钥“GITHUB_TOKEN”？');
    expect(requestSentenceText(zh, request(true))).toBe('“My Mac”上运行的命令请求替换这个密钥的值。');
    expect(approvalTitle(zh, remove)).toBe('删除密钥“OLD_KEY”？');
    expect(requestSentenceText(zh, remove)).toBe('“My Mac”上运行的命令请求删除这个密钥。');
    expect(approvalNotes(zh, request(false))).toEqual([
      '你任何一台电脑上运行的代码都能读到这个值。如果你没有预料到这个请求，请不要保存。',
    ]);
  });

  it('words an import by its count and file, in English and Chinese', () => {
    const command = { ...base.requester, kind: 'command' as const, thread_id: null, thread_title: null, computer_name: 'My Mac' };
    const imp = (source: string, count: number): CliApproval => ({
      ...base,
      requester: command,
      action: 'secret_import',
      target: { secrets: Array.from({ length: count }, (_, i) => ({ name: `KEY_${i}`, exists: i === 0 })) },
      details: { source, reason: '', skipped: [] },
    });
    const en = i18n.getFixedT('en-US');
    expect(approvalTitle(en, imp('/home/workspace/proj/.env', 2))).toBe('Import 2 secrets from “.env”?');
    expect(approvalTitle(en, imp('C:\\work\\.env.local', 1))).toBe('Import 1 secret from “.env.local”?');
    expect(approvalTitle(en, imp('', 4))).toBe('Import 4 secrets?');
    expect(requestSentenceText(en, imp('/x/.env', 2))).toBe('A command on “My Mac” asked to import these secrets into Secrets.');
    expect(approvalNotes(en, imp('/x/.env', 2))).toEqual([
      'These values come from a file on the computer, which the agent can write. Code on any of your computers can read them.',
    ]);

    const zh = i18n.getFixedT('zh-CN');
    expect(approvalTitle(zh, imp('/home/workspace/proj/.env', 2))).toBe('从“.env”导入 2 个密钥？');
    expect(approvalTitle(zh, imp('', 1))).toBe('导入 1 个密钥？');
    expect(requestSentenceText(zh, imp('/x/.env', 2))).toBe('“My Mac”上运行的命令请求导入这些密钥。');
    expect(approvalNotes(zh, imp('/x/.env', 2))).toEqual([
      '这些值来自这台电脑上的一个文件，Agent 可以改写这个文件。你任何一台电脑上运行的代码都能读到它们。',
    ]);
  });

  it('words a knowledge base publish, an update of an entry and an unpublish, in English and Chinese', () => {
    const command = { ...base.requester, kind: 'command' as const, thread_id: null, thread_title: null, computer_name: 'My Mac' };
    const publish = (details: Partial<Extract<CliApproval, { action: 'knowledge_publish' }>['details']>): CliApproval => ({
      ...base,
      requester: command,
      action: 'knowledge_publish',
      target: { id: 'sp-1', name: 'Acme', folder: 'Acme' },
      details: { scope: 'org', source_kind: 'drive', source: 'notes/q3.md', title: 'Q3 notes', update_of: null, update_title: null, ...details },
    });
    const update = publish({ update_of: 'e-1', update_title: 'Q2 notes', scope: 'team' });
    const unpublish: CliApproval = {
      ...base,
      requester: command,
      action: 'knowledge_unpublish',
      target: { id: 'e-1', name: 'Q2 notes' },
      details: { scope: 'org', name: 'Acme', folder: 'Acme' },
    };
    const en = i18n.getFixedT('en-US');
    expect(approvalTitle(en, publish({}))).toBe('Publish “Q3 notes” to “Acme”?');
    expect(approvalTitle(en, publish({ title: null }))).toBe('Publish “notes/q3.md” to “Acme”?');
    expect(approvalTitle(en, publish({ title: null, source: null }))).toBe('Publish to “Acme”?');
    expect(requestSentenceText(en, publish({}))).toBe('A command on “My Mac” asked to publish this to the knowledge base “Acme”.');
    expect(approvalNotes(en, publish({}))).toEqual(['Members of your organization will read it.']);
    expect(approvalTitle(en, update)).toBe('Publish an update of “Q2 notes” to “Acme”?');
    expect(requestSentenceText(en, update)).toBe('A command on “My Mac” asked to publish an update of “Q2 notes” to the knowledge base “Acme”.');
    expect(approvalNotes(en, update)).toEqual(['Members of the team will read it.']);
    expect(approvalTitle(en, unpublish)).toBe('Unpublish “Q2 notes” from “Acme”?');
    expect(requestSentenceText(en, unpublish)).toBe('A command on “My Mac” asked to unpublish this entry from the knowledge base “Acme”.');
    expect(approvalNotes(en, unpublish)).toEqual(['Members will no longer see it.']);

    const zh = i18n.getFixedT('zh-CN');
    expect(approvalTitle(zh, publish({}))).toBe('发布“Q3 notes”到“Acme”？');
    expect(requestSentenceText(zh, publish({}))).toBe('“My Mac”上运行的命令请求把这个发布到知识库“Acme”。');
    expect(approvalNotes(zh, publish({}))).toEqual(['组织成员都能读到它。']);
    expect(approvalTitle(zh, update)).toBe('发布“Q2 notes”的更新到“Acme”？');
    expect(approvalNotes(zh, update)).toEqual(['团队成员都能读到它。']);
    expect(approvalTitle(zh, unpublish)).toBe('从“Acme”取消发布“Q2 notes”？');
    expect(requestSentenceText(zh, unpublish)).toBe('“My Mac”上运行的命令请求从知识库“Acme”取消发布这个条目。');
    expect(approvalNotes(zh, unpublish)).toEqual(['成员将不再看到它。']);
  });

  it('counts down in minutes, and in hours past one', () => {
    expect(formatCountdown(90_000)).toBe('1:30');
    expect(formatCountdown(59_001)).toBe('1:00');
    expect(formatCountdown(3_725_000)).toBe('1:02:05');
    expect(formatCountdown(-5)).toBe('0:00');
  });

  describe('catalog_change', () => {
    const en = i18n.getFixedT('en-US');
    const zh = i18n.getFixedT('zh-CN');
    const files = { diff: [] };
    const change = (details: Record<string, unknown>, name = 'Earnings'): CliApproval =>
      ({
        ...base,
        action: 'catalog_change',
        target: { id: 's-1', name },
        details,
        requester: { ...base.requester, kind: 'command', thread_id: null, thread_title: null, computer_name: 'My Mac' },
      }) as unknown as CliApproval;
    const row = (a: CliApproval, t = en) => ({ title: approvalTitle(t, a), ask: requestSentenceText(t, a), notes: approvalNotes(t, a), preview: approvalPreview(a) });

    it('words a publish: plain, draft, new, what it replaces and who it reaches', () => {
      const reaches = { org: false, teams: ['Quant', 'Macro'] };
      const pub = { kind: 'publish', new: false, draft: false, note: 'Fix the tables', replaces_draft: null, audience: reaches, ...files };
      expect(row(change(pub))).toEqual({
        title: 'Publish “Earnings” to your organization?',
        ask: 'A command on “My Mac” asked to publish a new version of an organization skill.',
        notes: ['Reaches: Quant, Macro'],
        preview: 'Fix the tables',
      });
      expect(approvalNotes(zh, change(pub))).toEqual(['使用范围：Quant, Macro']);
      expect(approvalNotes(en, change({ ...pub, audience: { org: false, teams: [] } }))).toEqual(['Reaches: no one']);
      expect(approvalNotes(zh, change({ ...pub, audience: { org: true, teams: [] } }))).toEqual(['使用范围：整个组织']);
      // A draft reaches only its publisher and a new skill no one, so neither names an audience.
      const draft = row(change({ ...pub, draft: true, replaces_draft: 3, audience: null }));
      expect(draft.title).toBe('Publish a draft of “Earnings”?');
      expect(draft.ask).toBe('A command on “My Mac” asked to publish a draft of an organization skill.');
      expect(draft.notes).toEqual(['Only you get the draft until it is made live.', 'Replaces the draft v3.']);
      const fresh = row(change({ ...pub, new: true, audience: null }));
      expect(fresh.title).toBe('Publish the new skill “Earnings” to your organization?');
      expect(fresh.ask).toBe('A command on “My Mac” asked to publish a new organization skill.');
      expect(fresh.notes).toEqual(['It reaches no one until an admin sets who gets it.']);
      // A new skill's draft takes both forms, in the title and the ask alike.
      const both = row(change({ ...pub, new: true, draft: true, audience: null }));
      expect(both.title).toBe('Publish a draft of the new skill “Earnings”?');
      expect(both.ask).toBe('A command on “My Mac” asked to publish a draft of a new organization skill.');
      expect(requestSentenceText(zh, change({ ...pub, new: true, draft: true }))).toBe('“My Mac”上运行的命令请求发布一个新组织技能的草稿。');
    });

    it('splits making live into a promote and a rollback, each naming who it reaches', () => {
      const audience = { org: true, teams: [] };
      const live = change({ kind: 'live', version: 4, live_now: 3, rollback: false, audience, ...files });
      expect(variant(live)).toBe('catalogLive');
      expect(row(live)).toMatchObject({ title: 'Make “Earnings” v4 live?', notes: ['Live now: v3', 'Reaches: the whole organization'] });
      expect(requestSentenceText(en, live)).toBe('A command on “My Mac” asked to make a version of an organization skill live.');
      expect(approvalNotes(zh, live)).toEqual(['当前上线：v3', '使用范围：整个组织']);
      const back = change({ kind: 'live', version: 2, live_now: 4, rollback: true, audience: { org: false, teams: ['Quant'] }, ...files });
      expect(variant(back)).toBe('catalogRollback');
      expect(row(back)).toMatchObject({ title: 'Roll “Earnings” back to v2?', notes: ['Live now: v4', 'Reaches: Quant'] });
      const first = change({ kind: 'live', version: 1, live_now: null, rollback: false, audience: { org: false, teams: [] }, ...files });
      expect(row(first).notes).toEqual(['Reaches: no one']);
    });

    it('hands the dialog the files of a publish or a make-live, and nothing for any other request', () => {
      const diff = [{ path: 'a.md', change: 'added', diff: '+a\n', omitted: null, mode: null }];
      expect(catalogDiff(change({ kind: 'publish', new: false, draft: true, note: '', replaces_draft: null, audience: null, diff }))).toEqual(diff);
      expect(catalogDiff(change({ kind: 'live', version: 4, live_now: 3, rollback: false, audience: { org: true, teams: [] }, diff: [] }))).toEqual([]);
      expect(catalogDiff(change({ kind: 'unpublish', version: 4 }))).toBeNull();
      expect(catalogDiff(base)).toBeNull();
    });

    it('words what the diff leaves out, in English and Chinese', () => {
      expect(en('cliApproval.diff.notShown', { count: 1 })).toBe('1 file is not shown line by line.');
      expect(en('cliApproval.diff.notShown', { count: 2 })).toBe('2 files are not shown line by line.');
      expect(zh('cliApproval.diff.notShown', { count: 2 })).toBe('有 2 个文件没有逐行显示。');
      expect(zh('cliApproval.diff.cap')).toBe('这次请求只能显示部分改动，这个文件没有显示。');
    });

    it('has every note a file of a diff may need, in both languages and on both surfaces', () => {
      const leaves = ['empty', 'unchanged', 'binary', 'tooLarge', 'cap', 'other', 'executable', 'notExecutable'];
      for (const lng of ['en-US', 'zh-CN']) {
        for (const leaf of leaves) {
          for (const key of [`cliApproval.diff.${leaf}`, `plugins:orgCatalog.compare.${leaf}`]) {
            expect(i18n.exists(key, { lng }), `${lng} ${key}`).toBe(true);
          }
        }
      }
      expect(i18n.exists('plugins:orgCatalog.compare.nope', { lng: 'zh-CN' })).toBe(false);
    });

    it('drops the path lines the diff replaced, in both languages', () => {
      for (const lng of ['en-US', 'zh-CN']) {
        for (const leaf of ['adds', 'changes', 'removes', 'andMore']) {
          expect(i18n.exists(`cliApproval.note.catalog.${leaf}`, { lng }), `${lng} ${leaf}`).toBe(false);
        }
      }
    });

    it('words an audience change in Chinese with the skill page word for it, 使用范围', () => {
      const aud = change({ kind: 'audience', before: { org: true, teams: [] }, after: { org: false, teams: ['Quant'] } });
      expect(row(aud, zh)).toMatchObject({
        title: '更改“Earnings”的使用范围？',
        ask: '“My Mac”上运行的命令请求更改一个组织技能的使用范围。',
        notes: ['当前使用范围：整个组织', '更改后：Quant'],
      });
      for (const text of Object.values(row(aud, zh)).flat()) expect(text).not.toContain('覆盖');
    });

    it('words unpublish and discard as undoable, with their own buttons', () => {
      const un = change({ kind: 'unpublish', version: 4 });
      expect(row(un)).toMatchObject({
        title: 'Unpublish “Earnings”?',
        notes: ['Everyone it reaches loses it. Its versions stay and it can be made live again.'],
      });
      expect(VARIANT[variant(un)]).toMatchObject({ approveKey: 'cliApproval.unpublish', destructive: false });
      const discard = change({ kind: 'discard', version: 5 });
      expect(row(discard)).toMatchObject({ title: 'Discard the draft of “Earnings”?', notes: [] });
      expect(en(VARIANT[variant(discard)].approveKey)).toBe('Discard');
    });

    it('words maintainers, asks, audiences and dismissals', () => {
      const add = row(change({ kind: 'maintainer_add', email: 'ada@acme.com', person_name: 'Ada' }));
      expect(add).toMatchObject({ title: 'Add a maintainer to “Earnings”?', notes: ['Person: Ada (ada@acme.com)'] });
      const remove = change({ kind: 'maintainer_remove', email: null, person_name: 'Ada' });
      expect(row(remove)).toMatchObject({ title: 'Remove a maintainer from “Earnings”?', notes: ['Person: Ada'] });
      expect(approvalNotes(en, change({ kind: 'maintainer_remove', email: null, person_name: null }))).toEqual([]);

      const ask = (org: boolean, teams: string[]) => change({ kind: 'ask', org, teams, note: 'Please roll out' });
      expect(row(ask(true, []))).toMatchObject({ title: 'Ask admins to deploy “Earnings”?', notes: ['For: the whole organization'], preview: 'Please roll out' });
      expect(approvalNotes(en, ask(false, ['Quant', 'Macro']))).toEqual(['For: Quant, Macro']);

      const aud = change({ kind: 'audience', before: { org: true, teams: [] }, after: { org: false, teams: ['Quant'] } });
      expect(row(aud)).toMatchObject({ title: 'Change who gets “Earnings”?', notes: ['Reaches now: the whole organization', 'Will reach: Quant'] });
      expect(approvalNotes(en, change({ kind: 'audience', before: { org: false, teams: [] }, after: { org: true, teams: ['Quant'] } }))).toEqual([
        'Reaches now: no one',
        'Will reach: the whole organization',
      ]);

      const dismiss = row(change({ kind: 'dismiss', requested_by: 'Ben', note: 'Not now' }));
      expect(dismiss).toMatchObject({ title: 'Dismiss a request for “Earnings”?', notes: ['Requested by: Ben'], preview: 'Not now' });
      expect(approvalNotes(en, change({ kind: 'dismiss', requested_by: null, note: '' }))).toEqual([]);
    });

    it('reads in Chinese, and falls back for a kind this build does not know', () => {
      expect(approvalTitle(zh, change({ kind: 'live', version: 4, live_now: null, rollback: true, audience: { org: true, teams: [] }, ...files }))).toBe('把“Earnings”回滚到 v4？');
      expect(requestSentenceText(zh, change({ kind: 'discard', version: 1 }))).toBe('“My Mac”上运行的命令请求丢弃一个组织技能的草稿。');
      const newer = change({ kind: 'archive' });
      expect(variant(newer)).toBe('unknown');
      expect(approvalTitle(en, newer)).toBe('Allow “Earnings”?');
      expect(approvalNotes(en, newer)).toEqual([]);
      expect(approvalPreview(newer)).toBe('');
    });
  });
});
