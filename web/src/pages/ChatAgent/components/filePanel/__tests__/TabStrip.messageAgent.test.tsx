/**
 * A sent agent message's tab is named as its slip is: a bot by the name the
 * bots list has now, else by what the message saved, else the target's title.
 */
import { describe, it, expect } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import { botsClient, makeBot } from '../../bots/__tests__/fixtures';
import type { Bot } from '@/types/bots';
import { TabStrip } from '../TabStrip';
import type { FileTab } from '../useFileTabs';
import type { ToolCallProcessRecord } from '../../ToolCallDetailView';
import { createTranscriptStore } from '../transcriptStore';

const THREAD = '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';

function message(artifact: Record<string, unknown>): ToolCallProcessRecord {
  return {
    toolName: 'message_agent',
    toolCall: { id: 'm1', name: 'message_agent', args: { target: THREAD, text: 'hi' } },
    toolCallResult: { content: 'Sent.', artifact },
    isComplete: true,
  } as ToolCallProcessRecord;
}

function strip(proc: ToolCallProcessRecord, bots: Bot[]) {
  const tabs: FileTab[] = [{ id: 'm1', kind: 'tool', preview: false, toolCallId: 'm1' }];
  const transcript = createTranscriptStore({ messages: [{ toolCallProcesses: { m1: proc } }] }).reader;
  renderWithProviders(
    <TabStrip
      tabs={tabs}
      activeId="m1"
      onActivate={() => {}}
      onClose={() => {}}
      onPin={() => {}}
      onNewTab={null}
      hasChanged={() => false}
      transcript={transcript}
      treeOpen={false}
      onToggleTree={null}
      onPanelClose={null}
    />,
    { queryClient: botsClient({ bots }) },
  );
  return document.querySelector('[data-tab-id="m1"] .file-panel-tab-name')?.textContent;
}

const SENT = { status: 'sent', thread_id: THREAD, title: 'Chat', bot: { bot_id: 'b-rio', name: 'Rio', handle: 'rio' } };

describe('TabStrip message_agent tabs', () => {
  it('names a renamed bot as the list has it now', () => {
    expect(strip(message(SENT), [makeBot({ bot_id: 'b-rio', name: 'Nova', handle: 'nova', thread_id: THREAD })])).toBe('Message to Nova');
  });

  it('names a bot the list does not hold by what the message saved', () => {
    expect(strip(message(SENT), [])).toBe('Message to Rio');
  });

  it("finds the bot by its thread on a message saved before messages named it", () => {
    const old = message({ status: 'sent', thread_id: THREAD, title: 'Chat' });
    expect(strip(old, [makeBot({ name: 'Otto', handle: 'otto', thread_id: THREAD })])).toBe('Message to Otto');
  });

  it('names any other thread by its title', () => {
    expect(strip(message({ status: 'sent', thread_id: THREAD, title: 'Q3 model' }), [])).toBe('Message to Q3 model');
  });
});
