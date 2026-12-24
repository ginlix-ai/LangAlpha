import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { SkillInfo } from '@/pages/ChatAgent/utils/api';
import type { CatalogList, CatalogPublishInput, CatalogPublishResult } from '@/types/orgCatalog';
import { PublishToOrgRow } from '../PublishToOrgRow';
import { list, summary } from './fixtures';

type Callbacks = { onSuccess?: (r: CatalogPublishResult) => void };
const state = vi.hoisted(() => ({
  list: undefined as CatalogList | undefined,
  sent: [] as unknown[],
  answer: null as null | { ok: unknown } | { err: unknown },
}));

// The mutation's own state, as React Query keeps it: the row words what it
// holds as it renders.
vi.mock('@/hooks/useOrgCatalog', async () => {
  const { useState } = await import('react');
  return {
    useOrgCatalogEnabled: () => true,
    useOrgCatalog: () => ({ data: state.list }),
    usePublishToCatalog: () => {
      const [held, setHeld] = useState<{ data?: unknown; error?: unknown; variables?: CatalogPublishInput }>({});
      return {
        isPending: false,
        ...held,
        reset: () => setHeld({}),
        mutate: (input: CatalogPublishInput, cb?: Callbacks) => {
          state.sent.push(input);
          if (state.answer && 'ok' in state.answer) {
            setHeld({ data: state.answer.ok, variables: input });
            cb?.onSuccess?.(state.answer.ok as CatalogPublishResult);
          } else if (state.answer) setHeld({ error: state.answer.err, variables: input });
        },
      };
    },
  };
});
vi.mock('@/hooks/useUser', () => ({
  useUser: () => ({
    user: { user_id: 'u-1', organization: { id: 'org-1', name: 'Northfield' }, policy: { set_by: { 'org_library.publish': 'organization' } } },
  }),
}));

const SKILL = { name: 'dcf-model', origin: 'user', workspace_id: null } as SkillInfo;

function refusal(status: number, detail: Record<string, unknown>) {
  return Object.assign(new Error('refused'), { response: { status, data: { detail } } });
}

function publish(note = 'First cut', draft = false) {
  fireEvent.change(screen.getByRole('textbox', { name: 'What changed' }), { target: { value: note } });
  if (draft) fireEvent.click(screen.getByRole('checkbox', { name: 'Publish as a draft' }));
  fireEvent.click(screen.getByRole('button', { name: /^Publish/ }));
}

afterEach(() => {
  state.list = undefined;
  state.sent = [];
  state.answer = null;
});

describe('PublishToOrgRow', () => {
  it('publishes a new name and says it waits for an admin', () => {
    state.list = list({ items: [] });
    state.answer = { ok: { item: summary({ audience: { org: false, teams: [] }, live_version: 1 }), version: 1, created: true } };
    renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    publish();
    expect(state.sent).toEqual([{ skill_name: 'dcf-model', workspace_id: null, note: 'First cut', draft: false }]);
    expect(screen.getByRole('status')).toHaveTextContent('v1 is published. It waits for an admin to choose who gets it.');
  });

  it('publishes a new version against the last one it saw, and says where it went live', () => {
    state.list = list({ items: [summary({ may_publish: true })] });
    state.answer = { ok: { item: summary({ live_version: 4 }), version: 4, created: false } };
    renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    expect(screen.getByRole('button', { name: 'Publish v4' })).toBeDisabled();
    publish('Adds a table');
    expect(state.sent[0]).toMatchObject({ expected_last_version: 3, draft: false });
    expect(screen.getByRole('status')).toHaveTextContent('v4 is live. Audience: Whole organization.');
  });

  it('says a draft reaches its maintainers alone', () => {
    state.list = list({ items: [summary({ may_publish: true })] });
    state.answer = { ok: { item: summary({ draft_version: 4 }), version: 4, created: false } };
    renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    publish('Try this', true);
    expect(state.sent[0]).toMatchObject({ draft: true });
    expect(screen.getByRole('status')).toHaveTextContent('v4 is a draft.');
  });

  it.each([
    [refusal(403, { type: 'not_maintainer', maintainers: ['Mia', 'Ada'] }), 'Only its maintainers publish to it: Mia and Ada.'],
    [refusal(409, { type: 'unchanged' }), 'Nothing changed since the last version.'],
    [refusal(409, { type: 'changed', last_version: 5 }), 'Someone published v5 meanwhile.'],
    [refusal(403, { type: 'policy_denied', rule: 'org_library.publish', set_by: 'organization' }), "Your organization doesn't let you publish skills to it."],
  ])('words a refusal', (err, words) => {
    state.list = list({ items: [summary({ may_publish: true })] });
    state.answer = { err };
    renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    publish();
    expect(screen.getByRole('alert')).toHaveTextContent(words);
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('offers no form on a name kept by others, and names the rule when publishing is not allowed', () => {
    state.list = list({ items: [summary({ may_publish: false })] });
    const { unmount } = renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument();
    expect(screen.getByText('Only the maintainers of dcf-model publish new versions.')).toBeInTheDocument();
    unmount();

    state.list = list({ items: [], can_publish: false });
    renderWithProviders(<PublishToOrgRow skill={SKILL} />);
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument();
    expect(screen.getByText(/doesn't allow you to publish skills to the organization/)).toBeInTheDocument();
  });
});
